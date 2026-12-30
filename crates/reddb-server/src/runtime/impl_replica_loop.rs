#[cfg(not(target_family = "wasm"))]
use super::impl_primary_replica_file::NewCopyError;
#[cfg(not(target_family = "wasm"))]
use super::replica_saves::{waves, SavesOfReplica};
use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::replication::logical::{ApplyMode, LogicalChangeApplier, ReplicaProgressPublisher};
use crate::storage::unified::DeferredStoreWalActions;

#[cfg(test)]
thread_local! {
    // One-shot rendezvous scoped to the thread executing the causal wait.
    pub(super) static REPLAY_PARKING: std::cell::Cell<Option<std::sync::mpsc::Sender<()>>> =
        const { std::cell::Cell::new(None) };
}

#[derive(Clone, Copy, serde::Deserialize, serde::Serialize)]
pub(super) struct ReplicaReplayWatermark {
    pub term: u64,
    pub first_lsn: u64,
    pub last_lsn: u64,
}

impl ReplicaReplayWatermark {
    pub(super) fn including(previous: Option<Self>, change: &ChangeRecord) -> Self {
        // A newly observed term proves only the WAL we replayed.
        let first_lsn = previous
            .filter(|applied| applied.term == change.term)
            .map_or(change.lsn, |applied| applied.first_lsn);
        Self {
            term: change.term,
            first_lsn,
            last_lsn: change.lsn,
        }
    }
}

#[derive(Clone)]
struct ReplicaHealthPublisher {
    pending: tokio::sync::watch::Sender<bool>,
    published_healthy: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl ReplicaHealthPublisher {
    fn publish(&self) {
        // Skip redundant `watch` + `spawn_blocking` wakeups once `"healthy"`
        // has already been queued until `discard_pending()` clears it on a
        // non-healthy state transition.
        if self.published_healthy.swap(true, AtomicOrdering::AcqRel) {
            return;
        }
        // The cursor already carries the frontier. One pending signal suffices.
        let _ = self.pending.send(true);
    }
}

struct ReplicaHealthWriter {
    pending: tokio::sync::watch::Sender<bool>,
    published_healthy: std::sync::Arc<std::sync::atomic::AtomicBool>,
    write_lock: std::sync::Arc<parking_lot::Mutex<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl ReplicaHealthWriter {
    fn start(runtime: RedDBRuntime) -> Self {
        let (pending, mut receiver) = tokio::sync::watch::channel(false);
        let write_lock = std::sync::Arc::new(parking_lot::Mutex::new(()));
        let worker_lock = write_lock.clone();
        let task = tokio::spawn(async move {
            while receiver.changed().await.is_ok() {
                let runtime = runtime.clone();
                let write_lock = worker_lock.clone();
                receiver = tokio::task::spawn_blocking(move || {
                    let _write = write_lock.lock();
                    let pending = *receiver.borrow_and_update();
                    if pending {
                        runtime.persist_replication_health("healthy", "", None, None);
                    }
                    receiver
                })
                .await
                .expect("invariant: replica health writer must complete");
            }
        });
        Self {
            pending,
            published_healthy: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            write_lock,
            task,
        }
    }

    fn publisher(&self) -> ReplicaHealthPublisher {
        ReplicaHealthPublisher {
            pending: self.pending.clone(),
            published_healthy: std::sync::Arc::clone(&self.published_healthy),
        }
    }

    fn publish(&self) {
        // Skip redundant `watch` + `spawn_blocking` wakeups once `"healthy"`
        // has already been queued until `discard_pending()` clears it on a
        // non-healthy state transition.
        if self.published_healthy.swap(true, AtomicOrdering::AcqRel) {
            return;
        }
        // The cursor already carries the frontier. One pending signal suffices.
        assert!(
            self.pending.send(true).is_ok(),
            "invariant: replica health worker must accept updates"
        );
    }

    fn discard_pending(&self) {
        // Only the replay loop submits observations. Discard the queued one and
        // let an in-flight write finish before persisting a different state.
        self.published_healthy.store(false, AtomicOrdering::Release);
        self.pending.send_replace(false);
        let _finished = self.write_lock.lock();
    }

    async fn shutdown(self) {
        self.pending.send_replace(false);
        drop(self.pending);
        let _ = self.task.await;
    }
}

/// Status of a replica that can't continue from its own position.
#[cfg(not(target_family = "wasm"))]
const COPYING_AGAIN: &str = concat!(
    "the primary no longer has all changes that this replica needs, ",
    "so it copies everything again and shows old data until then"
);

/// Wait before a replica copies everything again after a copy that it couldn't
/// switch to. The next copy can be as bad, and each one costs a full transfer.
#[cfg(not(target_family = "wasm"))]
const WAIT_AFTER_A_BAD_COPY: std::time::Duration = std::time::Duration::from_secs(30);

/// A replica that needs an update asks this often whether it still needs a copy.
#[cfg(not(target_family = "wasm"))]
const WAIT_FOR_AN_UPDATE: std::time::Duration = std::time::Duration::from_secs(30);

/// What a replica remembers about the copies that it couldn't use, until a copy
/// succeeds or the server restarts.
#[cfg(not(target_family = "wasm"))]
#[derive(Default)]
struct UnusableCopies {
    failures: u32,
    needs_update: Option<String>,
}

#[cfg(not(target_family = "wasm"))]
impl UnusableCopies {
    /// Twice as long after each failure.
    fn next_wait(
        &mut self,
        first: std::time::Duration,
        longest: std::time::Duration,
    ) -> std::time::Duration {
        let wait = first.saturating_mul(1 << self.failures.min(16));
        self.failures = self.failures.saturating_add(1);
        wait.min(longest)
    }

    /// The state and the message to report, and the time to wait.
    fn note(
        &mut self,
        error: &NewCopyError,
        poll_ms: u64,
    ) -> (&'static str, String, std::time::Duration) {
        let first = std::time::Duration::from_millis(poll_ms.max(250));
        let minutes = |minutes: u64| std::time::Duration::from_secs(60 * minutes);
        let longest = match error {
            NewCopyError::NeedsUpdate(_) => {
                let message = error.to_string();
                tracing::error!(target: "reddb::replication::rebootstrap", "{message}");
                self.needs_update = Some(message.clone());
                return ("update_required", message, WAIT_FOR_AN_UPDATE);
            }
            NewCopyError::Interrupted(_) => minutes(1),
            NewCopyError::Failed(_) => minutes(15),
        };
        (
            "rebootstrap_error",
            format!("failed to stage basebackup rebootstrap: {error}"),
            self.next_wait(first, longest),
        )
    }
}

fn replica_health_updated_at_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

const REPLICA_LOOP_CRASH_ENV: &str = "REDDB_REPLICA_LOOP_CRASH_AT";
const REPLICA_LOOP_CRASH_LSN_ENV: &str = "REDDB_REPLICA_LOOP_CRASH_LSN";
const REPLICA_LOOP_AFTER_CURSOR_BEFORE_ACK: &str = "after_cursor_before_ack";
const REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY: &str = "after_ack_before_relay";
pub(super) const REPLICA_LOOP_BEFORE_PROGRESS_COMMIT: &str = "before_progress_commit";

fn replica_loop_crash_matches(point: &str, applied_lsn: u64) -> bool {
    let target_matches = std::env::var(REPLICA_LOOP_CRASH_LSN_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .is_none_or(|target| target == applied_lsn);
    target_matches && std::env::var(REPLICA_LOOP_CRASH_ENV).ok().as_deref() == Some(point)
}

pub(super) fn replica_loop_has_relay_crash_injection() -> bool {
    std::env::var(REPLICA_LOOP_CRASH_ENV).ok().as_deref()
        == Some(REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY)
}

pub(super) fn maybe_crash_replica_loop(point: &str, applied_lsn: u64) {
    if replica_loop_crash_matches(point, applied_lsn) {
        std::process::exit(177);
    }
}

#[cfg(not(target_family = "wasm"))]
const REPLICA_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg(not(target_family = "wasm"))]
const REPLICA_HTTP2_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg(not(target_family = "wasm"))]
const REPLICA_HTTP2_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg(not(target_family = "wasm"))]
const REPLICA_TCP_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg(not(target_family = "wasm"))]
const REPLICA_UNARY_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[cfg(all(test, not(target_family = "wasm")))]
static TEST_REPLICA_DNS_OVERRIDES: std::sync::OnceLock<
    parking_lot::RwLock<std::collections::HashMap<String, String>>,
> = std::sync::OnceLock::new();

#[cfg(not(target_family = "wasm"))]
fn resolve_replica_endpoint(endpoint: &str) -> String {
    #[cfg(test)]
    if let Some(mapped) = TEST_REPLICA_DNS_OVERRIDES
        .get_or_init(|| parking_lot::RwLock::new(std::collections::HashMap::new()))
        .read()
        .get(endpoint)
        .cloned()
    {
        return mapped;
    }
    endpoint.to_string()
}

/// Dial a fresh Tonic gRPC client for `endpoint` so every reconnect performs a
/// fresh DNS lookup (e.g., CoreDNS headless Service A-record updates after
/// Kubernetes StatefulSet Pod IP rotation — `B-49`) and configures bounded
/// TCP + HTTP/2 keepalives to detect half-open/blackholed sockets promptly.
#[cfg(not(target_family = "wasm"))]
pub(super) async fn connect_replica_client(
    endpoint: &str,
) -> Result<crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>, String> {
    use crate::grpc::proto::red_db_client::RedDbClient;

    let target = resolve_replica_endpoint(endpoint);
    let ep = tonic::transport::Endpoint::from_shared(target)
        .map_err(|e| format!("{e}"))?
        .connect_timeout(REPLICA_CONNECT_TIMEOUT)
        .tcp_keepalive(Some(REPLICA_TCP_KEEPALIVE))
        .http2_keep_alive_interval(REPLICA_HTTP2_KEEPALIVE_INTERVAL)
        .keep_alive_timeout(REPLICA_HTTP2_KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .initial_connection_window_size(Some(16 * 1024 * 1024))
        .initial_stream_window_size(Some(4 * 1024 * 1024))
        .tcp_nodelay(true);
    let channel = tokio::time::timeout(REPLICA_CONNECT_TIMEOUT, ep.connect())
        .await
        .map_err(|_| {
            format!(
                "connect timeout after {}s",
                REPLICA_CONNECT_TIMEOUT.as_secs()
            )
        })?
        .map_err(|e| format!("{e}"))?;
    let max_message_bytes = crate::transport::grpc_max_message_bytes();
    Ok(RedDbClient::new(channel)
        .max_decoding_message_size(max_message_bytes)
        .max_encoding_message_size(max_message_bytes))
}

#[cfg(not(target_family = "wasm"))]
struct ActiveBinaryWalStream {
    inbound: tonic::Streaming<crate::grpc::proto::WalStreamChunk>,
    /// Present when connected via bidirectional `StreamWalBidi`, letting the
    /// replica send 16-byte binary ACK frames directly on the open HTTP/2
    /// stream with zero JSON encoding and zero unary RPC round-trip wait.
    bidi_ack_tx: Option<tokio::sync::mpsc::Sender<crate::grpc::proto::WalStreamBidiRequest>>,
}

#[cfg(not(target_family = "wasm"))]
#[allow(clippy::too_many_arguments)]
async fn acknowledge_replica_cursor(
    client: &mut crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>,
    request_auth: &crate::replication::request_auth::ReplicaRequestAuth,
    runtime: &RedDBRuntime,
    replica_id: &str,
    applied_lsn: u64,
    durable_lsn: u64,
    bidi_ack_tx: Option<&tokio::sync::mpsc::Sender<crate::grpc::proto::WalStreamBidiRequest>>,
) -> Result<(), tonic::Status> {
    let apply_errors = runtime.replica_apply_error_counts();
    let apply_errors_total = apply_errors.iter().map(|(_, count)| *count).sum::<u64>();
    let divergence_total = apply_errors
        .iter()
        .find(|(kind, _)| {
            matches!(
                kind,
                crate::replication::logical::ApplyErrorKind::Divergence
            )
        })
        .map(|(_, count)| *count)
        .unwrap_or(0);
    if let Some(ack_tx) = bidi_ack_tx {
        let frame = crate::grpc::proto::WalStreamBidiRequest {
            open: None,
            ack: Some(crate::grpc::proto::WalStreamBidiAck {
                applied_lsn,
                durable_lsn,
                apply_errors_total,
                divergence_total,
            }),
        };
        match ack_tx.try_send(frame) {
            Ok(()) => return Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(frame)) => {
                if ack_tx.send(frame).await.is_ok() {
                    return Ok(());
                }
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
    let ack_payload = reddb_wire::replication::WalStreamAck {
        replica_id: replica_id.to_string(),
        applied_lsn,
        durable_lsn,
        apply_errors_total,
        divergence_total,
    };
    let mut ack_request = request_auth.request(crate::grpc::proto::JsonPayloadRequest {
        payload_json: String::from_utf8(ack_payload.encode_json())
            .unwrap_or_else(|_| "{}".to_string()),
    });
    ack_request.set_timeout(REPLICA_UNARY_RPC_TIMEOUT);
    tokio::time::timeout(
        REPLICA_UNARY_RPC_TIMEOUT,
        client.ack_replica_lsn(ack_request),
    )
    .await
    .map_err(|_| tonic::Status::deadline_exceeded("primary ack_replica_lsn timed out"))?
    .map(|_| ())
}

/// Zero-allocation header peeker for `RCB1` compact binary `ChangeRecord`
/// payloads (`M-07` Part 7, `B-48`). Lets Stage 1 (`walreceiver`) validate
/// operation, term, LSN contiguity, metadata presence, and range-authority
/// fence in ~15 ns/record before `wal_stage.bin` `fdatasync` + inline
/// `WalStreamBidiAck`, moving full `ChangeRecord::decode` allocations off the
/// pre-ACK critical path into Stage 2 (`reddb-replica-apply`).
#[cfg(not(target_family = "wasm"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactChangeHeader {
    operation: ChangeOperation,
    term: u64,
    lsn: u64,
    ownership_epoch: Option<u64>,
    /// True when `BIN_FLAG_METADATA` is set on the outer envelope.
    /// Catalog-create `Transaction` envelopes (`create_kv`, `create_table`,
    /// `create_tenant_table`, `create_index`) ALWAYS set `metadata`, whereas
    /// plain DML transactions (including atomic KV replacements) have
    /// `has_metadata == false`.
    has_metadata: bool,
}

#[cfg(not(target_family = "wasm"))]
fn peek_compact_change_header(bytes: &[u8]) -> Option<CompactChangeHeader> {
    const BIN_FLAG_ENTITY_BYTES: u16 = 1 << 0;
    const BIN_FLAG_METADATA: u16 = 1 << 1;
    const BIN_FLAG_RANGE_ID: u16 = 1 << 5;
    const BIN_FLAG_OWNERSHIP_EPOCH: u16 = 1 << 6;
    const BIN_FLAG_CUSTOM_KIND: u16 = 1 << 7;
    const BIN_FLAG_KNOWN_MASK: u16 = 0x00ff;

    let rest =
        bytes.strip_prefix(&reddb_wire::replication::change_record::CHANGE_RECORD_BINARY_MAGIC)?;
    // flags(2) + op(1) + term(8) + lsn(8) + ts(8) + entity_id(8) + coll_len(4) = 39
    if rest.len() < 39 {
        return None;
    }
    let flags = u16::from_le_bytes([rest[0], rest[1]]);
    if (flags & !BIN_FLAG_KNOWN_MASK) != 0 {
        return None;
    }
    let op = ChangeOperation::from_wire_byte(rest[2])?;
    let term = u64::from_le_bytes(rest[3..11].try_into().ok()?);
    let lsn = u64::from_le_bytes(rest[11..19].try_into().ok()?);
    let coll_len = u32::from_le_bytes(rest[35..39].try_into().ok()?) as usize;
    let mut cursor = 39usize.checked_add(coll_len)?;
    if cursor > rest.len() {
        return None;
    }
    if (flags & BIN_FLAG_CUSTOM_KIND) != 0 {
        if cursor + 4 > rest.len() {
            return None;
        }
        let kind_len = u32::from_le_bytes(rest[cursor..cursor + 4].try_into().ok()?) as usize;
        cursor = cursor.checked_add(4)?.checked_add(kind_len)?;
        if cursor > rest.len() {
            return None;
        }
    }
    if (flags & BIN_FLAG_RANGE_ID) != 0 {
        cursor = cursor.checked_add(8)?;
        if cursor > rest.len() {
            return None;
        }
    }
    let ownership_epoch = if (flags & BIN_FLAG_OWNERSHIP_EPOCH) != 0 {
        if cursor + 8 > rest.len() {
            return None;
        }
        let epoch = u64::from_le_bytes(rest[cursor..cursor + 8].try_into().ok()?);
        cursor += 8;
        Some(epoch)
    } else {
        None
    };
    if (flags & BIN_FLAG_ENTITY_BYTES) != 0 {
        if cursor + 4 > rest.len() {
            return None;
        }
        let entity_len = u32::from_le_bytes(rest[cursor..cursor + 4].try_into().ok()?) as usize;
        let entity_end = cursor.checked_add(4)?.checked_add(entity_len)?;
        if entity_end > rest.len() {
            return None;
        }
    }
    Some(CompactChangeHeader {
        operation: op,
        term,
        lsn,
        ownership_epoch,
        has_metadata: (flags & BIN_FLAG_METADATA) != 0,
    })
}

/// Returns true for plain DML records (`Insert | Update | Delete`) and
/// non-catalog DML `Transaction` envelopes (e.g., atomic KV replacements
/// `[Delete(old), Insert(new)]` and user `BEGIN..COMMIT` DML batches) that can
/// safely stay on the WAL-first `wal_stage.bin` + batched Stage-2 wave path
/// (`B-48`). Catalog-create `Transaction` envelopes stay on the barrier path.
#[cfg(not(target_family = "wasm"))]
fn is_plain_dml_change(change: &ChangeRecord) -> bool {
    match change.operation {
        ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete => true,
        ChangeOperation::Transaction => {
            change.metadata.is_none()
                && change.refresh_records.as_ref().is_some_and(|encoded| {
                    !encoded.is_empty()
                        && encoded.len() <= 65_536
                        && encoded.iter().map(Vec::len).sum::<usize>() <= 16 * 1024 * 1024
                        && encoded.iter().all(|raw| {
                            ChangeRecord::decode(raw).is_ok_and(|member| {
                                matches!(
                                    member.operation,
                                    ChangeOperation::Insert
                                        | ChangeOperation::Update
                                        | ChangeOperation::Delete
                                )
                            })
                        })
                })
        }
        _ => false,
    }
}

#[cfg(not(target_family = "wasm"))]
fn finalize_replicated_queue_meta_delete(
    runtime: &RedDBRuntime,
    collection: &str,
    entity_id: u64,
    entity_kind: &str,
    operation: ChangeOperation,
) {
    if operation == ChangeOperation::Delete
        && (collection == "red.queue.meta" || entity_kind == "queue_meta")
    {
        // `red.queue.meta` is non-MVCC internal queue metadata whose readers
        // expect hard deletes matching Primary `publish_rows`/`delete_metadata`,
        // whereas `LogicalChangeApplier` stamps soft `xmax` tombstones on
        // `EntityKind::TableRow` deletes.
        let _ = runtime
            .inner
            .db
            .snapshot()
            .store()
            .delete("red.queue.meta", EntityId::new(entity_id));
        runtime.queue_hot_index().invalidate_all();
    } else if operation == ChangeOperation::Delete && collection == "red.stream.meta" {
        let _ = runtime
            .inner
            .db
            .snapshot()
            .store()
            .delete("red.stream.meta", EntityId::new(entity_id));
    }
}

#[cfg(not(target_family = "wasm"))]
pub(super) fn sync_replicated_change_aux_state(runtime: &RedDBRuntime, change: &ChangeRecord) {
    if change.operation == ChangeOperation::Transaction {
        if let Some(encoded) = change.refresh_records.as_ref() {
            for raw in encoded {
                if let Ok(member) = ChangeRecord::decode(raw) {
                    runtime.sync_replicated_aux_state(
                        &member.collection,
                        member.entity_id,
                        &member.entity_kind,
                        member.operation,
                    );
                    finalize_replicated_queue_meta_delete(
                        runtime,
                        &member.collection,
                        member.entity_id,
                        &member.entity_kind,
                        member.operation,
                    );
                }
            }
        }
        return;
    }
    runtime.sync_replicated_aux_state(
        &change.collection,
        change.entity_id,
        &change.entity_kind,
        change.operation,
    );
    finalize_replicated_queue_meta_delete(
        runtime,
        &change.collection,
        change.entity_id,
        &change.entity_kind,
        change.operation,
    );
}

#[cfg(not(target_family = "wasm"))]
enum StageWalMsg {
    Append {
        decoded_changes: Option<Vec<ChangeRecord>>,
        raw_records: Vec<(u64, Vec<u8>)>,
        stage_terms: Vec<u64>,
        batch_max_lsn: u64,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
        ack_tx: tokio::sync::mpsc::Sender<crate::grpc::proto::WalStreamBidiRequest>,
    },
    Drain(std::sync::mpsc::SyncSender<Result<u64, String>>),
    Shutdown {
        truncate_if_clean: bool,
    },
}

/// Dedicated Stage-1 WAL-first persistence worker (`reddb-replica-stage-wal`,
/// `B-38` / `M-07` Part 7B).
///
/// Decouples `wal_stage.bin` `fdatasync` from the `reddb-replica-io` async
/// loop so Tonic HTTP/2 frames keep draining without `block_in_place` stalls,
/// group-commits any back-to-back batches that arrive while the prior `fdatasync`
/// is in flight, immediately fires inline binary `WalStreamBidiAck` on disk
/// durability, and hands the durable byte range off to Stage 2.
#[cfg(not(target_family = "wasm"))]
struct ReplicaStageWalWorker {
    tx: std::sync::mpsc::SyncSender<StageWalMsg>,
    shared_staged_lsn: Arc<std::sync::atomic::AtomicU64>,
    has_error: Arc<std::sync::atomic::AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

#[cfg(not(target_family = "wasm"))]
impl ReplicaStageWalWorker {
    #[allow(clippy::too_many_arguments)]
    fn start(
        runtime: RedDBRuntime,
        wal: Arc<parking_lot::Mutex<super::impl_primary_replica_file::ReplicaStageWal>>,
        pipelined_tx: std::sync::mpsc::SyncSender<StageApplyMsg>,
        shared_applied_lsn: Arc<std::sync::atomic::AtomicU64>,
        shared_safe_reset_lsn: Arc<std::sync::atomic::AtomicU64>,
        health_publisher: ReplicaHealthPublisher,
        initial_staged_lsn: u64,
    ) -> Option<Self> {
        let (tx, rx) = std::sync::mpsc::sync_channel::<StageWalMsg>(64);
        let shared_staged_lsn = Arc::new(std::sync::atomic::AtomicU64::new(initial_staged_lsn));
        let has_error = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_staged = Arc::clone(&shared_staged_lsn);
        let worker_has_error = Arc::clone(&has_error);
        let join = std::thread::Builder::new()
            .name("reddb-replica-stage-wal".to_string())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || {
                const MAX_STAGE_COALESCE_RECORDS: usize = 512;
                let mut failed = false;
                let mut worker_error: Option<String> = None;
                let mut deferred_msg: Option<StageWalMsg> = None;
                let mut truncate_on_exit = false;

                loop {
                    let msg = match deferred_msg.take() {
                        Some(msg) => msg,
                        None => match rx.recv() {
                            Ok(msg) => msg,
                            Err(_) => break,
                        },
                    };
                    match msg {
                        StageWalMsg::Append {
                            mut decoded_changes,
                            mut raw_records,
                            mut stage_terms,
                            mut batch_max_lsn,
                            mut primary_lsn,
                            mut oldest_available_lsn,
                            mut ack_tx,
                        } => {
                            let mut pending_drain = None;
                            let mut saw_shutdown = false;
                            while !failed && raw_records.len() < MAX_STAGE_COALESCE_RECORDS {
                                match rx.try_recv() {
                                    Ok(StageWalMsg::Append {
                                        decoded_changes: more_decoded,
                                        raw_records: more_raw,
                                        stage_terms: more_terms,
                                        batch_max_lsn: more_max,
                                        primary_lsn: more_primary,
                                        oldest_available_lsn: more_oldest,
                                        ack_tx: more_ack,
                                    }) => {
                                        let compatible = decoded_changes.is_some()
                                            == more_decoded.is_some()
                                            && raw_records.len().saturating_add(more_raw.len())
                                                <= MAX_STAGE_COALESCE_RECORDS;
                                        if !compatible {
                                            deferred_msg = Some(StageWalMsg::Append {
                                                decoded_changes: more_decoded,
                                                raw_records: more_raw,
                                                stage_terms: more_terms,
                                                batch_max_lsn: more_max,
                                                primary_lsn: more_primary,
                                                oldest_available_lsn: more_oldest,
                                                ack_tx: more_ack,
                                            });
                                            break;
                                        }
                                        if let (Some(dst), Some(src)) =
                                            (decoded_changes.as_mut(), more_decoded)
                                        {
                                            dst.extend(src);
                                        }
                                        raw_records.extend(more_raw);
                                        stage_terms.extend(more_terms);
                                        batch_max_lsn = batch_max_lsn.max(more_max);
                                        primary_lsn = primary_lsn.max(more_primary);
                                        oldest_available_lsn =
                                            more_oldest.or(oldest_available_lsn);
                                        ack_tx = more_ack;
                                    }
                                    Ok(StageWalMsg::Drain(reply)) => {
                                        pending_drain = Some(reply);
                                        break;
                                    }
                                    Ok(StageWalMsg::Shutdown { truncate_if_clean }) => {
                                        saw_shutdown = true;
                                        truncate_on_exit = truncate_if_clean;
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            if !failed {
                                let safe_reset =
                                    shared_safe_reset_lsn.load(AtomicOrdering::Acquire);
                                let stage_res = {
                                    let mut guard = wal.lock();
                                    guard.rewind_before_write_if_caught_up(safe_reset);
                                    let refs: Vec<(u64, u64, &[u8])> = raw_records
                                        .iter()
                                        .zip(stage_terms.iter())
                                        .map(|((lsn, data), &term)| (*lsn, term, data.as_slice()))
                                        .collect();
                                    guard.append_batch_and_sync(&refs)
                                };
                                match stage_res {
                                    Ok((staged_lsn, stage_start_offset, stage_end_offset)) => {
                                        let durable_lsn = staged_lsn.max(batch_max_lsn);
                                        worker_staged.store(durable_lsn, AtomicOrdering::Release);
                                        let applied_so_far =
                                            shared_applied_lsn.load(AtomicOrdering::Acquire);
                                        let apply_errors = runtime.replica_apply_error_counts();
                                        let apply_errors_total = apply_errors
                                            .iter()
                                            .map(|(_, count)| *count)
                                            .sum::<u64>();
                                        let divergence_total = apply_errors
                                            .iter()
                                            .find(|(kind, _)| {
                                                matches!(
                                                    kind,
                                                    crate::replication::logical::ApplyErrorKind::Divergence
                                                )
                                            })
                                            .map(|(_, count)| *count)
                                            .unwrap_or(0);
                                        let ack_frame = crate::grpc::proto::WalStreamBidiRequest {
                                            open: None,
                                            ack: Some(crate::grpc::proto::WalStreamBidiAck {
                                                applied_lsn: applied_so_far,
                                                durable_lsn,
                                                apply_errors_total,
                                                divergence_total,
                                            }),
                                        };
                                        let ack_ok = match ack_tx.try_send(ack_frame) {
                                            Ok(()) => true,
                                            Err(tokio::sync::mpsc::error::TrySendError::Full(
                                                frame,
                                            )) => ack_tx.blocking_send(frame).is_ok(),
                                            Err(tokio::sync::mpsc::error::TrySendError::Closed(
                                                _,
                                            )) => false,
                                        };
                                        let apply_msg = StageApplyMsg::Batch {
                                            decoded_changes,
                                            raw_records,
                                            stage_start_offset,
                                            stage_end_offset,
                                            primary_lsn,
                                            oldest_available_lsn,
                                            bidi_ack_tx: Some(ack_tx),
                                        };
                                        if pipelined_tx.send(apply_msg).is_err() {
                                            failed = true;
                                            worker_error =
                                                Some("replica Stage-2 applier disconnected".into());
                                            worker_has_error.store(true, AtomicOrdering::Release);
                                        } else if !ack_ok {
                                            failed = true;
                                            worker_error =
                                                Some("primary bidi ACK stream closed".into());
                                            worker_has_error.store(true, AtomicOrdering::Release);
                                        } else {
                                            health_publisher.publish();
                                        }
                                    }
                                    Err(err) => {
                                        failed = true;
                                        worker_error = Some(format!(
                                            "failed to persist replica stage WAL: {err}"
                                        ));
                                        worker_has_error.store(true, AtomicOrdering::Release);
                                    }
                                }
                            }
                            if let Some(reply) = pending_drain {
                                let err = worker_error.take();
                                worker_has_error.store(false, AtomicOrdering::Release);
                                failed = false;
                                let _ = reply.send(match err {
                                    Some(msg) => Err(msg),
                                    None => Ok(worker_staged.load(AtomicOrdering::Acquire)),
                                });
                            }
                            if saw_shutdown {
                                break;
                            }
                        }
                        StageWalMsg::Drain(reply) => {
                            let err = worker_error.take();
                            worker_has_error.store(false, AtomicOrdering::Release);
                            failed = false;
                            let _ = reply.send(match err {
                                Some(msg) => Err(msg),
                                None => Ok(worker_staged.load(AtomicOrdering::Acquire)),
                            });
                        }
                        StageWalMsg::Shutdown { truncate_if_clean } => {
                            truncate_on_exit = truncate_if_clean;
                            break;
                        }
                    }
                }
                if truncate_on_exit && !failed {
                    let safe_reset = shared_safe_reset_lsn.load(AtomicOrdering::Acquire);
                    let mut guard = wal.lock();
                    if safe_reset >= worker_staged.load(AtomicOrdering::Acquire) {
                        let _ = guard.truncate_all();
                    }
                }
            })
            .ok()?;
        Some(Self {
            tx,
            shared_staged_lsn,
            has_error,
            join: Some(join),
        })
    }

    fn has_error(&self) -> bool {
        self.has_error.load(AtomicOrdering::Acquire)
    }

    async fn drain(&self) -> Result<u64, String> {
        let tx = self.tx.clone();
        tokio::task::spawn_blocking(move || {
            let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
            if tx.send(StageWalMsg::Drain(reply_tx)).is_err() {
                return Err("replica Stage-1 WAL worker stopped".to_string());
            }
            reply_rx
                .recv()
                .unwrap_or_else(|_| Err("replica Stage-1 WAL worker dropped".to_string()))
        })
        .await
        .unwrap_or_else(|err| Err(err.to_string()))
    }

    async fn shutdown(mut self, truncate_if_clean: bool) {
        let _ = self.tx.send(StageWalMsg::Shutdown { truncate_if_clean });
        if let Some(join) = self.join.take() {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = join.join();
            })
            .await;
        }
    }
}

#[cfg(not(target_family = "wasm"))]
enum StageApplyMsg {
    Batch {
        /// Optional pre-decoded changes (populated only for legacy JSON records;
        /// `None` on the `RCB1` fast path so Stage 2 decodes off the pre-ACK path).
        decoded_changes: Option<Vec<ChangeRecord>>,
        raw_records: Vec<(u64, Vec<u8>)>,
        stage_start_offset: u64,
        stage_end_offset: u64,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
        bidi_ack_tx: Option<tokio::sync::mpsc::Sender<crate::grpc::proto::WalStreamBidiRequest>>,
    },
    Drain(std::sync::mpsc::SyncSender<Result<u64, String>>),
    Shutdown,
}

/// Adds the end of each of `records`, which follow each other in the stage file.
#[cfg(not(target_family = "wasm"))]
fn stage_ends(start: u64, records: &[(u64, Vec<u8>)], ends: &mut Vec<u64>) {
    let mut end = start;
    ends.extend(records.iter().map(|(_, record)| {
        end += super::impl_primary_replica_file::staged_len(record);
        end
    }));
}

#[cfg(not(target_family = "wasm"))]
struct PipelinedReplicaApplier {
    tx: std::sync::mpsc::SyncSender<StageApplyMsg>,
    shared_applied_lsn: Arc<std::sync::atomic::AtomicU64>,
    shared_safe_reset_lsn: Arc<std::sync::atomic::AtomicU64>,
    last_error: Arc<parking_lot::Mutex<Option<String>>>,
    join: Option<std::thread::JoinHandle<()>>,
}

#[cfg(not(target_family = "wasm"))]
impl PipelinedReplicaApplier {
    fn start(
        runtime: RedDBRuntime,
        replica_id: String,
        applier: Arc<parking_lot::Mutex<LogicalChangeApplier>>,
        replayed_wal: Arc<parking_lot::Mutex<Option<ReplicaReplayWatermark>>>,
        saves: Arc<SavesOfReplica>,
        initial_applied_lsn: u64,
    ) -> Option<Self> {
        let (tx, rx) = std::sync::mpsc::sync_channel::<StageApplyMsg>(512);
        let shared_applied_lsn = Arc::new(std::sync::atomic::AtomicU64::new(initial_applied_lsn));
        let shared_safe_reset_lsn =
            Arc::new(std::sync::atomic::AtomicU64::new(initial_applied_lsn));
        let last_error = Arc::new(parking_lot::Mutex::new(None::<String>));
        let worker_applied = Arc::clone(&shared_applied_lsn);
        let worker_safe_reset = Arc::clone(&shared_safe_reset_lsn);
        let worker_error = Arc::clone(&last_error);
        let join = std::thread::Builder::new()
            .name("reddb-replica-apply".to_string())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || {
                const MAX_COALESCED_RECORDS: usize = 512;
                let mut current_applied = initial_applied_lsn;
                let mut materialized_relay_lsn = initial_applied_lsn;
                let mut has_buffered_relay = false;
                let mut failed = false;

                let apply_wave = |wave_changes: &[ChangeRecord],
                                  wave_start_offset: u64,
                                  wave_end_offset: u64,
                                  primary_lsn: u64,
                                  oldest_available_lsn: Option<u64>,
                                  bidi_ack_tx: Option<
                    &tokio::sync::mpsc::Sender<crate::grpc::proto::WalStreamBidiRequest>,
                >,
                                  current_applied: &mut u64,
                                  materialized_relay_lsn: &mut u64,
                                  has_buffered_relay: &mut bool|
                 -> Result<(), String> {
                    if wave_changes.is_empty() {
                        return Ok(());
                    }
                    let applier_guard = applier.lock();
                    let mut wm_guard = replayed_wal.lock();
                    let range_authority =
                        runtime.inner.write_gate.primary_replica_range_authority();
                    let mut final_watermark = *wm_guard;
                    let first_lsn = wave_changes.first().map(|c| c.lsn).unwrap_or(0);
                    let mut last_lsn = *current_applied;
                    for change in wave_changes {
                        final_watermark =
                            Some(ReplicaReplayWatermark::including(final_watermark, change));
                        last_lsn = last_lsn.max(change.lsn);
                    }
                    let wave_count = wave_changes.len() as u64;
                    let mut relay_deferral =
                        super::impl_primary_replica_file::RelayDeferral::Synced;
                    let mut publish_progress = |actions: DeferredStoreWalActions| {
                        let cursor = RedDBRuntime::replica_cursor_config(
                            last_lsn,
                            final_watermark,
                            primary_lsn,
                            oldest_available_lsn,
                        )?;
                        let deferral = runtime.record_replica_stage_backed_relay_with_cursor(
                            &replica_id,
                            first_lsn,
                            last_lsn,
                            wave_count,
                            wave_start_offset,
                            wave_end_offset,
                            &cursor,
                            actions,
                        )?;
                        relay_deferral = deferral;
                        Ok(())
                    };
                    applier_guard
                        .apply_replica_batch_with_progress(
                            runtime.inner.db.snapshot().as_ref(),
                            wave_changes,
                            range_authority.as_ref(),
                            Some(&mut publish_progress as &mut ReplicaProgressPublisher<'_>),
                        )
                        .map_err(|err| err.to_string())?;
                    for change in wave_changes {
                        sync_replicated_change_aux_state(&runtime, change);
                    }
                    runtime.drop_own_sketch_rows(wave_changes);
                    *wm_guard = final_watermark;
                    drop(wm_guard);
                    drop(applier_guard);
                    if last_lsn > *current_applied {
                        *current_applied = last_lsn;
                        worker_applied.store(last_lsn, AtomicOrdering::Release);
                        runtime.publish_replica_watermark(
                            final_watermark.filter(|w| w.last_lsn == last_lsn),
                        );
                        if let Some(ack_tx) = bidi_ack_tx {
                            let _ = ack_tx.try_send(crate::grpc::proto::WalStreamBidiRequest {
                                open: None,
                                ack: Some(crate::grpc::proto::WalStreamBidiAck {
                                    applied_lsn: last_lsn,
                                    durable_lsn: last_lsn,
                                    apply_errors_total: 0,
                                    divergence_total: 0,
                                }),
                            });
                        }
                    }
                    match relay_deferral {
                        super::impl_primary_replica_file::RelayDeferral::SealReady => {
                            *has_buffered_relay = false;
                            if let Ok(sealed) = runtime.seal_stage_backed_replica_relay(&replica_id)
                            {
                                *materialized_relay_lsn = (*materialized_relay_lsn).max(sealed);
                            }
                        }
                        super::impl_primary_replica_file::RelayDeferral::Buffered => {
                            *has_buffered_relay = true;
                        }
                        super::impl_primary_replica_file::RelayDeferral::Synced => {
                            *has_buffered_relay = false;
                            *materialized_relay_lsn =
                                (*materialized_relay_lsn).max(*current_applied);
                        }
                    }
                    if !*has_buffered_relay {
                        worker_safe_reset.fetch_max(
                            (*current_applied).min(*materialized_relay_lsn),
                            AtomicOrdering::Release,
                        );
                    }
                    Ok(())
                };

                let decode_batch = |decoded_changes: Option<Vec<ChangeRecord>>,
                                    raw_records: &[(u64, Vec<u8>)]|
                 -> Result<Vec<ChangeRecord>, String> {
                    if let Some(changes) = decoded_changes {
                        return Ok(changes);
                    }
                    let mut out = Vec::with_capacity(raw_records.len());
                    for (lsn, raw) in raw_records {
                        let change = ChangeRecord::decode(raw).map_err(|err| {
                            format!(
                                "failed to decode staged logical WAL record at LSN {lsn}: {err}"
                            )
                        })?;
                        out.push(change);
                    }
                    Ok(out)
                };

                let mut deferred_msg: Option<StageApplyMsg> = None;
                loop {
                    let msg = match deferred_msg.take() {
                        Some(msg) => msg,
                        None => match rx.recv() {
                            Ok(msg) => msg,
                            Err(_) => break,
                        },
                    };
                    match msg {
                        StageApplyMsg::Batch {
                            decoded_changes,
                            raw_records,
                            stage_start_offset,
                            mut stage_end_offset,
                            mut primary_lsn,
                            mut oldest_available_lsn,
                            mut bidi_ack_tx,
                        } => {
                            const STAGE2_COALESCE_TARGET: usize = 64;
                            const STAGE2_COALESCE_WAIT: std::time::Duration =
                                std::time::Duration::from_millis(3);
                            let mut changes = match decode_batch(decoded_changes, &raw_records) {
                                Ok(c) => c,
                                Err(err) => {
                                    failed = true;
                                    *worker_error.lock() = Some(err);
                                    Vec::new()
                                }
                            };
                            // Where each record ends in the stage file.
                            let mut ends = Vec::with_capacity(raw_records.len());
                            stage_ends(stage_start_offset, &raw_records, &mut ends);
                            let mut pending_drain = None;
                            let mut saw_shutdown = false;
                            let coalesce_deadline =
                                std::time::Instant::now() + STAGE2_COALESCE_WAIT;
                            while !failed && changes.len() < MAX_COALESCED_RECORDS {
                                match rx.try_recv() {
                                    Ok(StageApplyMsg::Batch {
                                        decoded_changes: more_decoded,
                                        raw_records: more_raw,
                                        stage_start_offset: more_start,
                                        stage_end_offset: more_end,
                                        primary_lsn: more_primary,
                                        oldest_available_lsn: more_oldest,
                                        bidi_ack_tx: more_ack,
                                    }) => {
                                        if more_start != stage_end_offset {
                                            deferred_msg = Some(StageApplyMsg::Batch {
                                                decoded_changes: more_decoded,
                                                raw_records: more_raw,
                                                stage_start_offset: more_start,
                                                stage_end_offset: more_end,
                                                primary_lsn: more_primary,
                                                oldest_available_lsn: more_oldest,
                                                bidi_ack_tx: more_ack,
                                            });
                                            break;
                                        }
                                        match decode_batch(more_decoded, &more_raw) {
                                            Ok(more_changes) => {
                                                stage_ends(more_start, &more_raw, &mut ends);
                                                changes.extend(more_changes);
                                                stage_end_offset = more_end;
                                                primary_lsn = primary_lsn.max(more_primary);
                                                oldest_available_lsn =
                                                    more_oldest.or(oldest_available_lsn);
                                                if more_ack.is_some() {
                                                    bidi_ack_tx = more_ack;
                                                }
                                            }
                                            Err(err) => {
                                                failed = true;
                                                *worker_error.lock() = Some(err);
                                                break;
                                            }
                                        }
                                    }
                                    Ok(StageApplyMsg::Drain(reply)) => {
                                        pending_drain = Some(reply);
                                        break;
                                    }
                                    Ok(StageApplyMsg::Shutdown) => {
                                        saw_shutdown = true;
                                        break;
                                    }
                                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                                        let pending_max_lsn =
                                            changes.last().map(|c| c.lsn).unwrap_or(0);
                                        if changes.len() >= STAGE2_COALESCE_TARGET
                                            || pending_max_lsn
                                                >= runtime
                                                    .inner
                                                    .replica_watermark_signal
                                                    .min_waited_lsn()
                                        {
                                            break;
                                        }
                                        let Some(remaining) = coalesce_deadline
                                            .checked_duration_since(std::time::Instant::now())
                                        else {
                                            break;
                                        };
                                        match rx.recv_timeout(remaining) {
                                            Ok(StageApplyMsg::Batch {
                                                decoded_changes: more_decoded,
                                                raw_records: more_raw,
                                                stage_start_offset: more_start,
                                                stage_end_offset: more_end,
                                                primary_lsn: more_primary,
                                                oldest_available_lsn: more_oldest,
                                                bidi_ack_tx: more_ack,
                                            }) => {
                                                if more_start != stage_end_offset {
                                                    deferred_msg = Some(StageApplyMsg::Batch {
                                                        decoded_changes: more_decoded,
                                                        raw_records: more_raw,
                                                        stage_start_offset: more_start,
                                                        stage_end_offset: more_end,
                                                        primary_lsn: more_primary,
                                                        oldest_available_lsn: more_oldest,
                                                        bidi_ack_tx: more_ack,
                                                    });
                                                    break;
                                                }
                                                match decode_batch(more_decoded, &more_raw) {
                                                    Ok(more_changes) => {
                                                        stage_ends(
                                                            more_start, &more_raw, &mut ends,
                                                        );
                                                        changes.extend(more_changes);
                                                        stage_end_offset = more_end;
                                                        primary_lsn = primary_lsn.max(more_primary);
                                                        oldest_available_lsn =
                                                            more_oldest.or(oldest_available_lsn);
                                                        if more_ack.is_some() {
                                                            bidi_ack_tx = more_ack;
                                                        }
                                                    }
                                                    Err(err) => {
                                                        failed = true;
                                                        *worker_error.lock() = Some(err);
                                                        break;
                                                    }
                                                }
                                            }
                                            Ok(StageApplyMsg::Drain(reply)) => {
                                                pending_drain = Some(reply);
                                                break;
                                            }
                                            Ok(StageApplyMsg::Shutdown) => {
                                                saw_shutdown = true;
                                                break;
                                            }
                                            Err(_) => break,
                                        }
                                    }
                                    Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
                                }
                            }
                            let mut wave_start_offset = stage_start_offset;
                            for wave in waves(&changes) {
                                if failed {
                                    break;
                                }
                                let wave_end_offset = ends[wave.end - 1];
                                saves.before_changes(&runtime);
                                if let Err(err) = apply_wave(
                                    &changes[wave],
                                    wave_start_offset,
                                    wave_end_offset,
                                    primary_lsn,
                                    oldest_available_lsn,
                                    bidi_ack_tx.as_ref(),
                                    &mut current_applied,
                                    &mut materialized_relay_lsn,
                                    &mut has_buffered_relay,
                                ) {
                                    failed = true;
                                    *worker_error.lock() = Some(err);
                                }
                                wave_start_offset = wave_end_offset;
                            }
                            if let Some(reply) = pending_drain {
                                if has_buffered_relay && !failed {
                                    has_buffered_relay = false;
                                    if let Ok(sealed) =
                                        runtime.seal_stage_backed_replica_relay(&replica_id)
                                    {
                                        materialized_relay_lsn = materialized_relay_lsn.max(sealed);
                                    }
                                }
                                if !has_buffered_relay {
                                    worker_safe_reset.fetch_max(
                                        current_applied.min(materialized_relay_lsn),
                                        AtomicOrdering::Release,
                                    );
                                }
                                let err = worker_error.lock().take();
                                failed = false;
                                let _ = reply.send(match err {
                                    Some(msg) => Err(msg),
                                    None => Ok(current_applied),
                                });
                            }
                            if saw_shutdown {
                                break;
                            }
                        }
                        StageApplyMsg::Drain(reply) => {
                            if has_buffered_relay && !failed {
                                has_buffered_relay = false;
                                if let Ok(sealed) =
                                    runtime.seal_stage_backed_replica_relay(&replica_id)
                                {
                                    materialized_relay_lsn = materialized_relay_lsn.max(sealed);
                                }
                            }
                            if !has_buffered_relay {
                                worker_safe_reset.fetch_max(
                                    current_applied.min(materialized_relay_lsn),
                                    AtomicOrdering::Release,
                                );
                            }
                            let err = worker_error.lock().take();
                            failed = false;
                            let _ = reply.send(match err {
                                Some(msg) => Err(msg),
                                None => Ok(current_applied),
                            });
                        }
                        StageApplyMsg::Shutdown => break,
                    }
                }
                if has_buffered_relay && !failed {
                    if let Ok(sealed) = runtime.seal_stage_backed_replica_relay(&replica_id) {
                        materialized_relay_lsn = materialized_relay_lsn.max(sealed);
                    }
                }
                if !failed && materialized_relay_lsn >= current_applied {
                    worker_safe_reset.fetch_max(
                        current_applied.min(materialized_relay_lsn),
                        AtomicOrdering::Release,
                    );
                }
            })
            .ok()?;
        Some(Self {
            tx,
            shared_applied_lsn,
            shared_safe_reset_lsn,
            last_error,
            join: Some(join),
        })
    }

    async fn drain(&self) -> Result<u64, String> {
        let tx = self.tx.clone();
        tokio::task::spawn_blocking(move || {
            let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
            if tx.send(StageApplyMsg::Drain(reply_tx)).is_err() {
                return Err("replica Stage-2 applier stopped".to_string());
            }
            reply_rx
                .recv()
                .unwrap_or_else(|_| Err("replica Stage-2 applier dropped".to_string()))
        })
        .await
        .unwrap_or_else(|err| Err(err.to_string()))
    }

    async fn shutdown(mut self) {
        let _ = self.drain().await;
        let _ = self.tx.send(StageApplyMsg::Shutdown);
        if let Some(join) = self.join.take() {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = join.join();
            })
            .await;
        }
    }
}

fn catchup_mode_from_wire(
    catchup: Option<&reddb_wire::replication::CatchupModeReply>,
) -> reddb_file::ReplicaCatchupMode {
    match catchup.map(|reply| reply.mode) {
        Some(reddb_wire::replication::CatchupMode::Reclone) => {
            reddb_file::ReplicaCatchupMode::Reclone
        }
        Some(reddb_wire::replication::CatchupMode::Wal) => reddb_file::ReplicaCatchupMode::WalOnly,
        _ => reddb_file::ReplicaCatchupMode::BaseBackupThenWal,
    }
}

fn rebootstrap_ready_message(
    catchup_mode: reddb_file::ReplicaCatchupMode,
    checkpoint_lsn: u64,
) -> String {
    format!(
        "{} staged at checkpoint_lsn={checkpoint_lsn}; restart or store swap required",
        if catchup_mode == reddb_file::ReplicaCatchupMode::Reclone {
            "reclone basebackup"
        } else {
            "basebackup"
        }
    )
}

#[cfg(not(target_family = "wasm"))]
fn should_fallback_to_legacy_wal(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unimplemented
}

#[cfg(not(target_family = "wasm"))]
fn decode_grpc_wal_chunk(
    chunk: crate::grpc::proto::WalStreamChunk,
) -> Result<
    (
        reddb_wire::replication::WalStreamChunk,
        Option<reddb_wire::routing::RoutingEndpoints>,
    ),
    tonic::Status,
> {
    if chunk.version != 1 {
        return Err(tonic::Status::data_loss(format!(
            "primary returned unsupported WAL stream version {}",
            chunk.version
        )));
    }
    let endpoints = crate::grpc::validated_routing_endpoints(chunk.primary_endpoints);
    let endpoints = (!endpoints.is_empty()).then_some(endpoints);
    Ok((
        reddb_wire::replication::WalStreamChunk {
            records: chunk
                .records
                .into_iter()
                .map(|record| reddb_wire::replication::WalStreamRecord {
                    lsn: record.lsn,
                    data: record.data.to_vec(),
                })
                .collect(),
            current_lsn: chunk.current_lsn,
            oldest_available_lsn: chunk.oldest_available_lsn,
            partial_resync: chunk.partial_resync,
            partial_resync_count: chunk.partial_resync_count,
            needs_rebootstrap: chunk.needs_rebootstrap,
            invalidation_reason: chunk.invalidation_reason,
            catchup: crate::grpc::wire_wal_catchup(chunk.catchup)?,
        },
        endpoints,
    ))
}

#[cfg(not(target_family = "wasm"))]
async fn cancellable_sleep(
    duration: std::time::Duration,
    stopped: &std::sync::atomic::AtomicBool,
    shutdown_notify: &tokio::sync::Notify,
) -> bool {
    if stopped.load(AtomicOrdering::Acquire) {
        return false;
    }
    let notified = shutdown_notify.notified();
    if stopped.load(AtomicOrdering::Acquire) {
        return false;
    }
    tokio::select! {
        _ = notified => false,
        _ = tokio::time::sleep(duration) => !stopped.load(AtomicOrdering::Acquire),
    }
}

#[cfg(not(target_family = "wasm"))]
fn merge_wal_chunk_into(
    target: &mut reddb_wire::replication::WalStreamChunk,
    target_endpoints: &mut Option<reddb_wire::routing::RoutingEndpoints>,
    extra: reddb_wire::replication::WalStreamChunk,
    extra_endpoints: Option<reddb_wire::routing::RoutingEndpoints>,
    max_count: usize,
) -> Option<(
    reddb_wire::replication::WalStreamChunk,
    Option<reddb_wire::routing::RoutingEndpoints>,
)> {
    if target.needs_rebootstrap
        || extra.needs_rebootstrap
        || extra.records.is_empty()
        || target.records.len().saturating_add(extra.records.len()) > max_count
    {
        return Some((extra, extra_endpoints));
    }
    target.records.extend(extra.records);
    target.current_lsn = target.current_lsn.max(extra.current_lsn);
    if extra.oldest_available_lsn.is_some() {
        target.oldest_available_lsn = extra.oldest_available_lsn;
    }
    target.partial_resync_count = target.partial_resync_count.max(extra.partial_resync_count);
    if extra_endpoints.is_some() {
        *target_endpoints = extra_endpoints;
    }
    None
}

#[cfg(all(test, not(target_family = "wasm")))]
struct HeldReplica {
    endpoint: String,
    reached: Arc<tokio::sync::Semaphore>,
    go_on: Arc<tokio::sync::Semaphore>,
}

#[cfg(all(test, not(target_family = "wasm")))]
static HELD_REPLICA: parking_lot::Mutex<Option<HeldReplica>> = parking_lot::Mutex::new(None);

/// Stop the replica of `endpoint` once, after it received its next chunk and
/// before it joins the ones that wait behind it.
#[cfg(all(test, not(target_family = "wasm")))]
fn hold_before_joining(
    endpoint: &str,
) -> (Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>) {
    let reached = Arc::new(tokio::sync::Semaphore::new(0));
    let go_on = Arc::new(tokio::sync::Semaphore::new(0));
    *HELD_REPLICA.lock() = Some(HeldReplica {
        endpoint: endpoint.to_string(),
        reached: Arc::clone(&reached),
        go_on: Arc::clone(&go_on),
    });
    (reached, go_on)
}

#[cfg(all(test, not(target_family = "wasm")))]
async fn wait_if_held(endpoint: &str) {
    let held = HELD_REPLICA
        .lock()
        .take_if(|held| held.endpoint == endpoint);
    if let Some(held) = held {
        held.reached.add_permits(1);
        // Not for ever: the end of a test waits for this thread.
        let go_on = held.go_on.acquire();
        if let Ok(Ok(permit)) =
            tokio::time::timeout(std::time::Duration::from_secs(90), go_on).await
        {
            permit.forget();
        }
    }
}

#[cfg(not(target_family = "wasm"))]
async fn coalesce_buffered_stream_chunks(
    chunk: &mut reddb_wire::replication::WalStreamChunk,
    endpoints: &mut Option<reddb_wire::routing::RoutingEndpoints>,
    active_stream: &mut Option<ActiveBinaryWalStream>,
    prefetched: &mut Option<
        Result<
            (
                reddb_wire::replication::WalStreamChunk,
                Option<reddb_wire::routing::RoutingEndpoints>,
            ),
            tonic::Status,
        >,
    >,
    max_count: usize,
) {
    // Non-blocking drain of any additional frames already buffered on the open
    // persistent HTTP/2 stream. Adds zero wait when caught up (`ready(())`
    // fires immediately), while automatically batching backlogged 1-record
    // chunks during primary bursts so the replica amortizes relay fsyncs.
    while !chunk.needs_rebootstrap && chunk.records.len() < max_count && prefetched.is_none() {
        let Some(stream) = active_stream.as_mut() else {
            break;
        };
        let ready = tokio::select! {
            biased;
            res = stream.inbound.message() => Some(res),
            _ = std::future::ready(()) => None,
        };
        let Some(res) = ready else {
            break;
        };
        match res {
            Ok(Some(proto_chunk)) => match decode_grpc_wal_chunk(proto_chunk) {
                Ok((extra, extra_endpoints)) => {
                    if let Some((deferred, deferred_endpoints)) =
                        merge_wal_chunk_into(chunk, endpoints, extra, extra_endpoints, max_count)
                    {
                        if deferred.needs_rebootstrap || deferred.records.is_empty() {
                            *active_stream = None;
                        }
                        *prefetched = Some(Ok((deferred, deferred_endpoints)));
                        break;
                    }
                }
                Err(status) => {
                    *active_stream = None;
                    *prefetched = Some(Err(status));
                    break;
                }
            },
            Ok(None) => {
                *active_stream = None;
                break;
            }
            Err(status) => {
                *active_stream = None;
                *prefetched = Some(Err(status));
                break;
            }
        }
    }
}

#[cfg(not(target_family = "wasm"))]
async fn pull_wal_chunk(
    client: &mut crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>,
    request_auth: &crate::replication::request_auth::ReplicaRequestAuth,
    open: &reddb_wire::replication::WalStreamOpen,
    routing_endpoints: &reddb_wire::routing::RoutingEndpoints,
    binary_stream_supported: &mut Option<bool>,
    bidi_stream_supported: &mut Option<bool>,
    active_stream: &mut Option<ActiveBinaryWalStream>,
) -> Result<
    (
        reddb_wire::replication::WalStreamChunk,
        Option<reddb_wire::routing::RoutingEndpoints>,
    ),
    tonic::Status,
> {
    let rpc_timeout = if open.await_data {
        std::time::Duration::from_millis(open.await_timeout_ms.saturating_add(5_000))
    } else {
        REPLICA_UNARY_RPC_TIMEOUT
    };
    if !open.await_data {
        *active_stream = None;
    }
    if *binary_stream_supported != Some(false) {
        if let Some(stream) = active_stream.as_mut() {
            let next_msg = tokio::time::timeout(rpc_timeout, stream.inbound.message())
                .await
                .map_err(|_| tonic::Status::deadline_exceeded("primary WAL stream timed out"));
            match next_msg {
                Ok(Ok(Some(chunk))) => {
                    let decoded = decode_grpc_wal_chunk(chunk)?;
                    if decoded.0.needs_rebootstrap || decoded.0.records.is_empty() {
                        *active_stream = None;
                    }
                    return Ok(decoded);
                }
                Ok(Ok(None)) => {
                    // Server closed the persistent stream cleanly (e.g. idle
                    // timeout expired); fall through to open a fresh stream.
                    *active_stream = None;
                }
                Ok(Err(status)) | Err(status) => {
                    *active_stream = None;
                    return Err(status);
                }
            }
        }

        let request = crate::grpc::proto::WalStreamRequest {
            version: 1,
            since_lsn: open.since_lsn,
            max_count: u32::try_from(open.max_count).unwrap_or(u32::MAX),
            replica_id: open.replica_id.clone(),
            term: open.term,
            await_data: open.await_data,
            await_timeout_ms: open.await_timeout_ms,
            routing_endpoints: routing_endpoints
                .iter()
                .map(|(protocol, address)| (protocol.clone(), address.clone()))
                .collect(),
            max_chunk_bytes: 1024 * 1024,
            installed_snapshot_token: open.installed_snapshot_token.clone(),
        };

        if open.await_data && *bidi_stream_supported != Some(false) {
            let (ack_tx, ack_rx) =
                tokio::sync::mpsc::channel::<crate::grpc::proto::WalStreamBidiRequest>(64);
            let _ = ack_tx
                .send(crate::grpc::proto::WalStreamBidiRequest {
                    open: Some(request.clone()),
                    ack: None,
                })
                .await;
            let bidi_res = tokio::time::timeout(
                rpc_timeout,
                client.stream_wal_bidi(
                    request_auth.request(tokio_stream::wrappers::ReceiverStream::new(ack_rx)),
                ),
            )
            .await
            .map_err(|_| tonic::Status::deadline_exceeded("primary bidi WAL open timed out"))?;
            match bidi_res {
                Ok(response) => {
                    *binary_stream_supported = Some(true);
                    *bidi_stream_supported = Some(true);
                    let mut stream = response.into_inner();
                    let chunk = tokio::time::timeout(rpc_timeout, stream.message())
                        .await
                        .map_err(|_| {
                            tonic::Status::deadline_exceeded("primary bidi WAL stream timed out")
                        })??
                        .ok_or_else(|| {
                            tonic::Status::data_loss("primary returned an empty bidi WAL stream")
                        })?;
                    let decoded = decode_grpc_wal_chunk(chunk)?;
                    if !decoded.0.needs_rebootstrap && !decoded.0.records.is_empty() {
                        *active_stream = Some(ActiveBinaryWalStream {
                            inbound: stream,
                            bidi_ack_tx: Some(ack_tx),
                        });
                    }
                    return Ok(decoded);
                }
                Err(status) if should_fallback_to_legacy_wal(&status) => {
                    *bidi_stream_supported = Some(false);
                }
                Err(status) => return Err(status),
            }
        }

        let stream_res = tokio::time::timeout(
            rpc_timeout,
            client.stream_wal_records(request_auth.request(request)),
        )
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("primary WAL stream open timed out"))?;
        match stream_res {
            Ok(response) => {
                *binary_stream_supported = Some(true);
                let mut stream = response.into_inner();
                let chunk = tokio::time::timeout(rpc_timeout, stream.message())
                    .await
                    .map_err(|_| tonic::Status::deadline_exceeded("primary WAL stream timed out"))??
                    .ok_or_else(|| {
                        tonic::Status::data_loss("primary returned an empty WAL stream")
                    })?;
                let decoded = decode_grpc_wal_chunk(chunk)?;
                if open.await_data && !decoded.0.needs_rebootstrap && !decoded.0.records.is_empty()
                {
                    *active_stream = Some(ActiveBinaryWalStream {
                        inbound: stream,
                        bidi_ack_tx: None,
                    });
                }
                return Ok(decoded);
            }
            Err(status) if should_fallback_to_legacy_wal(&status) => {
                *binary_stream_supported = Some(false);
            }
            Err(status) => return Err(status),
        }
    }

    let mut request = request_auth.request(crate::grpc::proto::JsonPayloadRequest {
        payload_json: String::from_utf8(open.encode_json_with_endpoints(Some(routing_endpoints)))
            .expect("invariant: WAL open encoder emits UTF-8 JSON"),
    });
    request.set_timeout(rpc_timeout);
    let response = tokio::time::timeout(rpc_timeout, client.pull_wal_records(request))
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("primary pull_wal_records timed out"))??;
    reddb_wire::replication::WalStreamChunk::decode_json_with_endpoints(
        response.into_inner().payload.as_bytes(),
    )
    .map_err(|error| tonic::Status::data_loss(error.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ReplicaRejoinStartup {
    Continue {
        since_lsn: u64,
        force_reclone: bool,
    },
    Blocked {
        state: &'static str,
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RedDBOptions;

    #[tokio::test]
    async fn healthy_replica_progress_coalesces_without_blocking_cursor_publication() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        let writer = ReplicaHealthWriter::start(runtime.clone());
        {
            let _write = writer.write_lock.lock();
            writer.publish();
            writer.publish();
            let cursor = RedDBRuntime::replica_cursor_config(10, None, 12, Some(2))
                .expect("prepare durable replay progress");
            runtime
                .inner
                .db
                .snapshot()
                .store()
                .publish_replica_control(None, &cursor)
                .expect("replay cursor can publish while the health worker is blocked");
            assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 10);
            assert_eq!(
                runtime.config_u64("replication.last_seen_primary_lsn", 0),
                12
            );
            assert_ne!(runtime.config_string("replication.state", ""), "healthy");
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if runtime.config_string("replication.state", "") == "healthy" {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the queued healthy state is persisted");
        assert_eq!(
            runtime.config_u64("replication.last_seen_primary_lsn", 0),
            12
        );
        assert_eq!(runtime.config_u64("replication.last_seen_oldest_lsn", 0), 2);
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 10);

        writer.publish();
        writer.discard_pending();
        runtime.persist_replication_health("ack_error", "ACK failed", None, None);
        assert!(!*writer.pending.borrow());
        assert_eq!(runtime.config_string("replication.state", ""), "ack_error");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejected_wal_keeps_apply_error_and_acks_only_the_valid_prefix() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::ReplicationConfig;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        // What a primary of a later version could send.
        let unknown = |lsn: u64| {
            let member = br#"{"operation":"a_later_one","collection":"items"}"#.to_vec();
            let mut record = ChangeRecord::for_refresh(lsn, lsn, "", vec![member]);
            record.operation = ChangeOperation::Transaction;
            record.encode()
        };
        let broken =
            |lsn: u64| ChangeRecord::for_refresh(lsn, lsn, "items", vec![vec![0]]).encode();
        let garbage = |_: u64| vec![0_u8];
        let cases: [(&dyn Fn(u64) -> Vec<u8>, &str); 3] = [
            (&garbage, "failed to decode logical WAL record at LSN "),
            (&unknown, "apply error at lsn="),
            (&broken, "apply error at lsn="),
        ];
        for (malformed, expected_error) in cases {
            let primary = RedDBRuntime::with_options(
                RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
            )
            .expect("primary");
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            let address = listener.local_addr().expect("address");
            let endpoint = format!("http://{address}");
            let mut config = ReplicationConfig::replica(endpoint.clone());
            config.poll_interval_ms = 20;
            // Start at LSN 0 without taking a snapshot of the already populated primary.
            let replica = RedDBRuntime::with_options(
                RedDBOptions::temporary()
                    .with_replication(config)
                    .with_replica_loop_enabled(false),
            )
            .expect("replica");
            let log = primary.primary_replication().expect("primary replication");
            // The primary has already sent the rules of its vault.
            let valid = log.register_replica(replica.resolve_replica_id()) + 1;
            let rejected = valid + 1;
            let refresh = |lsn| ChangeRecord::for_refresh(lsn, lsn, "items", vec![]).encode();
            log.append_logical_record(valid, refresh(valid));
            log.append_logical_record(rejected, malformed(rejected));
            log.append_logical_record(rejected + 1, refresh(rejected + 1));
            assert_eq!(primary.primary_logical_head_lsn(), rejected + 1);

            let server = RedDBGrpcServer::with_options(
                primary.clone(),
                GrpcServerOptions {
                    bind_addr: address.to_string(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    enabled: false,
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            );
            let task = tokio::spawn(async move {
                server.serve_on(listener).await.expect("gRPC server");
            });
            replica.start_replica_loop(endpoint);
            let metrics = &replica.inner.replica_apply_metrics;
            // First pull accepts the prefix. The retry rejects its very first record.
            let retried = tokio::time::timeout(Duration::from_secs(10), async {
                while metrics.apply_error_total.load(AtomicOrdering::Relaxed)
                    + metrics.decode_error_total.load(AtomicOrdering::Relaxed)
                    < 2
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            replica.stop_replica_loop();
            task.abort();
            let error = replica.config_string("replication.last_error", "");
            assert!(retried.is_ok(), "did not retry rejected record: {error}");
            assert_eq!(
                replica.config_string("replication.state", ""),
                "apply_error"
            );
            assert!(
                error.contains(&format!("{expected_error}{rejected}")),
                "unexpected error: {error}"
            );
            assert_eq!(replica.config_u64("replication.last_applied_lsn", 0), valid);
            assert_eq!(
                replica.config_u64("replication.last_seen_primary_lsn", 0),
                rejected + 1
            );
            assert_eq!(primary.primary_replica_snapshots()[0].last_acked_lsn, valid);
            assert_eq!(metrics.gap_total.load(AtomicOrdering::Relaxed), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn chunks_that_wait_in_the_stream_are_all_applied() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::ReplicationConfig;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        let primary = RedDBRuntime::with_options(
            RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let endpoint = format!("http://{address}");
        let mut config = ReplicationConfig::replica(endpoint.clone());
        config.poll_interval_ms = 20;
        config.max_batch_size = 4;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::temporary()
                .with_replication(config)
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        let log = primary.primary_replication().expect("primary replication");
        // The primary has already sent the rules of its vault.
        let first = log.register_replica(replica.resolve_replica_id()) + 1;

        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            server.serve_on(listener).await.expect("gRPC server");
        });
        let gaps = &replica.inner.replica_apply_metrics.gap_total;
        let applied = || replica.config_u64("replication.last_applied_lsn", 0);
        let sent = || {
            log.replica_snapshots()
                .iter()
                .map(|replica| replica.last_sent_lsn)
                .max()
                .unwrap_or(0)
        };
        let append = |from: u64, count: u64| {
            let mut records: Vec<_> = (from..from + count)
                .map(|lsn| {
                    let record = ChangeRecord::for_refresh(lsn, lsn, "items", vec![]);
                    (lsn, record.encode())
                })
                .collect();
            log.try_append_logical_records(&mut records)
                .expect("append");
        };
        replica.start_replica_loop(endpoint.clone());
        // Each round holds the replica after a chunk of one record while two chunks
        // of up to four arrive. The primary counts four records at a time, so that a
        // round of nine shifts its chunks by one: in one of four rounds the waiting
        // chunk is full and doesn't fit beside the one that the replica holds.
        let mut last = first;
        let rounds = async {
            // The first question of a replica doesn't wait for more records, so its
            // stream ends. Only the next one stays open.
            append(first, 1);
            while applied() < first {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for _ in 0..4 {
                let (reached, go_on) = hold_before_joining(&endpoint);
                append(last + 1, 1);
                reached.acquire().await.expect("held").forget();
                for from in [last + 2, last + 6] {
                    append(from, 4);
                    while sent() < from + 3 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                // The primary has handed them over. Let them reach the replica.
                tokio::time::sleep(Duration::from_millis(300)).await;
                go_on.add_permits(1);
                last += 9;
                while applied() < last && gaps.load(AtomicOrdering::Relaxed) == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                if gaps.load(AtomicOrdering::Relaxed) != 0 {
                    break;
                }
            }
        };
        let finished = tokio::time::timeout(Duration::from_secs(60), rounds).await;
        replica.stop_replica_loop();
        task.abort();
        assert_eq!(gaps.load(AtomicOrdering::Relaxed), 0, "a chunk was lost");
        assert!(finished.is_ok(), "stopped at {} after {last}", applied());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_wal_bidi_delivers_chunks_and_acknowledges_inline_without_unary_ack() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::grpc::proto::red_db_client::RedDbClient;
        use crate::replication::ReplicationConfig;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        let primary = RedDBRuntime::with_options(
            RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let endpoint = format!("http://{address}");

        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            server.serve_on(listener).await.expect("gRPC server");
        });

        primary
            .execute_query("CREATE TABLE bidi_t (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create table");
        primary
            .execute_query("INSERT INTO bidi_t (id, v) VALUES (1, 'a')")
            .expect("insert 1");
        let head = primary.primary_logical_head_lsn();
        assert!(head >= 2);

        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .expect("endpoint")
            .connect()
            .await
            .expect("connect");
        let mut client = RedDbClient::new(channel);
        let (tx, rx) = tokio::sync::mpsc::channel::<crate::grpc::proto::WalStreamBidiRequest>(16);
        tx.send(crate::grpc::proto::WalStreamBidiRequest {
            open: Some(crate::grpc::proto::WalStreamRequest {
                version: 1,
                since_lsn: 0,
                max_count: 64,
                replica_id: Some("bidi-rep-1".into()),
                term: primary.current_replication_term(),
                await_data: true,
                await_timeout_ms: 5_000,
                routing_endpoints: std::collections::HashMap::new(),
                max_chunk_bytes: 1024 * 1024,
                installed_snapshot_token: None,
            }),
            ack: None,
        })
        .await
        .expect("send open");

        let mut inbound = client
            .stream_wal_bidi(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .expect("open StreamWalBidi")
            .into_inner();
        let mut seen_lsn = 0u64;
        while seen_lsn < head {
            let chunk = tokio::time::timeout(Duration::from_secs(5), inbound.message())
                .await
                .expect("chunk timeout")
                .expect("chunk status")
                .expect("chunk");
            if let Some(last) = chunk.records.last() {
                seen_lsn = seen_lsn.max(last.lsn);
            }
        }

        // Send inline binary ACK directly on the bidi stream (NO unary AckReplicaLsn call).
        tx.send(crate::grpc::proto::WalStreamBidiRequest {
            open: None,
            ack: Some(crate::grpc::proto::WalStreamBidiAck {
                applied_lsn: seen_lsn,
                durable_lsn: seen_lsn,
                apply_errors_total: 0,
                divergence_total: 0,
            }),
        })
        .await
        .expect("send inline ack");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let snaps = primary.primary_replica_snapshots();
                if snaps
                    .iter()
                    .any(|s| s.id == "bidi-rep-1" && s.last_acked_lsn >= seen_lsn)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("primary must observe inline bidi ACK");

        drop(tx);
        task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b49_replica_re_resolves_endpoint_and_re_acks_after_primary_pod_ip_rotation() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::{CommitPolicy, ReplicationConfig};
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        struct DnsOverrideGuard(String);
        impl Drop for DnsOverrideGuard {
            fn drop(&mut self) {
                if let Some(map) = TEST_REPLICA_DNS_OVERRIDES.get() {
                    map.write().remove(&self.0);
                }
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary_pvc.rdb");
        let replica_path = dir.path().join("replica_pvc.rdb");
        let dns_endpoint = format!(
            "http://reddb-p-0.b49-test-{}.svc.cluster.local:50051",
            std::process::id()
        );
        let _dns_guard = DnsOverrideGuard(dns_endpoint.clone());

        // 1. Boot Primary Pod #1 on persistent PVC + port 1 inside its own
        //    child Tokio runtime so shutting it down cancels every spawned
        //    HTTP/2 handler task and releases the PVC file lock cleanly
        //    (matching a real Kubernetes pod termination).
        let rt1 = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("primary 1 tokio rt");
        let primary1 = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("primary 1");
        let listener1 = std::net::TcpListener::bind("127.0.0.1:0").expect("bind 1");
        let addr1 = listener1.local_addr().expect("addr 1");
        let target1 = format!("http://{addr1}");
        TEST_REPLICA_DNS_OVERRIDES
            .get_or_init(|| parking_lot::RwLock::new(std::collections::HashMap::new()))
            .write()
            .insert(dns_endpoint.clone(), target1);
        let server1 = RedDBGrpcServer::with_options(
            primary1.clone(),
            GrpcServerOptions {
                bind_addr: addr1.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        rt1.spawn(async move {
            let _ = server1.serve_on(listener1).await;
        });

        // 2. Boot persistent Replica pointing at the headless Service DNS name.
        let mut rep_cfg = ReplicationConfig::replica(dns_endpoint.clone());
        rep_cfg.poll_interval_ms = 25;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(rep_cfg)
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        replica.start_replica_loop(dns_endpoint.clone());

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !primary1.primary_replica_snapshots().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("replica connected to primary 1");

        // 3. Commit DDL + 3 synchronous `ack_n=1` rows on Primary #1.
        let p1_clone = primary1.clone();
        let head1 = tokio::task::spawn_blocking(move || {
            p1_clone
                .execute_query("CREATE TABLE b49_items (id INTEGER PRIMARY KEY, phase TEXT)")
                .expect("create table");
            for i in 1..=3i64 {
                p1_clone
                    .execute_query(&format!(
                        "INSERT INTO b49_items (id, phase) VALUES ({i}, 'before')"
                    ))
                    .expect("insert before");
                let lsn = p1_clone.primary_logical_head_lsn();
                p1_clone
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .expect("ack_n=1 before rotation");
            }
            p1_clone
                .primary_replication()
                .expect("primary 1 repl")
                .sync_durable_projections()
                .expect("sync projections before pod delete");
            p1_clone.primary_logical_head_lsn()
        })
        .await
        .expect("primary 1 writes");

        let r_wait1 = replica.clone();
        tokio::task::spawn_blocking(move || {
            r_wait1
                .wait_for_lsn(head1, Duration::from_secs(5))
                .expect("wait_for_lsn runtime")
                .expect("replica reached head1");
        })
        .await
        .expect("wait1");

        // 4. Simulate `kubectl delete pod reddb-p-0`: shut down Primary #1's
        //    runtime and drop its handle so all HTTP/2 connection tasks exit and
        //    release the PVC lock, reopen Primary #2 on the SAME persistent PVC
        //    at a BRAND-NEW address (port2), and flip the headless Service DNS
        //    record to port2.
        drop(primary1);
        tokio::task::spawn_blocking(move || {
            rt1.shutdown_timeout(Duration::from_secs(2));
        })
        .await
        .expect("shutdown primary 1 runtime");

        let primary2 = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("primary 2 reopened from PVC");
        let listener2 = std::net::TcpListener::bind("127.0.0.1:0").expect("bind 2");
        let addr2 = listener2.local_addr().expect("addr 2");
        assert_ne!(addr1, addr2, "rotated primary pod must bind a new endpoint");
        let target2 = format!("http://{addr2}");
        let server2 = RedDBGrpcServer::with_options(
            primary2.clone(),
            GrpcServerOptions {
                bind_addr: addr2.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task2 = tokio::spawn(async move {
            let _ = server2.serve_on(listener2).await;
        });

        // Flip CoreDNS record to Primary #2's rotated address.
        TEST_REPLICA_DNS_OVERRIDES
            .get()
            .expect("dns map")
            .write()
            .insert(dns_endpoint.clone(), target2);

        // 5. WITHOUT restarting the replica, Primary #2 must observe the replica
        //    reconnected and re-ACKed at >= head1 within 5 seconds!
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let synced = primary2
                    .primary_replica_snapshots()
                    .iter()
                    .any(|snap| snap.last_durable_lsn >= head1 || snap.last_acked_lsn >= head1);
                if synced {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("replica must re-resolve rotated primary endpoint and re-ACK without restart");

        // 6. Synchronous `ack_n=1` writes on Primary #2 must succeed with 0 commit_uncertain!
        let p2_clone = primary2.clone();
        let head2 = tokio::task::spawn_blocking(move || {
            for i in 4..=6i64 {
                p2_clone
                    .execute_query(&format!(
                        "INSERT INTO b49_items (id, phase) VALUES ({i}, 'after')"
                    ))
                    .expect("insert after rotation");
                let lsn = p2_clone.primary_logical_head_lsn();
                p2_clone
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .expect("ack_n=1 must succeed after primary Pod IP rotation");
            }
            p2_clone.primary_logical_head_lsn()
        })
        .await
        .expect("primary 2 writes");
        assert!(head2 > head1);

        let r_wait2 = replica.clone();
        tokio::task::spawn_blocking(move || {
            r_wait2
                .wait_for_lsn(head2, Duration::from_secs(5))
                .expect("wait_for_lsn runtime")
                .expect("replica reached head2 after rotation");
        })
        .await
        .expect("wait2");

        let count_res = replica
            .execute_query("SELECT COUNT(*) AS cnt FROM b49_items")
            .expect("replica count");
        assert_eq!(
            count_res.result.records[0].get("cnt"),
            Some(&Value::Integer(6)),
            "replica must retain all rows written before and after primary Pod IP rotation"
        );

        replica.stop_replica_loop();
        task2.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b49_observe_volumes_re_resolves_rotated_primary_endpoint() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::ReplicationConfig;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        struct DnsOverrideGuard(String);
        impl Drop for DnsOverrideGuard {
            fn drop(&mut self) {
                if let Some(map) = TEST_REPLICA_DNS_OVERRIDES.get() {
                    map.write().remove(&self.0);
                }
            }
        }

        let dns_endpoint = format!(
            "http://reddb-p-0.b49-vol-{}.svc.cluster.local:50051",
            std::process::id()
        );
        let _dns_guard = DnsOverrideGuard(dns_endpoint.clone());

        let primary1 = RedDBRuntime::with_options(
            RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
        )
        .expect("primary 1");
        let listener1 = std::net::TcpListener::bind("127.0.0.1:0").expect("bind 1");
        let addr1 = listener1.local_addr().expect("addr 1");
        TEST_REPLICA_DNS_OVERRIDES
            .get_or_init(|| parking_lot::RwLock::new(std::collections::HashMap::new()))
            .write()
            .insert(dns_endpoint.clone(), format!("http://{addr1}"));
        let server1 = RedDBGrpcServer::with_options(
            primary1.clone(),
            GrpcServerOptions {
                bind_addr: addr1.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task1 = tokio::spawn(async move {
            let _ = server1.serve_on(listener1).await;
        });

        let replica = RedDBRuntime::with_options(
            RedDBOptions::temporary()
                .with_replication(ReplicationConfig::replica(dns_endpoint.clone()))
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        let client1 = connect_replica_client(&dns_endpoint)
            .await
            .expect("connect primary 1");
        let (client_tx, client_rx) = tokio::sync::watch::channel(client1);
        let auth = crate::replication::request_auth::ReplicaRequestAuth::from_env().expect("auth");
        let obs_task = tokio::spawn(replica.clone().observe_volumes(
            client_rx,
            auth,
            "b49-vol-rep".to_string(),
            dns_endpoint.clone(),
        ));

        // Kill Primary #1, boot Primary #2 at a new port, and rotate DNS + channel.
        task1.abort();
        let _ = task1.await;
        let primary2 = RedDBRuntime::with_options(
            RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
        )
        .expect("primary 2");
        primary2
            .primary_replication()
            .expect("primary 2 repl")
            .register_replica("b49-vol-rep".into());
        let p2_id = primary2.node_id();
        let listener2 = std::net::TcpListener::bind("127.0.0.1:0").expect("bind 2");
        let addr2 = listener2.local_addr().expect("addr 2");
        TEST_REPLICA_DNS_OVERRIDES
            .get()
            .expect("dns map")
            .write()
            .insert(dns_endpoint.clone(), format!("http://{addr2}"));
        let server2 = RedDBGrpcServer::with_options(
            primary2.clone(),
            GrpcServerOptions {
                bind_addr: addr2.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task2 = tokio::spawn(async move {
            let _ = server2.serve_on(listener2).await;
        });

        let client2 = connect_replica_client(&dns_endpoint)
            .await
            .expect("connect primary 2");
        let _ = client_tx.send(client2);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let topology = replica.volume_topology("b49-vol-rep".to_string(), None);
                let observed = topology.get("group_id").and_then(|v| v.as_str());
                if observed == Some(p2_id.as_str()) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("observe_volumes must switch to rotated primary endpoint");

        drop(client_tx);
        obs_task.abort();
        task2.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wal_first_bidi_ack_and_wait_for_lsn_survives_promotion_with_zero_loss() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::{CommitPolicy, ReplicationConfig};
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        let primary_cfg = ReplicationConfig::primary();
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_replication(primary_cfg),
        )
        .expect("primary");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let endpoint = format!("http://{address}");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            server.serve_on(listener).await.expect("gRPC server");
        });

        let mut rep_cfg = ReplicationConfig::replica(endpoint.clone());
        rep_cfg.poll_interval_ms = 20;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(rep_cfg)
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        let replica_id = replica.resolve_replica_id();
        replica.start_replica_loop(endpoint);

        // Wait for replica to register on primary before synchronous `ack_n=1` writes.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !primary.primary_replica_snapshots().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("replica connected to primary");

        // DDL barrier + 40 synchronous `ack_n=1` inserts exercising primary async
        // projection + immediate `wal_buffer` wake + replica WAL-first `durable_lsn`
        // inline bidi ACK + Stage-2 coalesced apply.
        let p_clone = primary.clone();
        let head = tokio::task::spawn_blocking(move || {
            p_clone
                .execute_query("CREATE TABLE wf_items (id INTEGER PRIMARY KEY, val INTEGER)")
                .expect("create table");
            for i in 1..=40i64 {
                p_clone
                    .execute_query(&format!(
                        "INSERT INTO wf_items (id, val) VALUES ({i}, {})",
                        i * 3
                    ))
                    .expect("sync insert");
                let lsn = p_clone.primary_logical_head_lsn();
                p_clone
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .expect("ack_n=1 must wake on WAL-first durable_lsn");
            }
            p_clone.primary_logical_head_lsn()
        })
        .await
        .expect("primary writes");
        assert!(head >= 41);

        // Causal read-your-writes via PG 19-style `wait_for_lsn` (`LsnWaitRegistry`)
        // must wait for Stage-2 apply and expose all 40/40 rows.
        let r_wait = replica.clone();
        tokio::task::spawn_blocking(move || {
            r_wait
                .wait_for_lsn(head, Duration::from_secs(10))
                .expect("wait_for_lsn runtime")
                .expect("wait_for_lsn must reach primary head");
        })
        .await
        .expect("wait task");

        let count_res = replica
            .execute_query("SELECT COUNT(*) AS cnt, SUM(val) AS total FROM wf_items")
            .expect("replica query");
        assert_eq!(
            count_res.result.records[0].get("cnt"),
            Some(&Value::Integer(40))
        );
        assert_eq!(
            count_res.result.records[0].get("total"),
            Some(&Value::Integer(3 * (40 * 41 / 2)))
        );

        // Primary async projection sync barrier must bring durable_projection_lsn to head.
        primary
            .primary_replication()
            .expect("primary repl")
            .sync_durable_projections()
            .expect("sync primary projections");
        assert!(
            primary
                .primary_replication()
                .expect("primary repl")
                .durable_projection_lsn()
                >= head
        );

        // Hot promotion drains Stage 2, validates relay, and preserves 40/40 rows.
        let promoted = replica
            .promote_to_primary_in_process(&replica_id, 2, head)
            .expect("hot promote replica");
        assert_eq!(promoted.term, 2);
        let post_promote = replica
            .execute_query("SELECT COUNT(*) AS cnt FROM wf_items")
            .expect("post-promote query");
        assert_eq!(
            post_promote.result.records[0].get("cnt"),
            Some(&Value::Integer(40))
        );

        task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b48_1p1r_native_kv_inserts_overwrites_incr_cas_stay_on_wal_first_fast_path() {
        use crate::api::DurabilityMode;
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::{CommitPolicy, ReplicationConfig};
        use crate::storage::profile::StorageDeployPreset;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("b48_primary.rdb");
        let replica_path = dir.path().join("b48_replica.rdb");

        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .expect("primary profile")
                .with_durability_mode(DurabilityMode::WalDurableGrouped)
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let endpoint = format!("http://{address}");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });

        let mut rep_cfg = ReplicationConfig::replica(endpoint.clone());
        rep_cfg.poll_interval_ms = 20;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .expect("replica profile")
                .with_durability_mode(DurabilityMode::WalDurableGrouped)
                .with_replication(rep_cfg)
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        let replica_id = replica.resolve_replica_id();
        replica.start_replica_loop(endpoint);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !primary.primary_replica_snapshots().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("replica connected to primary");

        // Exercise brand-new KV PUT inserts, 150 KV PUT overwrites
        // (`ChangeOperation::Transaction` with compact RCB1 members), 40 KV INCR
        // increments, 10 KV CAS swaps, and Strict-mode overwrites under sync
        // `CommitPolicy::AckN(1)`.
        let p_clone = primary.clone();
        let head = tokio::task::spawn_blocking(move || {
            p_clone
                .execute_query("CREATE KV bench")
                .expect("create kv catalog");
            for k in 0..20usize {
                p_clone
                    .execute_query(&format!("KV PUT bench.k{k} = 'init-{k}' EXPIRE 600s"))
                    .expect("kv insert");
            }
            for round in 1..=150usize {
                let k = round % 20;
                p_clone
                    .execute_query(&format!("KV PUT bench.k{k} = 'round-{round}'"))
                    .expect("kv overwrite");
                let lsn = p_clone.primary_logical_head_lsn();
                p_clone
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .expect("ack_n=1 kv overwrite");
            }
            for _ in 0..40usize {
                p_clone
                    .execute_query("KV INCR bench.hits")
                    .expect("kv incr");
            }
            p_clone
                .execute_query("KV PUT bench.cas_key = 'v0'")
                .expect("seed cas");
            for step in 0..10usize {
                p_clone
                    .execute_query(&format!(
                        "KV CAS bench.cas_key EXPECT 'v{step}' SET 'v{}'",
                        step + 1
                    ))
                    .expect("kv cas");
            }
            // Switch to `durability.mode = 'strict'` and run additional
            // overwrites to verify zero-flush_paged_state strict WAL fusion.
            p_clone
                .execute_query("SET CONFIG durability.mode = 'strict'")
                .expect("set strict");
            for step in 1..=20usize {
                p_clone
                    .execute_query(&format!("KV PUT bench.strict_key = 's-{step}'"))
                    .expect("strict kv overwrite");
                let lsn = p_clone.primary_logical_head_lsn();
                p_clone
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .expect("strict ack_n=1");
            }
            p_clone.primary_logical_head_lsn()
        })
        .await
        .expect("primary kv writes");
        assert!(head >= 240, "expected >= 240 logical LSNs, got {head}");

        let r_wait = replica.clone();
        tokio::task::spawn_blocking(move || {
            r_wait
                .wait_for_lsn(head, Duration::from_secs(15))
                .expect("wait_for_lsn runtime")
                .expect("replica must apply all KV writes");
        })
        .await
        .expect("wait task");

        // Verify Replica stayed on the WAL-first `wal_stage.bin` + `RRP1` fast
        // path instead of creating 200+ individual relay segments + O(N^2)
        // manifest rewrites.
        let plan = replica
            .primary_replica_file_plan()
            .expect("replica file plan");
        let manifest_path = plan.relay_manifest_path(&replica_id);
        let segment_count = if manifest_path.exists() {
            reddb_file::ReplicaRelayLogManifest::read_from_path(&manifest_path)
                .expect("replica relay manifest")
                .segments
                .len()
        } else {
            0
        };
        assert!(
            segment_count <= 8,
            "B-48 regression: KV overwrites fell off the WAL-first fast path and created {segment_count} relay segments",
        );

        // Verify exact Primary == Replica parity for every KV key, counter, CAS,
        // and strict overwrite.
        for k in 0..20usize {
            let p_val = primary
                .execute_query(&format!("KV GET bench.k{k}"))
                .expect("primary get");
            let r_val = replica
                .execute_query(&format!("KV GET bench.k{k}"))
                .expect("replica get");
            assert_eq!(
                p_val.result.records[0].get("value"),
                r_val.result.records[0].get("value"),
                "key bench.k{k} diverged"
            );
        }
        assert_eq!(
            replica
                .execute_query("KV GET bench.hits")
                .expect("replica hits")
                .result
                .records[0]
                .get("value"),
            Some(&Value::Integer(40))
        );
        assert_eq!(
            replica
                .execute_query("KV GET bench.cas_key")
                .expect("replica cas")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("v10"))
        );
        assert_eq!(
            replica
                .execute_query("KV GET bench.strict_key")
                .expect("replica strict")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("s-20"))
        );

        // Live KV count on Replica must match Primary (23 distinct keys, zero
        // duplicate live versions from overwritten keys).
        let p_list = primary.execute_query("KV LIST bench").expect("p list");
        let r_list = replica.execute_query("KV LIST bench").expect("r list");
        assert_eq!(p_list.result.records.len(), 23);
        assert_eq!(r_list.result.records.len(), 23);

        // Hot promotion drains Stage 2 cleanly and preserves all 23 live keys.
        let promoted = replica
            .promote_to_primary_in_process(&replica_id, 2, head)
            .expect("hot promote replica");
        assert_eq!(promoted.term, 2);
        assert_eq!(
            replica
                .execute_query("KV GET bench.hits")
                .expect("post-promote hits")
                .result
                .records[0]
                .get("value"),
            Some(&Value::Integer(40))
        );
        assert_eq!(
            replica
                .execute_query("KV LIST bench")
                .expect("post-promote list")
                .result
                .records
                .len(),
            23
        );

        task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replica_keeps_running_when_a_change_removes_nothing() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::ReplicationConfig;
        use crate::storage::profile::StorageDeployPreset;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        let dir = tempfile::tempdir().expect("tempdir");
        let open = |name: &str, replication| {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join(name))
                    .with_storage_profile(
                        StorageDeployPreset::PrimaryReplicaProductionHa.selection(),
                    )
                    .expect("profile")
                    .with_replication(replication)
                    .with_replica_loop_enabled(false),
            )
            .expect(name)
        };
        let primary = open("primary.rdb", ReplicationConfig::primary());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let endpoint = format!("http://{address}");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        let mut config = ReplicationConfig::replica(endpoint.clone());
        config.poll_interval_ms = 20;
        let replica = open("replica.rdb", config);
        replica.start_replica_loop(endpoint);

        let (writer, reader) = (primary.clone(), replica.clone());
        tokio::task::spawn_blocking(move || {
            // Each statement arrives alone.
            let run = |sql: &str| {
                writer.execute_query(sql).expect(sql);
                reader
                    .wait_for_lsn(writer.primary_logical_head_lsn(), Duration::from_secs(15))
                    .expect(sql)
                    .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            };
            let rows = |runtime: &RedDBRuntime| {
                let read = runtime.execute_query("SELECT id FROM items").expect("read");
                read.result.records.len()
            };
            run("CREATE TABLE items (id INT)");
            run("CREATE QUEUE empty");
            run("DROP QUEUE empty");
            run("CREATE QUEUE jobs");
            run("QUEUE GROUP CREATE jobs workers");
            run("QUEUE PUSH jobs 'one'");
            run("DROP QUEUE jobs");
            run("INSERT INTO items (id) VALUES (1)");
            assert_eq!((rows(&writer), rows(&reader)), (1, 1));

            let store = reader.db().store();
            let items = store.get_collection("items").expect("items");
            for row in items.query_all(|_| true) {
                store.delete("items", row.id).expect("lose the row");
            }
            run("DELETE FROM items WHERE id = 1");
            run("INSERT INTO items (id) VALUES (2)");
            assert_eq!((rows(&writer), rows(&reader)), (1, 1));
        })
        .await
        .expect("statements");

        replica.stop_replica_loop();
        task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn primary_replicates_create_table_pk_index_and_secondary_index_to_replica() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::ReplicationConfig;
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;

        let primary = RedDBRuntime::with_options(
            RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let endpoint = format!("http://{address}");

        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            server.serve_on(listener).await.expect("gRPC server");
        });

        let mut cfg = ReplicationConfig::replica(endpoint.clone());
        cfg.poll_interval_ms = 20;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::temporary()
                .with_replication(cfg)
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        replica.start_replica_loop(endpoint);

        // 1. CREATE TABLE + CREATE INDEX on primary must replicate BEFORE any row is inserted.
        primary
            .execute_query(
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance INTEGER)",
            )
            .expect("create table on primary");
        primary
            .execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
            .expect("create index on primary");

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let has_table = replica
                    .execute_query("SELECT COUNT(*) AS cnt FROM accounts")
                    .is_ok();
                let indices = replica.index_store_ref().list_indices("accounts");
                let has_pk = indices.iter().any(|i| i.name == "__pk_idx_accounts");
                let has_sec = indices.iter().any(|i| i.name == "idx_accounts_tenant");
                if has_table && has_pk && has_sec {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("empty table, PK index, and secondary index must replicate to replica");

        // 2. Multi-row inserts replicate via apply_replica_batch and populate replica indexes.
        for i in 1..=25i64 {
            primary
                .execute_query(&format!(
                    "INSERT INTO accounts (id, tenant, balance) VALUES ({i}, 't-{}', {})",
                    i % 5,
                    i * 10
                ))
                .expect("insert on primary");
        }

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(res) = replica.execute_query("SELECT COUNT(*) AS cnt FROM accounts") {
                    if matches!(
                        res.result.records.first().and_then(|r| r.get("cnt")),
                        Some(Value::Integer(25))
                    ) {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("all 25 rows must replicate to replica");

        // Verify PK lookup and secondary index lookup return exact matches on the replica.
        let pk_res = replica
            .execute_query("SELECT id, balance FROM accounts WHERE id = 17")
            .expect("pk lookup on replica");
        assert_eq!(pk_res.result.records.len(), 1);
        assert_eq!(
            pk_res.result.records[0].get("balance"),
            Some(&Value::Integer(170))
        );
        let tenant_res = replica
            .execute_query("SELECT COUNT(*) AS cnt FROM accounts WHERE tenant = 't-2'")
            .expect("secondary index lookup on replica");
        assert_eq!(
            tenant_res.result.records[0].get("cnt"),
            Some(&Value::Integer(5))
        );

        replica.stop_replica_loop();
        task.abort();
    }

    #[test]
    fn legacy_wal_fallback_is_only_for_old_servers() {
        assert!(should_fallback_to_legacy_wal(
            &tonic::Status::unimplemented("old primary")
        ));
        for status in [
            tonic::Status::unauthenticated("bad credential"),
            tonic::Status::permission_denied("missing capability"),
            tonic::Status::resource_exhausted("record too large"),
            tonic::Status::data_loss("invalid chunk"),
        ] {
            assert!(
                !should_fallback_to_legacy_wal(&status),
                "must not downgrade after {status}"
            );
        }
    }

    #[test]
    fn catchup_mode_from_wire_defaults_to_basebackup_then_wal() {
        assert_eq!(
            catchup_mode_from_wire(None),
            reddb_file::ReplicaCatchupMode::BaseBackupThenWal
        );
        assert_eq!(
            catchup_mode_from_wire(Some(&reddb_wire::replication::CatchupModeReply {
                mode: reddb_wire::replication::CatchupMode::BaseBackupThenWal,
                available_from_lsn: Some(10),
                replica_lsn: Some(3),
                reason: None,
            })),
            reddb_file::ReplicaCatchupMode::BaseBackupThenWal
        );
        assert_eq!(
            catchup_mode_from_wire(Some(&reddb_wire::replication::CatchupModeReply {
                mode: reddb_wire::replication::CatchupMode::Reclone,
                available_from_lsn: None,
                replica_lsn: None,
                reason: Some("slot-invalidated".to_string()),
            })),
            reddb_file::ReplicaCatchupMode::Reclone
        );
    }

    #[test]
    fn replication_health_persists_catchup_mode_for_operator_state() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.persist_replication_health_with_catchup_mode(
            "reclone_required",
            "no usable basebackup is available",
            Some(10),
            Some(3),
            Some(reddb_file::ReplicaCatchupMode::Reclone),
        );

        assert_eq!(
            runtime.config_string("replication.state", ""),
            "reclone_required"
        );
        assert_eq!(
            runtime.config_string("replication.catchup_mode", ""),
            "reclone"
        );
        assert_eq!(
            runtime.config_string("replication.last_error", ""),
            "no usable basebackup is available"
        );
    }

    #[test]
    fn repeated_replication_health_does_not_persist_a_new_timestamp() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.persist_replication_health("connecting", "primary unavailable", None, None);
        runtime
            .inner
            .db
            .snapshot()
            .store()
            .set_config_tree("replication", &crate::json!({ "updated_at_unix_ms": 7 }));

        runtime.persist_replication_health("connecting", "primary unavailable", None, None);

        assert_eq!(
            runtime.config_u64("replication.updated_at_unix_ms", 0),
            7,
            "an unchanged retry must not create durable storage churn"
        );
        runtime.persist_replication_health("healthy", "", Some(3), Some(1));
        assert_ne!(
            runtime.config_u64("replication.updated_at_unix_ms", 0),
            7,
            "a real health transition must still be persisted"
        );
    }

    #[test]
    fn reconnecting_replica_retains_the_last_observed_primary_frontier() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.persist_replication_health("healthy", "", Some(42), Some(7));

        runtime.persist_replication_health("connecting", "primary unavailable", None, None);

        assert_eq!(
            runtime.config_u64("replication.last_seen_primary_lsn", 0),
            42
        );
        assert_eq!(runtime.config_u64("replication.last_seen_oldest_lsn", 0), 7);
    }

    #[test]
    fn copies_that_fail_are_fetched_less_and_less_often() {
        let seconds = |wait: std::time::Duration| wait.as_secs_f32();
        let mut copies = UnusableCopies::default();
        let full_disk = NewCopyError::Failed(RedDBError::Internal("disk full".into()));
        let waits: Vec<f32> = (0..14)
            .map(|_| seconds(copies.note(&full_disk, 100).2))
            .collect();
        assert_eq!(waits[..4], [0.25, 0.5, 1.0, 2.0]);
        assert_eq!(waits[13], 15.0 * 60.0);
        assert!(copies.needs_update.is_none());

        let mut copies = UnusableCopies::default();
        let lost = NewCopyError::Interrupted("connection reset".into());
        let last = (0..40).map(|_| copies.note(&lost, 100)).last();
        let (state, _, wait) = last.expect("last failure");
        assert_eq!((state, seconds(wait)), ("rebootstrap_error", 60.0));
    }

    #[test]
    fn rebootstrap_ready_message_treats_reclone_as_executed_reclone_basebackup() {
        assert_eq!(
            rebootstrap_ready_message(reddb_file::ReplicaCatchupMode::Reclone, 42),
            "reclone basebackup staged at checkpoint_lsn=42; restart or store swap required"
        );
        assert_eq!(
            rebootstrap_ready_message(reddb_file::ReplicaCatchupMode::BaseBackupThenWal, 42),
            "basebackup staged at checkpoint_lsn=42; restart or store swap required"
        );
    }

    #[test]
    fn rejoin_startup_consumes_follow_wal_plan() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.inner.db.snapshot().store().set_config_tree(
            "replication",
            &crate::json!({
                "state": "rejoin_follow_wal",
                "rejoin_start_lsn": 950,
            }),
        );

        assert_eq!(
            runtime.replica_rejoin_startup(1_200),
            ReplicaRejoinStartup::Continue {
                since_lsn: 950,
                force_reclone: false,
            }
        );
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 950);
        assert_eq!(runtime.config_string("replication.state", ""), "rejoining");
    }

    #[test]
    fn rejoin_startup_blocks_until_rewind_or_reclone_is_executed() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.inner.db.snapshot().store().set_config_tree(
            "replication",
            &crate::json!({
                "state": "rejoin_rewind_required",
                "rejoin_target_timeline": 3,
                "rejoin_rewind_to_lsn": 42,
            }),
        );

        assert_eq!(
            runtime.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Blocked {
                state: "rejoin_rewind_required",
                message:
                    "timeline rejoin requires confirmed physical rewind to timeline 3 at LSN 42 before WAL apply can resume"
                        .to_string(),
            }
        );
    }

    #[test]
    fn rejoin_startup_does_not_trust_last_applied_lsn_without_rewind_confirmation() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.inner.db.snapshot().store().set_config_tree(
            "replication",
            &crate::json!({
                "state": "rejoin_rewind_required",
                "rejoin_target_timeline": 3,
                "rejoin_rewind_to_lsn": 42,
                "last_applied_lsn": 42,
            }),
        );

        assert_eq!(
            runtime.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Blocked {
                state: "rejoin_rewind_required",
                message:
                    "timeline rejoin requires confirmed physical rewind to timeline 3 at LSN 42 before WAL apply can resume"
                        .to_string(),
            }
        );
        assert_eq!(
            runtime.config_string("replication.state", ""),
            "rejoin_rewind_required"
        );
    }

    #[test]
    fn rejoin_startup_consumes_rewind_plan_after_confirmed_physical_rewind() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.inner.db.snapshot().store().set_config_tree(
            "replication",
            &crate::json!({
                "state": "rejoin_rewind_required",
                "rejoin_target_timeline": 3,
                "rejoin_rewind_to_lsn": 42,
                "last_applied_lsn": 77,
            }),
        );
        runtime.mark_replica_rejoin_rewind_confirmed(3, 42).unwrap();

        assert_eq!(
            runtime.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Continue {
                since_lsn: 42,
                force_reclone: false,
            }
        );
        assert_eq!(runtime.config_string("replication.state", ""), "rejoining");
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 42);
    }

    #[test]
    fn rejoin_startup_schedules_reclone_without_wal_apply() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
        runtime.inner.db.snapshot().store().set_config_tree(
            "replication",
            &crate::json!({
                "state": "reclone_required",
                "last_applied_lsn": 77,
            }),
        );

        assert_eq!(
            runtime.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Continue {
                since_lsn: 0,
                force_reclone: true,
            }
        );
        assert_eq!(
            runtime.config_string("replication.state", ""),
            "reclone_required"
        );
        assert_eq!(runtime.config_u64("replication.last_applied_lsn", 0), 77);
    }

    #[test]
    fn causal_replay_condvar_wakes_immediately_on_watermark_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("causal_condvar.rdb");
        // Seed an existing local database so replica boot skips initial network snapshot.
        drop(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("seed db"),
        );
        let mut options = RedDBOptions::persistent(&path).with_replication(
            crate::replication::ReplicationConfig::replica("http://127.0.0.1:1"),
        );
        options.replica_loop_enabled = false;
        let runtime = RedDBRuntime::with_options(options).expect("replica runtime");
        let notifier = runtime.clone();
        let bookmark = crate::replication::CausalBookmark::new(
            crate::replication::DEFAULT_REPLICATION_TERM,
            42,
        );

        let timed = std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some();
        let (parking, ready) = std::sync::mpsc::channel();
        let timeout = if timed {
            std::time::Duration::from_secs(5)
        } else {
            REPLAY_PARKING.set(Some(parking));
            // Watchdog for a broken handshake, independent of the latency budget.
            std::time::Duration::from_secs(60)
        };
        let started = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            if timed {
                std::thread::sleep(std::time::Duration::from_millis(10));
            } else {
                ready
                    .recv_timeout(timeout)
                    .expect("reader reached the causal wait");
            }
            notifier.publish_replica_watermark(Some(ReplicaReplayWatermark {
                term: crate::replication::DEFAULT_REPLICATION_TERM,
                first_lsn: 1,
                last_lsn: 42,
            }));
        });

        let outcome = runtime
            .wait_for_causal_replay(&bookmark, timeout)
            .expect("wait_for_causal_replay must not error");
        let elapsed = started.elapsed();
        handle.join().expect("notifier thread");
        assert!(
            outcome.is_ok(),
            "expected causal watermark reached, got {outcome:?}"
        );
        if timed {
            assert!(
                elapsed < std::time::Duration::from_millis(250),
                "causal replay including publisher startup took {elapsed:?}"
            );
        }

        let next = crate::replication::CausalBookmark::new(
            crate::replication::DEFAULT_REPLICATION_TERM,
            43,
        );
        assert!(matches!(
            runtime
                .wait_for_causal_replay(&next, std::time::Duration::ZERO)
                .unwrap(),
            Err(crate::replication::logical::BookmarkWaitError::Timeout {
                target_lsn: 43,
                applied_lsn: 42,
            })
        ));
    }

    #[test]
    fn replica_runtime_drop_terminates_background_replica_loop_and_releases_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("replica_clean_drop.rdb");
        // Seed an existing local database so replica boot spawns the background loop directly.
        drop(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("seed db"),
        );
        let options = RedDBOptions::persistent(&path).with_replication(
            crate::replication::ReplicationConfig::replica("http://127.0.0.1:1"),
        );
        let runtime = RedDBRuntime::with_options(options.clone()).expect("replica runtime");
        std::thread::sleep(std::time::Duration::from_millis(30));

        let drop_start = std::time::Instant::now();
        drop(runtime);
        let drop_elapsed = drop_start.elapsed();
        assert!(
            drop_elapsed < std::time::Duration::from_secs(2),
            "dropping a replica runtime must stop the background loop promptly, took {drop_elapsed:?}"
        );

        // Immediately reopening the same persistent file proves the background
        // replica thread dropped its `RuntimeInner` and released the file lock.
        let reopened = RedDBRuntime::with_options(options).expect("reopen replica after drop");
        drop(reopened);
    }

    #[test]
    fn flow_control_engages_during_primary_writes_when_sync_replica_stalls() {
        let options = RedDBOptions::in_memory().with_replication(
            crate::replication::ReplicationConfig::primary()
                .with_quorum(crate::replication::QuorumConfig::sync(1)),
        );
        let runtime = RedDBRuntime::with_options(options).expect("primary runtime");
        runtime.write_gate().flow_control().configure_soft_target(2);
        runtime
            .primary_replication()
            .expect("primary replication")
            .register_replica("stalled-sync-replica".to_string());

        runtime
            .execute_query("CREATE TABLE fc_items (id INT)")
            .expect("create table");
        // Write 3 rows without any replica ACK or /metrics scrape.
        for i in 1..=3 {
            let _ = runtime.execute_query(&format!("INSERT INTO fc_items (id) VALUES ({i})"));
        }
        // Now lag > soft_target (2); the next write MUST be throttled at check_write
        // even though no ACK arrived and nobody scraped /metrics.
        let err = runtime
            .execute_query("INSERT INTO fc_items (id) VALUES (999)")
            .expect_err("stalled sync replica must engage flow-control throttle on writes");
        assert!(
            err.to_string().to_ascii_lowercase().contains("throttl")
                || err.to_string().to_ascii_lowercase().contains("lag")
                || matches!(err, RedDBError::ReadOnly(_)),
            "expected flow-control rejection, got {err}"
        );
    }

    #[test]
    fn peek_compact_change_header_matches_full_decode_across_flags_and_rejects_truncated() {
        let samples = [
            ChangeRecord {
                term: 3,
                lsn: 42,
                timestamp: 123456,
                operation: ChangeOperation::Insert,
                collection: "orders".into(),
                entity_id: 99,
                entity_kind: "row".into(),
                entity_bytes: Some(vec![1, 2, 3, 4, 5]),
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            },
            ChangeRecord {
                term: 7,
                lsn: 1001,
                timestamp: 999999,
                operation: ChangeOperation::Update,
                collection: "metrics".into(),
                entity_id: 555,
                entity_kind: "timeseries".into(),
                entity_bytes: Some(vec![9u8; 64]),
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: Some(3),
                ownership_epoch: Some(11),
            },
            ChangeRecord {
                term: 9,
                lsn: 1002,
                timestamp: 999999,
                operation: ChangeOperation::Delete,
                collection: "kv".into(),
                entity_id: 77,
                entity_kind: "kv".into(),
                entity_bytes: None,
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: Some(1),
                ownership_epoch: Some(4),
            },
            ChangeRecord::for_refresh(1003, 999999, "items", vec![vec![1, 2]]).with_term(9),
            ChangeRecord::for_transaction(1004, 999999, vec![]).with_term(9),
            {
                let mut ddl = ChangeRecord::for_transaction(1005, 999999, vec![]).with_term(9);
                ddl.metadata = Some(ChangeOperation::CreateKv.as_wire_str().into());
                ddl
            },
        ];

        for rec in &samples {
            let compact = rec.encode_compact();
            let peeked = peek_compact_change_header(&compact)
                .expect("valid RCB1 frame must peek without allocations");
            assert_eq!(
                peeked,
                CompactChangeHeader {
                    operation: rec.operation,
                    term: rec.term,
                    lsn: rec.lsn,
                    ownership_epoch: rec.ownership_epoch,
                    has_metadata: rec.metadata.is_some(),
                }
            );
            // Legacy JSON must return None so caller falls back to full decode.
            let legacy = rec.encode();
            assert_eq!(peek_compact_change_header(&legacy), None);
        }

        // Truncated entity payload inside RCB1 must be rejected cleanly.
        let mut truncated = samples[1].encode_compact();
        truncated.pop();
        assert_eq!(peek_compact_change_header(&truncated), None);
        // Short header must be rejected cleanly.
        assert_eq!(peek_compact_change_header(b"RCB1short"), None);
    }

    #[test]
    fn wal_chunk_coalescing_merges_buffered_records_and_defers_rebootstrap_or_overflow() {
        let mk_chunk = |lsns: &[u64], current_lsn: u64, needs_rebootstrap: bool| {
            reddb_wire::replication::WalStreamChunk {
                records: lsns
                    .iter()
                    .map(|&lsn| reddb_wire::replication::WalStreamRecord {
                        lsn,
                        data: vec![lsn as u8],
                    })
                    .collect(),
                current_lsn,
                oldest_available_lsn: Some(1),
                partial_resync: false,
                partial_resync_count: 1,
                needs_rebootstrap,
                invalidation_reason: None,
                catchup: None,
            }
        };

        let mut target = mk_chunk(&[1], 1, false);
        let mut endpoints = None;
        // Normal buffered chunk merges cleanly up to max_count=3.
        assert!(merge_wal_chunk_into(
            &mut target,
            &mut endpoints,
            mk_chunk(&[2, 3], 3, false),
            None,
            3
        )
        .is_none());
        assert_eq!(
            target.records.iter().map(|r| r.lsn).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(target.current_lsn, 3);

        // Overflow past max_count is deferred rather than dropped.
        let deferred = merge_wal_chunk_into(
            &mut target,
            &mut endpoints,
            mk_chunk(&[4], 4, false),
            None,
            3,
        )
        .expect("overflow chunk must be deferred");
        assert_eq!(deferred.0.records[0].lsn, 4);

        // Rebootstrap notice is never merged into a data chunk.
        let mut target2 = mk_chunk(&[1], 1, false);
        let deferred_rb = merge_wal_chunk_into(
            &mut target2,
            &mut endpoints,
            mk_chunk(&[], 5, true),
            None,
            10,
        )
        .expect("rebootstrap notice must be deferred");
        assert!(deferred_rb.0.needs_rebootstrap);
    }

    /// B-749. An older fault could leave two open versions of one row.
    #[test]
    fn a_row_that_was_visible_twice_stays_repaired() {
        use crate::replication::ReplicationConfig;
        use crate::runtime::execution_context::{
            clear_current_connection_id, set_current_connection_id,
        };
        use crate::storage::unified::store::ROW_VERSION_WALKS;
        use std::path::Path;

        fn open(path: &Path, replication: ReplicationConfig) -> RedDBRuntime {
            let profile = crate::StorageDeployPreset::PrimaryReplicaSmall.selection();
            let options = RedDBOptions::persistent(path)
                .with_storage_profile(profile)
                .expect("profile")
                .with_replication(replication);
            RedDBRuntime::with_options(options).expect("runtime")
        }
        fn copy_tree(from: &Path, to: &Path) {
            std::fs::create_dir(to).expect("folder");
            for entry in std::fs::read_dir(from).expect("read") {
                let entry = entry.expect("entry");
                let target = to.join(entry.file_name());
                if entry.file_type().expect("type").is_dir() {
                    copy_tree(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), target).expect("copy");
                }
            }
        }
        let numbers = |runtime: &RedDBRuntime, sql: &str| -> Vec<Vec<String>> {
            let result = runtime.execute_query(sql).expect(sql).result;
            let mut rows: Vec<Vec<String>> = result
                .records
                .iter()
                .map(|row| {
                    let columns = result.columns.iter();
                    columns.map(|name| format!("{:?}", row.get(name))).collect()
                })
                .collect();
            rows.sort();
            rows
        };
        const ALL: &str = "SELECT id, n FROM notes";

        let directory = tempfile::tempdir().expect("directory");
        let folder = directory.path().join("replica");
        std::fs::create_dir(&folder).expect("folder");
        let primary = open(
            &directory.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let replica = open(&folder.join("data.rdb"), ReplicationConfig::standalone());
        let position = std::cell::Cell::new(0);
        let follow = |replica: &RedDBRuntime, sql: &str| {
            primary.execute_query(sql).expect(sql);
            let applier = LogicalChangeApplier::new(position.get());
            let log = primary.primary_replication().expect("primary");
            for (_, bytes) in log.wal_buffer.read_since(position.get(), usize::MAX) {
                let change = ChangeRecord::decode(&bytes).expect("record");
                applier
                    .apply(&replica.db(), &change, ApplyMode::Replica)
                    .expect("apply");
                sync_replicated_change_aux_state(replica, &change);
            }
            position.set(applier.last_applied_lsn());
        };
        let same = |replica: &RedDBRuntime, when: &str| {
            let mut questions = vec![ALL.to_string(), "SELECT COUNT(*) FROM notes".to_string()];
            questions.extend((1..=6).map(|id| format!("SELECT id, n FROM notes WHERE id = {id}")));
            questions.extend(
                [10, 11, 12, 20, 21, 22, 30, 33, 40, 50, 51, 52]
                    .map(|n| format!("SELECT id, n FROM notes WHERE n = {n}")),
            );
            for sql in questions {
                assert_eq!(
                    numbers(replica, &sql),
                    numbers(&primary, &sql),
                    "{when}: {sql}"
                );
            }
        };
        for sql in [
            "CREATE TABLE notes (id INT PRIMARY KEY, n INT)",
            "CREATE INDEX by_n ON notes (n)",
            "INSERT INTO notes (id, n) VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)",
            "UPDATE notes SET n = 11 WHERE id = 1",
            "UPDATE notes SET n = 21 WHERE id = 2",
            "UPDATE notes SET n = 22 WHERE id = 2",
            // The same key again, but another row.
            "DELETE FROM notes WHERE id = 3",
            "INSERT INTO notes (id, n) VALUES (3, 33)",
        ] {
            follow(&replica, sql);
        }
        same(&replica, "before");

        // Open the first version of row 1 and the middle one of row 2 again.
        let store = replica.db().store();
        let manager = store.get_collection("notes").expect("notes");
        let number = |version: &crate::storage::UnifiedEntity| {
            let row = version.data.as_row().expect("row");
            row.get_field("n").cloned()
        };
        for n in [10, 21] {
            let mut version = manager
                .query_all(|version| number(version) == Some(reddb_types::Value::Integer(n)))
                .pop()
                .expect("old version");
            assert_ne!(version.xmax, 0);
            version.set_xmax(0);
            manager.update(version.clone()).expect("open again");
            store
                .persist_entities_to_pager("notes", &[version])
                .expect("persist");
        }
        drop((manager, store));
        drop(replica);
        let replica = open(&folder.join("data.rdb"), ReplicationConfig::standalone());
        assert_eq!(numbers(&replica, ALL).len(), 7, "two rows are doubled");

        // A running snapshot keeps its answer, also for the repaired rows.
        let reader = |sql: &str| {
            set_current_connection_id(77);
            let answer = numbers(&replica, sql);
            clear_current_connection_id();
            answer
        };
        reader("BEGIN ISOLATION LEVEL REPEATABLE READ");
        let before = reader(ALL);
        assert_eq!(before.len(), 7);
        follow(&replica, "UPDATE notes SET n = 51 WHERE id = 5");
        assert_eq!(reader(ALL), before);
        reader("COMMIT");
        same(&replica, "repaired");

        // A kill: the files as they are now, without a stop.
        let killed = directory.path().join("killed");
        copy_tree(&folder, &killed);
        drop(replica);
        let promoted = directory.path().join("promoted");
        copy_tree(&killed, &promoted);
        let reached = position.get();
        for (when, folder) in [("after a stop", &folder), ("after a kill", &killed)] {
            let replica = open(&folder.join("data.rdb"), ReplicationConfig::standalone());
            let left = replica
                .db()
                .store()
                .try_superseded_open_versions("notes", |_| false)
                .expect("read");
            assert!(left.is_empty(), "{when}: {left:?}");
            if when == "after a stop" {
                same(&replica, when);
                ROW_VERSION_WALKS.with(|walks| walks.set(0));
                follow(&replica, "UPDATE notes SET n = 52 WHERE id = 5");
                assert_eq!(ROW_VERSION_WALKS.with(|walks| walks.get()), 0);
                same(&replica, "the next update");
            } else {
                // It missed the last update, and gets it now.
                let now = position.replace(reached);
                follow(&replica, "UPDATE notes SET n = 41 WHERE id = 4");
                assert!(position.get() > now);
                same(&replica, when);
            }
        }

        let promoted = open(&promoted.join("data.rdb"), ReplicationConfig::primary());
        assert_eq!(numbers(&promoted, ALL).len(), 5);
        assert_eq!(
            numbers(&promoted, "SELECT id FROM notes WHERE n = 10").len(),
            0
        );
        for id in 1..=5 {
            let update = format!("UPDATE notes SET n = n + 100 WHERE id = {id}");
            promoted.execute_query(&update).expect("update");
        }
        let count = numbers(&promoted, "SELECT COUNT(*) AS n FROM notes WHERE n > 100");
        assert!(format!("{count:?}").contains("Integer(5)"), "{count:?}");
        assert_eq!(numbers(&promoted, ALL).len(), 5);
    }
}

impl RedDBRuntime {
    pub(super) fn replica_replay_watermark(&self) -> RedDBResult<Option<ReplicaReplayWatermark>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let saved = store.try_get_config("replication.replayed_wal")?;
        let Some(Value::Text(saved)) = saved else {
            return Ok(None);
        };
        if saved.is_empty() {
            return Ok(None);
        }
        let applied: ReplicaReplayWatermark = ::serde_json::from_str(&saved).map_err(|err| {
            crate::RedDBError::Internal(format!("invalid replica replay watermark: {err}"))
        })?;
        // Older replicas can have a cursor ahead of the verified watermark.
        Ok(
            (applied.last_lsn == self.config_u64("replication.last_applied_lsn", 0))
                .then_some(applied),
        )
    }

    pub(super) fn replica_cursor_config(
        lsn: u64,
        applied: Option<ReplicaReplayWatermark>,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
    ) -> RedDBResult<crate::serde_json::Value> {
        let replayed_wal = match applied {
            Some(applied) => ::serde_json::to_string(&applied)
                .map_err(|err| crate::RedDBError::Internal(err.to_string()))?,
            None => String::new(),
        };
        // Promotion compares the local cursor with the observed head. Publish
        // both before the ACK even if the health worker has not run yet.
        let mut cursor = crate::json!({
            "last_applied_lsn": lsn,
            "replayed_wal": replayed_wal,
            "last_seen_primary_lsn": primary_lsn,
            "updated_at_unix_ms": replica_health_updated_at_unix_ms(),
        });
        if let Some(oldest_available_lsn) = oldest_available_lsn {
            cursor["last_seen_oldest_lsn"] = crate::json!(oldest_available_lsn);
        }
        Ok(cursor)
    }

    /// Resolve this replica's stable identity (issue #812). The primary keys
    /// per-replica progress off this id, so it MUST be stable across reboots
    /// — a changing id would make the primary treat every restart as a brand
    /// new replica. Honours an operator-configured `replication.replica_id`
    /// first; otherwise generates one once and persists it so the next boot
    /// reuses the same value.
    pub(crate) fn resolve_replica_id(&self) -> String {
        let configured = self.config_string("replication.replica_id", "");
        if !configured.is_empty() {
            return configured;
        }
        let generated = crate::crypto::uuid::Uuid::new_v4().to_string();
        self.inner.db.snapshot().store().set_config_tree(
            "replication",
            &crate::json!({
                "replica_id": generated.clone()
            }),
        );
        generated
    }

    /// The state to report after a failed switch to a new copy, and the time to
    /// wait. Only a copy that is still there can be tried again.
    #[cfg(not(target_family = "wasm"))]
    fn state_after_failed_switch(
        &self,
        copies: &mut UnusableCopies,
        poll_ms: u64,
    ) -> (&'static str, std::time::Duration) {
        let db = self.db();
        let data_path = db.options().data_path.as_ref();
        if data_path.is_some_and(|path| {
            reddb_file::layout::rebootstrap_ready_marker_path(path).exists()
                && reddb_file::layout::rebootstrap_pending_path(path).exists()
        }) {
            (
                "rebootstrap_ready",
                std::time::Duration::from_millis(poll_ms.max(250)),
            )
        } else {
            let an_hour = std::time::Duration::from_secs(60 * 60);
            (
                "rebootstrap_error",
                copies.next_wait(WAIT_AFTER_A_BAD_COPY, an_hour),
            )
        }
    }

    fn persist_replication_health(
        &self,
        state: &str,
        last_error: &str,
        primary_lsn: Option<u64>,
        oldest_available_lsn: Option<u64>,
    ) {
        self.persist_replication_health_with_catchup_mode(
            state,
            last_error,
            primary_lsn,
            oldest_available_lsn,
            None,
        );
    }

    fn persist_replication_health_with_catchup_mode(
        &self,
        state: &str,
        last_error: &str,
        primary_lsn: Option<u64>,
        oldest_available_lsn: Option<u64>,
        catchup_mode: Option<reddb_file::ReplicaCatchupMode>,
    ) {
        let catchup_mode = catchup_mode
            .map(reddb_file::ReplicaCatchupMode::as_str)
            .unwrap_or("");
        // Issue #1243 — observe every persisted health transition for
        // reconnect telemetry. This is the single chokepoint the replica
        // loop routes all state changes through, so the counter sees each
        // link drop (`connecting`) and restore (`healthy`) exactly once.
        self.inner.replica_link_metrics.observe_state(state);
        if self.config_string("replication.state", "") == state
            && self.config_string("replication.last_error", "") == last_error
            && self.config_string("replication.catchup_mode", "") == catchup_mode
            && primary_lsn
                .is_none_or(|lsn| self.config_u64("replication.last_seen_primary_lsn", 0) == lsn)
            && oldest_available_lsn
                .is_none_or(|lsn| self.config_u64("replication.last_seen_oldest_lsn", 0) == lsn)
        {
            return;
        }
        let mut health = crate::json!({
            "state": state,
            "last_error": last_error,
            "catchup_mode": catchup_mode,
            "updated_at_unix_ms": replica_health_updated_at_unix_ms(),
        });
        // Connection failures and the asynchronous worker carry no observation
        // and must leave the frontier already stored by replay intact.
        if let Some(primary_lsn) = primary_lsn {
            health["last_seen_primary_lsn"] = crate::json!(primary_lsn);
        }
        if let Some(oldest_available_lsn) = oldest_available_lsn {
            health["last_seen_oldest_lsn"] = crate::json!(oldest_available_lsn);
        }
        let store = self.inner.db.snapshot().store();
        if state == "healthy" {
            if let Err(error) = store.publish_replica_control(None, &health) {
                tracing::warn!(%error, "failed to persist replica health");
            }
        } else {
            store.set_config_tree("replication", &health);
        }
    }

    pub(super) fn publish_replica_watermark(&self, watermark: Option<ReplicaReplayWatermark>) {
        self.inner
            .replica_watermark_signal
            .publish(
                watermark.map(|wm| crate::replication::lsn_wait::LsnWatermark {
                    term: wm.term,
                    first_lsn: wm.first_lsn,
                    last_lsn: wm.last_lsn,
                }),
            );
    }

    pub(crate) fn mark_replica_rejoin_rewind_confirmed(
        &self,
        target_timeline: u64,
        rewind_to_lsn: u64,
    ) -> RedDBResult<()> {
        self.inner.db.snapshot().store().try_set_config_tree(
            "replication",
            &crate::json!({
                "rejoin_rewind_confirmed_timeline": target_timeline,
                "rejoin_rewind_confirmed_lsn": rewind_to_lsn,
                "last_applied_lsn": rewind_to_lsn,
                "replayed_wal": "",
            }),
        )?;
        self.publish_replica_watermark(None);
        Ok(())
    }

    fn replica_rejoin_startup(&self, since_lsn: u64) -> ReplicaRejoinStartup {
        match self.config_string("replication.state", "").as_str() {
            "rejoin_follow_wal" => {
                let start_lsn = self.config_u64("replication.rejoin_start_lsn", since_lsn);
                self.inner.db.snapshot().store().set_config_tree(
                    "replication",
                    &crate::json!({
                        "state": "rejoining",
                        "last_applied_lsn": start_lsn,
                    }),
                );
                ReplicaRejoinStartup::Continue {
                    since_lsn: start_lsn,
                    force_reclone: false,
                }
            }
            "rejoin_rewind_required" => {
                let rewind_to_lsn = self.config_u64("replication.rejoin_rewind_to_lsn", 0);
                let target_timeline = self.config_u64("replication.rejoin_target_timeline", 0);
                let confirmed_lsn = self.config_u64("replication.rejoin_rewind_confirmed_lsn", 0);
                let confirmed_timeline =
                    self.config_u64("replication.rejoin_rewind_confirmed_timeline", 0);
                if confirmed_lsn == rewind_to_lsn
                    && confirmed_timeline == target_timeline
                    && rewind_to_lsn > 0
                {
                    self.inner.db.snapshot().store().set_config_tree(
                        "replication",
                        &crate::json!({
                            "state": "rejoining",
                            "last_applied_lsn": rewind_to_lsn,
                        }),
                    );
                    return ReplicaRejoinStartup::Continue {
                        since_lsn: rewind_to_lsn,
                        force_reclone: false,
                    };
                }
                ReplicaRejoinStartup::Blocked {
                    state: "rejoin_rewind_required",
                    message: format!(
                        "timeline rejoin requires confirmed physical rewind to timeline {target_timeline} at LSN {rewind_to_lsn} before WAL apply can resume"
                    ),
                }
            }
            "reclone_required" => ReplicaRejoinStartup::Continue {
                since_lsn: 0,
                force_reclone: true,
            },
            _ => ReplicaRejoinStartup::Continue {
                since_lsn,
                force_reclone: false,
            },
        }
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn run_replica_loop(
        &self,
        primary_addr: String,
        stopped: Arc<std::sync::atomic::AtomicBool>,
        shutdown_notify: Arc<tokio::sync::Notify>,
    ) {
        let endpoint = match reddb_wire::grpc_endpoint(&primary_addr) {
            Ok(endpoint) => endpoint,
            Err(message) => {
                let message = format!("address of the primary: {message}");
                tracing::error!("{message}; this replica receives nothing");
                self.persist_replication_health("config_error", &message, None, None);
                return;
            }
        };
        let poll_ms = self
            .inner
            .db
            .snapshot()
            .options()
            .replication
            .poll_interval_ms;
        let max_count = self
            .inner
            .db
            .snapshot()
            .options()
            .replication
            .max_batch_size;
        // Issue #812 — stable identity sent on every WAL pull so the primary
        // can self-register this replica and attribute pulls to it. When the
        // primary authenticates replication, its principal is also the slot
        // identity; allowing those names to drift would let this process forge
        // acknowledgements for another replica.
        let request_auth = match crate::replication::request_auth::ReplicaRequestAuth::from_env() {
            Ok(auth) => auth,
            Err(message) => {
                self.persist_replication_health("auth_error", message, None, None);
                return;
            }
        };
        let replica_id = if let Some(principal) = request_auth.principal() {
            let configured = self.config_string("replication.replica_id", "");
            if !configured.is_empty() && configured != principal {
                self.persist_replication_health(
                    "auth_error",
                    "replica identity differs from replication credential principal",
                    None,
                    None,
                );
                return;
            }
            self.inner
                .db
                .snapshot()
                .store()
                .set_config_tree("replication", &crate::json!({ "replica_id": principal }));
            principal.to_string()
        } else {
            self.resolve_replica_id()
        };
        if let Err(err) = self.recover_replica_stage_wal(&replica_id) {
            self.persist_replication_health(
                "cursor_error",
                &format!("failed to replay staged replica WAL: {err}"),
                None,
                None,
            );
            return;
        }
        let mut since_lsn = self.config_u64("replication.last_applied_lsn", 0);
        let force_reclone;
        match self.replica_rejoin_startup(since_lsn) {
            ReplicaRejoinStartup::Continue {
                since_lsn: planned,
                force_reclone: planned_reclone,
            } => {
                since_lsn = planned;
                force_reclone = planned_reclone;
            }
            ReplicaRejoinStartup::Blocked { state, message } => {
                self.persist_replication_health(state, &message, None, None);
                return;
            }
        }
        let installed_snapshot_token =
            self.config_string("replication.rebootstrap_snapshot_token", "");
        let mut installed_snapshot_token =
            (!installed_snapshot_token.is_empty()).then_some(installed_snapshot_token);

        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("reddb-replica-io")
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(_) => return,
        };

        runtime.block_on(async move {
            let mut client = loop {
                if stopped.load(AtomicOrdering::Acquire) {
                    return;
                }
                let notified = shutdown_notify.notified();
                if stopped.load(AtomicOrdering::Acquire) {
                    return;
                }
                let connect_result = tokio::select! {
                    _ = notified => return,
                    res = connect_replica_client(&endpoint) => res,
                };
                match connect_result {
                    Ok(client) => {
                        self.persist_replication_health("connecting", "", None, None);
                        break client;
                    }
                    Err(_) => {
                        self.persist_replication_health(
                            "connecting",
                            "waiting for primary connection",
                            None,
                            None,
                        );
                        if !cancellable_sleep(
                            std::time::Duration::from_millis(poll_ms.max(250)),
                            &stopped,
                            &shutdown_notify,
                        )
                        .await
                        {
                            return;
                        }
                    }
                }
            };

            if force_reclone {
                match self
                    .stage_primary_replica_rebootstrap_from_snapshot(&mut client, 4 * 1024 * 1024)
                    .await
                {
                    Ok(Some(checkpoint_lsn)) => {
                        self.persist_replication_health_with_catchup_mode(
                            "rebootstrap_ready",
                            &rebootstrap_ready_message(
                                reddb_file::ReplicaCatchupMode::Reclone,
                                checkpoint_lsn,
                            ),
                            None,
                            None,
                            Some(reddb_file::ReplicaCatchupMode::Reclone),
                        );
                    }
                    Ok(None) => {
                        self.persist_replication_health_with_catchup_mode(
                            "reclone_required",
                            "timeline rejoin requires reclone but no primary snapshot is available",
                            None,
                            None,
                            Some(reddb_file::ReplicaCatchupMode::Reclone),
                        );
                    }
                    Err(err) => {
                        let (state, message, _) = UnusableCopies::default().note(&err, poll_ms);
                        self.persist_replication_health_with_catchup_mode(
                            state,
                            &message,
                            None,
                            None,
                            Some(reddb_file::ReplicaCatchupMode::Reclone),
                        );
                    }
                }
                return;
            }

            // PLAN.md Phase 11.5 — stateful applier guards LSN
            // monotonicity across pulls. Seed with the persisted
            // `last_applied_lsn` so reboots don't lose the chain
            // pointer.
            let replayed_wal_init = match self.replica_replay_watermark() {
                Ok(applied) => applied.filter(|applied| applied.last_lsn == since_lsn),
                Err(err) => {
                    self.persist_replication_health("cursor_error", &err.to_string(), None, None);
                    return;
                }
            };
            self.publish_replica_watermark(replayed_wal_init);
            let starting_term = replayed_wal_init
                .map_or(crate::replication::DEFAULT_REPLICATION_TERM, |applied| {
                    applied.term
                })
                .max(self.current_replication_term());
            let shared_replayed_wal = Arc::new(parking_lot::Mutex::new(replayed_wal_init));
            let shared_applier = Arc::new(parking_lot::Mutex::new(
                LogicalChangeApplier::with_watermark_and_term_store(
                    since_lsn,
                    starting_term,
                    self.shared_term_store(),
                    self.inner.replica_apply_metrics.clone(),
                ),
            ));
            let health_writer = ReplicaHealthWriter::start(self.clone());
            let saves = Arc::new(SavesOfReplica::default());
            let stage_wal = if std::env::var(REPLICA_LOOP_CRASH_ENV).is_err() {
                self.replica_stage_wal_path(&replica_id)
                    .and_then(|path| {
                        super::impl_primary_replica_file::ReplicaStageWal::open(&path, since_lsn)
                            .ok()
                    })
                    .map(|wal| Arc::new(parking_lot::Mutex::new(wal)))
            } else {
                None
            };
            let mut pipelined_applier = stage_wal.as_ref().and_then(|_| {
                PipelinedReplicaApplier::start(
                    self.clone(),
                    replica_id.clone(),
                    Arc::clone(&shared_applier),
                    Arc::clone(&shared_replayed_wal),
                    Arc::clone(&saves),
                    since_lsn,
                )
            });
            let mut stage_wal_worker = match (stage_wal.as_ref(), pipelined_applier.as_ref()) {
                (Some(wal), Some(pipelined)) => ReplicaStageWalWorker::start(
                    self.clone(),
                    Arc::clone(wal),
                    pipelined.tx.clone(),
                    Arc::clone(&pipelined.shared_applied_lsn),
                    Arc::clone(&pipelined.shared_safe_reset_lsn),
                    health_writer.publisher(),
                    since_lsn,
                ),
                _ => None,
            };
            let mut has_pipelined_inflight = false;
            // Register the replica and publish a healthy link state before
            // entering the 30-second tail-follow wait on an empty primary.
            // Resume the long wait only after a successful pull, including on reconnect.
            let mut await_data = false;
            // The loop owns this executor. Its shutdown also drops the observation task.
            // Share a `watch` channel so volume observation swaps onto fresh DNS-resolved
            // gRPC clients immediately after a primary Pod IP rotation (`B-49`).
            let (client_tx, client_rx) = tokio::sync::watch::channel(client.clone());
            tokio::spawn(self.clone().observe_volumes(
                client_rx,
                request_auth.clone(),
                replica_id.clone(),
                endpoint.clone(),
            ));
            let mut binary_stream_supported = None;
            let mut bidi_stream_supported = None;
            let mut active_stream: Option<ActiveBinaryWalStream> = None;
            let mut needs_reconnect = false;
            let mut unusable_copies = UnusableCopies::default();
            // A crash or transport failure can leave the local durable cursor
            // ahead of the primary slot. Reconcile it before awaiting or
            // applying more WAL, and retain it until the primary accepts the ACK.
            let mut pending_ack_lsn = (since_lsn > 0).then_some(since_lsn);
            let mut prefetched = None;
            let mut relay_files = tokio::task::JoinSet::new();
            let mut has_buffered_relay = false;
            let persist_health_with_catchup =
                |state: &str, message: &str, primary_lsn, oldest_lsn, catchup| {
                    health_writer.discard_pending();
                    self.persist_replication_health_with_catchup_mode(
                        state, message, primary_lsn, oldest_lsn, catchup,
                    );
                };
            let persist_health = |state: &str, message: &str, primary_lsn, oldest_lsn| {
                persist_health_with_catchup(state, message, primary_lsn, oldest_lsn, None);
            };
            // A refused record comes again with every retry. Log it once.
            let refuse_record = |state: &str, message: &str, primary_lsn, oldest_lsn| {
                if self.config_string("replication.last_error", "") != message {
                    tracing::error!(
                        target: "reddb::replication::replica",
                        state,
                        error = message,
                        "this replica cannot apply a record and has stopped following the primary"
                    );
                }
                persist_health(state, message, primary_lsn, oldest_lsn);
            };

            'replay: loop {
                if stopped.load(AtomicOrdering::Acquire) {
                    break 'replay;
                }
                if self.lacks_room_for_copy() {
                    let runtime = self.clone();
                    let room = tokio::task::spawn_blocking(move || runtime.check_room_for_copy());
                    if !matches!(room.await, Ok(Ok(()))) {
                        // Without the numbers, so it is written once.
                        persist_health(
                            "disk_full",
                            "the disk is almost full; this replica goes on by itself when there is room",
                            None,
                            None,
                        );
                        if !cancellable_sleep(
                            std::time::Duration::from_millis(poll_ms.max(250)),
                            &stopped,
                            &shutdown_notify,
                        )
                        .await
                        {
                            break 'replay;
                        }
                        continue 'replay;
                    }
                }
                if needs_reconnect {
                    active_stream = None;
                    prefetched = None;
                    await_data = false;
                    binary_stream_supported = None;
                    bidi_stream_supported = None;
                    let notified = shutdown_notify.notified();
                    if stopped.load(AtomicOrdering::Acquire) {
                        break 'replay;
                    }
                    let reconnect_result = tokio::select! {
                        _ = notified => break 'replay,
                        res = connect_replica_client(&endpoint) => res,
                    };
                    match reconnect_result {
                        Ok(fresh_client) => {
                            client = fresh_client;
                            let _ = client_tx.send(client.clone());
                            needs_reconnect = false;
                            pending_ack_lsn = (since_lsn > 0).then_some(since_lsn);
                            tracing::info!(
                                target: "reddb::replication::replica",
                                endpoint = %endpoint,
                                since_lsn,
                                "reconnected replica gRPC client with fresh endpoint resolution"
                            );
                        }
                        Err(err) => {
                            persist_health(
                                "connecting",
                                &format!("waiting for primary reconnect: {err}"),
                                None,
                                None,
                            );
                            if !cancellable_sleep(
                                std::time::Duration::from_millis(poll_ms.max(250)),
                                &stopped,
                                &shutdown_notify,
                            )
                            .await
                            {
                                break 'replay;
                            }
                            continue 'replay;
                        }
                    }
                }
                let open = reddb_wire::replication::WalStreamOpen {
                    since_lsn,
                    max_count,
                    replica_id: Some(replica_id.clone()),
                    installed_snapshot_token: installed_snapshot_token.clone(),
                    term: self.current_replication_term(),
                    await_data: await_data && pending_ack_lsn.is_none(),
                    await_timeout_ms: 30_000,
                };
                let routing_endpoints = self.routing_endpoints();
                let pull_result = match prefetched.take() {
                    Some(result) => result,
                    None => {
                        let notified = shutdown_notify.notified();
                        if stopped.load(AtomicOrdering::Acquire) {
                            break 'replay;
                        }
                        tokio::select! {
                            _ = notified => break 'replay,
                            res = pull_wal_chunk(
                                &mut client,
                                &request_auth,
                                &open,
                                &routing_endpoints,
                                &mut binary_stream_supported,
                                &mut bidi_stream_supported,
                                &mut active_stream,
                            ) => res,
                        }
                    }
                };
                if let Err(error) = &pull_result {
                    if has_pipelined_inflight {
                        if let Some(ref sw) = stage_wal_worker {
                            if let Ok(durable) = sw.drain().await {
                                since_lsn = durable;
                            } else {
                                since_lsn = sw.shared_staged_lsn.load(AtomicOrdering::Acquire);
                            }
                        }
                        if let Some(ref pipelined) = pipelined_applier {
                            match pipelined.drain().await {
                                Ok(applied) => {
                                    since_lsn = since_lsn.max(applied);
                                }
                                Err(_) => {
                                    since_lsn = self.config_u64("replication.last_applied_lsn", 0);
                                }
                            }
                        }
                        has_pipelined_inflight = false;
                    }
                    active_stream = None;
                    prefetched = None;
                    await_data = false;
                    binary_stream_supported = None;
                    bidi_stream_supported = None;
                    needs_reconnect = true;
                    pending_ack_lsn = (since_lsn > 0).then_some(since_lsn);
                    tracing::warn!(
                        target: "reddb::replication::replica",
                        endpoint = %endpoint,
                        since_lsn,
                        error = %error,
                        "primary WAL stream request failed"
                    );
                    persist_health(
                        "connecting",
                        &format!("primary WAL stream request failed: {error}"),
                        None,
                        None,
                    );
                }
                match pull_result {
                    Ok((mut chunk, mut endpoints)) => {
                        await_data = true;
                        if !chunk.needs_rebootstrap && !chunk.records.is_empty() {
                            #[cfg(test)]
                            wait_if_held(&endpoint).await;
                            coalesce_buffered_stream_chunks(
                                &mut chunk,
                                &mut endpoints,
                                &mut active_stream,
                                &mut prefetched,
                                max_count,
                            )
                            .await;
                        }
                        self.cache_routing_primary_endpoints(endpoints);
                        // The primary can append WAL between sampling its head and
                        // reading the ordered chunk. Its records also prove the head.
                        let primary_lsn = chunk
                            .records
                            .last()
                            .map_or(chunk.current_lsn, |record| chunk.current_lsn.max(record.lsn));
                        let current_lsn = Some(primary_lsn);
                        let oldest_available_lsn = chunk.oldest_available_lsn;
                        if !chunk.needs_rebootstrap && installed_snapshot_token.is_some() {
                            if let Err(error) = self.inner.db.snapshot().store().try_set_config_tree(
                                "replication",
                                &crate::json!({
                                    "rebootstrap_snapshot_token": "",
                                }),
                            ) {
                                active_stream = None;
                                prefetched = None;
                                persist_health(
                                    "cursor_error",
                                    &format!(
                                        "failed to retire installed snapshot proof: {error}"
                                    ),
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    std::time::Duration::from_millis(poll_ms),
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue;
                            }
                            installed_snapshot_token = None;
                        }
                        if chunk.needs_rebootstrap {
                            if has_pipelined_inflight {
                                if let Some(ref sw) = stage_wal_worker {
                                    let _ = sw.drain().await;
                                }
                                if let Some(ref pipelined) = pipelined_applier {
                                    let _ = pipelined.drain().await;
                                }
                                has_pipelined_inflight = false;
                            }
                            active_stream = None;
                            let reason = chunk.invalidation_reason.as_deref().unwrap_or("unknown");
                            let catchup_mode = catchup_mode_from_wire(chunk.catchup.as_ref());
                            self.inner.db.begin_rebootstrap();
                            let staged_lsn = if self.config_string("replication.state", "")
                                == "rebootstrap_ready"
                            {
                                Some(self.config_u64("replication.rebootstrap_checkpoint_lsn", 0))
                            } else if let Some(message) = &unusable_copies.needs_update {
                                persist_health(
                                    "update_required",
                                    message,
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    WAIT_FOR_AN_UPDATE,
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue;
                            } else {
                                // Copying takes a while, and until then reads see old data.
                                persist_health_with_catchup(
                                    "rebootstrap_required",
                                    &format!(
                                        "{COPYING_AGAIN} (replication slot invalidated: {reason})"
                                    ),
                                    current_lsn,
                                    oldest_available_lsn,
                                    Some(catchup_mode),
                                );
                                match self
                                    .stage_primary_replica_rebootstrap_from_snapshot(
                                        &mut client,
                                        4 * 1024 * 1024,
                                    )
                                    .await
                                {
                                    Ok(lsn) => lsn,
                                    Err(err) => {
                                        active_stream = None;
                                        prefetched = None;
                                        await_data = false;
                                        needs_reconnect = true;
                                        let (state, message, wait) =
                                            unusable_copies.note(&err, poll_ms);
                                        persist_health_with_catchup(
                                            state,
                                            &message,
                                            current_lsn,
                                            oldest_available_lsn,
                                            Some(catchup_mode),
                                        );
                                        if !cancellable_sleep(
                                            wait,
                                            &stopped,
                                            &shutdown_notify,
                                        )
                                        .await
                                        {
                                            break 'replay;
                                        }
                                        continue;
                                    }
                                }
                            };
                            if let Some(checkpoint_lsn) = staged_lsn {
                                health_writer.discard_pending();
                                let rt_swap = self.clone();
                                match tokio::task::spawn_blocking(move || {
                                    rt_swap.complete_online_rebootstrap(checkpoint_lsn)
                                })
                                .await
                                {
                                    Ok(Ok(outcome)) => {
                                        unusable_copies = UnusableCopies::default();
                                        if let Some(ref sw) = stage_wal_worker {
                                            let _ = sw.drain().await;
                                        }
                                        if let Some(old) = pipelined_applier.take() {
                                            old.shutdown().await;
                                        }
                                        if let Some(old_sw) = stage_wal_worker.take() {
                                            old_sw.shutdown(false).await;
                                        }
                                        since_lsn = outcome.checkpoint_lsn;
                                        installed_snapshot_token = outcome.snapshot_token;
                                        *shared_replayed_wal.lock() = None;
                                        pending_ack_lsn = (since_lsn > 0).then_some(since_lsn);
                                        *shared_applier.lock() =
                                            LogicalChangeApplier::with_watermark_and_term_store(
                                                since_lsn,
                                                self.current_replication_term(),
                                                self.shared_term_store(),
                                                self.inner.replica_apply_metrics.clone(),
                                            );
                                        if let Some(ref wal) = stage_wal {
                                            let _ = wal.lock().truncate_all();
                                            pipelined_applier = PipelinedReplicaApplier::start(
                                                self.clone(),
                                                replica_id.clone(),
                                                Arc::clone(&shared_applier),
                                                Arc::clone(&shared_replayed_wal),
                                                Arc::clone(&saves),
                                                since_lsn,
                                            );
                                            stage_wal_worker =
                                                pipelined_applier.as_ref().and_then(|pipelined| {
                                                    ReplicaStageWalWorker::start(
                                                        self.clone(),
                                                        Arc::clone(wal),
                                                        pipelined.tx.clone(),
                                                        Arc::clone(&pipelined.shared_applied_lsn),
                                                        Arc::clone(
                                                            &pipelined.shared_safe_reset_lsn,
                                                        ),
                                                        health_writer.publisher(),
                                                        since_lsn,
                                                    )
                                                });
                                        }
                                        has_pipelined_inflight = false;
                                        persist_health_with_catchup(
                                            "healthy",
                                            "",
                                            current_lsn,
                                            oldest_available_lsn,
                                            Some(catchup_mode),
                                        );
                                        continue;
                                    }
                                    Ok(Err(err)) => {
                                        tracing::warn!(
                                            target: "reddb::replication::rebootstrap",
                                            error = %err,
                                            checkpoint_lsn,
                                            "this replica cannot switch to its new copy yet and still shows old data"
                                        );
                                        let (state, wait) = self.state_after_failed_switch(&mut unusable_copies, poll_ms);
                                        persist_health_with_catchup(
                                            state,
                                            &format!(
                                                "{} (online swap deferred: {err})",
                                                rebootstrap_ready_message(
                                                    catchup_mode,
                                                    checkpoint_lsn,
                                                )
                                            ),
                                            current_lsn,
                                            oldest_available_lsn,
                                            Some(catchup_mode),
                                        );
                                        if !cancellable_sleep(
                                            wait,
                                            &stopped,
                                            &shutdown_notify,
                                        )
                                        .await
                                        {
                                            break 'replay;
                                        }
                                        continue;
                                    }
                                    Err(err) => {
                                        let (state, wait) = self.state_after_failed_switch(&mut unusable_copies, poll_ms);
                                        persist_health_with_catchup(
                                            state,
                                            &format!("online swap task failed: {err}"),
                                            current_lsn,
                                            oldest_available_lsn,
                                            Some(catchup_mode),
                                        );
                                        if !cancellable_sleep(
                                            wait,
                                            &stopped,
                                            &shutdown_notify,
                                        )
                                        .await
                                        {
                                            break 'replay;
                                        }
                                        continue;
                                    }
                                }
                            }
                            persist_health_with_catchup(
                                "rebootstrap_required",
                                &format!("replication slot invalidated ({reason}); re-bootstrap required"),
                                current_lsn,
                                oldest_available_lsn,
                                Some(catchup_mode),
                            );
                            if !cancellable_sleep(
                                std::time::Duration::from_millis(poll_ms.max(250)),
                                &stopped,
                                &shutdown_notify,
                            )
                            .await
                            {
                                break 'replay;
                            }
                            continue;
                        }
                        if since_lsn > 0
                            && oldest_available_lsn
                                .map(|oldest| oldest > since_lsn.saturating_add(1))
                                .unwrap_or(false)
                        {
                            if has_pipelined_inflight {
                                if let Some(ref pipelined) = pipelined_applier {
                                    let _ = pipelined.drain().await;
                                }
                                has_pipelined_inflight = false;
                            }
                            active_stream = None;
                            prefetched = None;
                            self.inner.db.begin_rebootstrap();
                            let staged_lsn = if self.config_string("replication.state", "")
                                == "rebootstrap_ready"
                            {
                                Some(self.config_u64("replication.rebootstrap_checkpoint_lsn", 0))
                            } else if let Some(message) = &unusable_copies.needs_update {
                                persist_health(
                                    "update_required",
                                    message,
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    WAIT_FOR_AN_UPDATE,
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue;
                            } else {
                                persist_health(
                                    "rebootstrap_required",
                                    COPYING_AGAIN,
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                match self
                                    .stage_primary_replica_rebootstrap_from_snapshot(
                                        &mut client,
                                        4 * 1024 * 1024,
                                    )
                                    .await
                                {
                                    Ok(lsn) => lsn,
                                    Err(err) => {
                                        active_stream = None;
                                        prefetched = None;
                                        await_data = false;
                                        needs_reconnect = true;
                                        let (state, message, wait) =
                                            unusable_copies.note(&err, poll_ms);
                                        persist_health(
                                            state,
                                            &message,
                                            current_lsn,
                                            oldest_available_lsn,
                                        );
                                        if !cancellable_sleep(
                                            wait,
                                            &stopped,
                                            &shutdown_notify,
                                        )
                                        .await
                                        {
                                            break 'replay;
                                        }
                                        continue;
                                    }
                                }
                            };
                            if let Some(checkpoint_lsn) = staged_lsn {
                                health_writer.discard_pending();
                                let rt_swap = self.clone();
                                match tokio::task::spawn_blocking(move || {
                                    rt_swap.complete_online_rebootstrap(checkpoint_lsn)
                                })
                                .await
                                {
                                    Ok(Ok(outcome)) => {
                                        unusable_copies = UnusableCopies::default();
                                        if let Some(ref sw) = stage_wal_worker {
                                            let _ = sw.drain().await;
                                        }
                                        if let Some(old) = pipelined_applier.take() {
                                            old.shutdown().await;
                                        }
                                        if let Some(old_sw) = stage_wal_worker.take() {
                                            old_sw.shutdown(false).await;
                                        }
                                        since_lsn = outcome.checkpoint_lsn;
                                        installed_snapshot_token = outcome.snapshot_token;
                                        *shared_replayed_wal.lock() = None;
                                        pending_ack_lsn = (since_lsn > 0).then_some(since_lsn);
                                        *shared_applier.lock() =
                                            LogicalChangeApplier::with_watermark_and_term_store(
                                                since_lsn,
                                                self.current_replication_term(),
                                                self.shared_term_store(),
                                                self.inner.replica_apply_metrics.clone(),
                                            );
                                        if let Some(ref wal) = stage_wal {
                                            let _ = wal.lock().truncate_all();
                                            pipelined_applier = PipelinedReplicaApplier::start(
                                                self.clone(),
                                                replica_id.clone(),
                                                Arc::clone(&shared_applier),
                                                Arc::clone(&shared_replayed_wal),
                                                Arc::clone(&saves),
                                                since_lsn,
                                            );
                                            stage_wal_worker =
                                                pipelined_applier.as_ref().and_then(|pipelined| {
                                                    ReplicaStageWalWorker::start(
                                                        self.clone(),
                                                        Arc::clone(wal),
                                                        pipelined.tx.clone(),
                                                        Arc::clone(&pipelined.shared_applied_lsn),
                                                        Arc::clone(
                                                            &pipelined.shared_safe_reset_lsn,
                                                        ),
                                                        health_writer.publisher(),
                                                        since_lsn,
                                                    )
                                                });
                                        }
                                        has_pipelined_inflight = false;
                                        persist_health(
                                            "healthy",
                                            "",
                                            current_lsn,
                                            oldest_available_lsn,
                                        );
                                        continue;
                                    }
                                    Ok(Err(err)) => {
                                        tracing::warn!(
                                            target: "reddb::replication::rebootstrap",
                                            error = %err,
                                            checkpoint_lsn,
                                            "this replica cannot switch to its new copy yet and still shows old data"
                                        );
                                        let (state, wait) = self.state_after_failed_switch(&mut unusable_copies, poll_ms);
                                        persist_health(
                                            state,
                                            &format!(
                                                "basebackup staged at checkpoint_lsn={checkpoint_lsn}; online swap deferred: {err}"
                                            ),
                                            current_lsn,
                                            oldest_available_lsn,
                                        );
                                        if !cancellable_sleep(
                                            wait,
                                            &stopped,
                                            &shutdown_notify,
                                        )
                                        .await
                                        {
                                            break 'replay;
                                        }
                                        continue;
                                    }
                                    Err(err) => {
                                        let (state, wait) = self.state_after_failed_switch(&mut unusable_copies, poll_ms);
                                        persist_health(
                                            state,
                                            &format!("online swap task failed: {err}"),
                                            current_lsn,
                                            oldest_available_lsn,
                                        );
                                        if !cancellable_sleep(
                                            wait,
                                            &stopped,
                                            &shutdown_notify,
                                        )
                                        .await
                                        {
                                            break 'replay;
                                        }
                                        continue;
                                    }
                                }
                            }
                            persist_health(
                                "rebootstrap_required",
                                "replica is behind the oldest logical WAL available on primary; re-bootstrap required",
                                current_lsn,
                                oldest_available_lsn,
                            );
                            if !cancellable_sleep(
                                std::time::Duration::from_millis(poll_ms.max(250)),
                                &stopped,
                                &shutdown_notify,
                            )
                            .await
                            {
                                break 'replay;
                            }
                            continue;
                        }
                        if let Some(applied_lsn) = pending_ack_lsn {
                            if applied_lsn > primary_lsn {
                                active_stream = None;
                                persist_health(
                                    "rejoin_primary_behind",
                                    &format!(
                                        "local durable cursor {applied_lsn} is ahead of primary head {primary_lsn}"
                                    ),
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    std::time::Duration::from_millis(poll_ms.max(250)),
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue;
                            }
                            if acknowledge_replica_cursor(
                                &mut client,
                                &request_auth,
                                self,
                                &replica_id,
                                applied_lsn,
                                applied_lsn,
                                None,
                            )
                            .await
                            .is_err()
                            {
                                active_stream = None;
                                prefetched = None;
                                await_data = false;
                                needs_reconnect = true;
                                persist_health(
                                    "ack_error",
                                    "primary ack_replica_lsn request failed",
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    std::time::Duration::from_millis(poll_ms),
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue;
                            }
                            pending_ack_lsn = None;
                        }
                        // M-07 Part 5: PG-style WAL-First Binary ACK-Before-Apply fast path.
                        // When connected over persistent `StreamWalBidi` with a file-backed
                        // `ReplicaStageWal`, pre-validated contiguous plain DML chunks are
                        // sequentially appended + `fdatasync`'d into `wal_stage.bin` off the
                        // Tokio reactor, IMMEDIATELY ACKed via inline binary `WalStreamBidiAck`
                        // (`durable_lsn`), and handed over to the dedicated Stage-2 applier
                        // thread to coalesce & apply into `.rdb` + `LsnWaitRegistry` in parallel.
                        let wal_first_ack_tx = active_stream
                            .as_ref()
                            .and_then(|s| s.bidi_ack_tx.clone());
                        if !chunk.records.is_empty() {
                            if let (Some(sw), Some(pipelined), Some(ack_tx)) = (
                                stage_wal_worker.as_ref(),
                                pipelined_applier.as_ref(),
                                wal_first_ack_tx,
                            ) {
                                if sw.has_error() {
                                    let drain_res = sw.drain().await;
                                    let _ = pipelined.drain().await;
                                    since_lsn = sw
                                        .shared_staged_lsn
                                        .load(AtomicOrdering::Acquire)
                                        .max(self.config_u64("replication.last_applied_lsn", 0));
                                    has_pipelined_inflight = false;
                                    active_stream = None;
                                    prefetched = None;
                                    let err_msg = drain_res
                                        .err()
                                        .unwrap_or_else(|| "replica stage WAL error".to_string());
                                    persist_health(
                                        "relay_error",
                                        &err_msg,
                                        current_lsn,
                                        oldest_available_lsn,
                                    );
                                    if !cancellable_sleep(
                                        std::time::Duration::from_millis(poll_ms),
                                        &stopped,
                                        &shutdown_notify,
                                    )
                                    .await
                                    {
                                        break 'replay;
                                    }
                                    continue 'replay;
                                }
                                let validated_plain = if pipelined.last_error.lock().is_none() {
                                    let current_term = self.current_replication_term();
                                    let range_authority = self
                                        .inner
                                        .write_gate
                                        .primary_replica_range_authority();
                                    let mut expected_lsn = since_lsn;
                                    let mut terms = Vec::with_capacity(chunk.records.len());
                                    let mut decoded_legacy: Option<Vec<ChangeRecord>> = None;
                                    let mut eligible = true;
                                    for (idx, record) in chunk.records.iter().enumerate() {
                                        let (is_plain, term, lsn, ownership_epoch) =
                                            if let Some(hdr) =
                                                peek_compact_change_header(&record.data)
                                            {
                                                if let Some(ref mut prev_decoded) = decoded_legacy {
                                                    let Ok(change) =
                                                        ChangeRecord::decode(&record.data)
                                                    else {
                                                        eligible = false;
                                                        break;
                                                    };
                                                    prev_decoded.push(change);
                                                }
                                                let plain = matches!(
                                                    hdr.operation,
                                                    ChangeOperation::Insert
                                                        | ChangeOperation::Update
                                                        | ChangeOperation::Delete
                                                ) || (hdr.operation
                                                    == ChangeOperation::Transaction
                                                    && !hdr.has_metadata);
                                                (plain, hdr.term, hdr.lsn, hdr.ownership_epoch)
                                            } else {
                                                let Ok(change) = ChangeRecord::decode(&record.data)
                                                else {
                                                    eligible = false;
                                                    break;
                                                };
                                                if decoded_legacy.is_none() {
                                                    let mut prev =
                                                        Vec::with_capacity(chunk.records.len());
                                                    for prior in &chunk.records[..idx] {
                                                        let Ok(c) =
                                                            ChangeRecord::decode(&prior.data)
                                                        else {
                                                            eligible = false;
                                                            break;
                                                        };
                                                        prev.push(c);
                                                    }
                                                    if !eligible {
                                                        break;
                                                    }
                                                    decoded_legacy = Some(prev);
                                                }
                                                let plain = is_plain_dml_change(&change);
                                                let hdr = (
                                                    plain,
                                                    change.term,
                                                    change.lsn,
                                                    change.ownership_epoch,
                                                );
                                                if let Some(ref mut list) = decoded_legacy {
                                                    list.push(change);
                                                }
                                                hdr
                                            };
                                        let contiguous = lsn == expected_lsn.saturating_add(1);
                                        let term_ok = term >= current_term;
                                        let auth_ok = range_authority.as_ref().is_none_or(|auth| {
                                            term >= auth.min_term
                                                && ownership_epoch.unwrap_or(0)
                                                    >= auth.min_ownership_epoch
                                        });
                                        if !is_plain || !contiguous || !term_ok || !auth_ok {
                                            eligible = false;
                                            break;
                                        }
                                        expected_lsn = lsn;
                                        terms.push(term);
                                    }
                                    eligible.then_some((decoded_legacy, terms, expected_lsn))
                                } else {
                                    None
                                };
                                if let Some((decoded_changes, stage_terms, batch_max_lsn)) =
                                    validated_plain
                                {
                                    if let Some(result) = relay_files.join_next().await {
                                        result.expect("invariant: replica relay worker must complete");
                                    }
                                    let raw_records: Vec<(u64, Vec<u8>)> = chunk
                                        .records
                                        .into_iter()
                                        .map(|r| (r.lsn, r.data))
                                        .collect();
                                    // Hand off to dedicated `reddb-replica-stage-wal`
                                    // worker (`B-38`) so HTTP/2 chunk reads keep
                                    // pipelining without `block_in_place` stalls while
                                    // concurrent batches group-commit on `wal_stage.bin`.
                                    let msg = StageWalMsg::Append {
                                        decoded_changes,
                                        raw_records,
                                        stage_terms,
                                        batch_max_lsn,
                                        primary_lsn,
                                        oldest_available_lsn,
                                        ack_tx,
                                    };
                                    let enqueued = match sw.tx.try_send(msg) {
                                        Ok(()) => true,
                                        Err(std::sync::mpsc::TrySendError::Full(msg)) => {
                                            let tx_bg = sw.tx.clone();
                                            tokio::task::spawn_blocking(move || {
                                                tx_bg.send(msg).is_ok()
                                            })
                                            .await
                                            .unwrap_or(false)
                                        }
                                        Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                                            false
                                        }
                                    };
                                    if enqueued {
                                        since_lsn = batch_max_lsn;
                                        has_pipelined_inflight = true;
                                        continue 'replay;
                                    }
                                    active_stream = None;
                                    prefetched = None;
                                    if !cancellable_sleep(
                                        std::time::Duration::from_millis(poll_ms),
                                        &stopped,
                                        &shutdown_notify,
                                    )
                                    .await
                                    {
                                        break 'replay;
                                    }
                                    continue 'replay;
                                }
                            }
                        }
                        // Barrier: drain Stage-1 WAL worker FIRST, then Stage-2
                        // applier before executing a non-plain op (DDL /
                        // Transaction / Refresh / error / idle sync).
                        if has_pipelined_inflight {
                            let mut stage_err = None;
                            if let Some(ref sw) = stage_wal_worker {
                                match sw.drain().await {
                                    Ok(staged) => {
                                        since_lsn = staged;
                                    }
                                    Err(err) => {
                                        stage_err = Some(err);
                                        since_lsn =
                                            sw.shared_staged_lsn.load(AtomicOrdering::Acquire);
                                    }
                                }
                            }
                            if let Some(ref pipelined) = pipelined_applier {
                                match pipelined.drain().await {
                                    Ok(applied) => {
                                        since_lsn = since_lsn.max(applied);
                                    }
                                    Err(_) => {
                                        since_lsn =
                                            self.config_u64("replication.last_applied_lsn", 0);
                                        active_stream = None;
                                        prefetched = None;
                                        has_pipelined_inflight = false;
                                        continue 'replay;
                                    }
                                }
                            }
                            has_pipelined_inflight = false;
                            if let Some(err) = stage_err {
                                active_stream = None;
                                prefetched = None;
                                persist_health(
                                    "relay_error",
                                    &err,
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    std::time::Duration::from_millis(poll_ms),
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue 'replay;
                            }
                        }
                        if !chunk.records.is_empty() {
                            // One durable relay slot per replica. A later commit may
                            // reuse it only after the prior file has been verified.
                            if let Some(result) = relay_files.join_next().await {
                                result.expect("invariant: replica relay worker must complete");
                            }
                            let (runtime, saves) = (self.clone(), Arc::clone(&saves));
                            let _ = tokio::task::spawn_blocking(move || {
                                saves.before_changes(&runtime);
                            })
                            .await;
                        }
                        {
                            let mut replayed_wal = *shared_replayed_wal.lock();
                            let mut batch_applied_lsn = None;
                            let mut applied_relay_records: Vec<(u64, &[u8])> = Vec::new();
                            let mut progress_publication = None;
                            let mut relay_deferral =
                                super::impl_primary_replica_file::RelayDeferral::Synced;
                            let mut batch_fast_applied = false;
                            let mut sync_progress_error: Option<String> = None;
                            {
                                let applier = shared_applier.lock();
                            let mut replay_count = chunk.records.len();
                            if !chunk.records.is_empty() {
                                let changes: Vec<ChangeRecord> = chunk
                                    .records
                                    .iter()
                                    .map_while(|record| ChangeRecord::decode(&record.data).ok())
                                    .collect();
                                let all_plain = changes.len() == chunk.records.len()
                                    && changes.iter().all(is_plain_dml_change);
                                match all_plain {
                                    false => {
                                        replay_count = super::access_rules::metrics_replay_limit(&changes)
                                            .unwrap_or(chunk.records.len());
                                    }
                                    true => {
                                        let range_authority = self
                                            .inner
                                            .write_gate
                                            .primary_replica_range_authority();
                                        let mut final_watermark = replayed_wal;
                                        let mut last_change_lsn = since_lsn;
                                        let mut chunk_relay_records: Vec<(u64, &[u8])> =
                                            Vec::with_capacity(chunk.records.len());
                                        for (record, change) in
                                            chunk.records.iter().zip(changes.iter())
                                        {
                                            final_watermark = Some(
                                                ReplicaReplayWatermark::including(
                                                    final_watermark,
                                                    change,
                                                ),
                                            );
                                            last_change_lsn = last_change_lsn.max(change.lsn);
                                            chunk_relay_records
                                                .push((change.lsn, record.data.as_slice()));
                                        }
                                        let combine_publications = last_change_lsn > since_lsn
                                            && {
                                                let store = self.inner.db.snapshot().store();
                                                store.config().embedded_wal_path.is_some()
                                                    || store.wal_lane_count() > 0
                                            };
                                        let mut publish_progress =
                                            |actions: DeferredStoreWalActions| {
                                                let result = Self::replica_cursor_config(
                                                    last_change_lsn,
                                                    final_watermark,
                                                    primary_lsn,
                                                    oldest_available_lsn,
                                                )
                                                .and_then(|cursor| {
                                                    self.record_replica_relay_batch_with_cursor(
                                                        &replica_id,
                                                        &chunk_relay_records,
                                                        last_change_lsn,
                                                        Some(&cursor),
                                                        actions,
                                                        true,
                                                    )
                                                });
                                                progress_publication = Some(result.is_ok());
                                                result.map(|deferral| relay_deferral = deferral)
                                            };
                                        let publisher = combine_publications.then_some(
                                            &mut publish_progress
                                                as &mut ReplicaProgressPublisher<'_>,
                                        );
                                        if applier
                                            .apply_replica_batch_with_progress(
                                                self.inner.db.snapshot().as_ref(),
                                                &changes,
                                                range_authority.as_ref(),
                                                publisher,
                                            )
                                            .is_ok()
                                        {
                                            for (record, change) in
                                                chunk.records.iter().zip(changes.iter())
                                            {
                                                sync_replicated_change_aux_state(self, change);
                                                replayed_wal = Some(
                                                    ReplicaReplayWatermark::including(
                                                        replayed_wal,
                                                        change,
                                                    ),
                                                );
                                                batch_applied_lsn =
                                                    Some(since_lsn.max(change.lsn));
                                                applied_relay_records
                                                    .push((change.lsn, &record.data));
                                            }
                                            self.drop_own_sketch_rows(&changes);
                                            batch_fast_applied = true;
                                        } else {
                                            progress_publication = None;
                                            relay_deferral = super::impl_primary_replica_file::RelayDeferral::Synced;
                                        }
                                    }
                                }
                            }
                            if !batch_fast_applied {
                            for record in chunk.records.iter().take(replay_count) {
                                let Ok(change) = ChangeRecord::decode(&record.data) else {
                                    self.inner.replica_apply_metrics.record(
                                        crate::replication::logical::ApplyErrorKind::Decode,
                                    );
                                    refuse_record(
                                        "apply_error",
                                        &format!("failed to decode logical WAL record at LSN {}", record.lsn),
                                        current_lsn,
                                        oldest_available_lsn,
                                    );
                                    break;
                                };
                                let range_authority =
                                    self.inner.write_gate.primary_replica_range_authority();
                                let next_watermark = ReplicaReplayWatermark::including(replayed_wal, &change);
                                let combine_publications = chunk.records.len() == 1
                                    && change.operation == ChangeOperation::Insert
                                    && change.lsn > since_lsn
                                    && {
                                        let store = self.inner.db.snapshot().store();
                                        store.config().embedded_wal_path.is_some()
                                            || store.wal_lane_count() > 0
                                    };
                                let mut publish_progress = |actions: DeferredStoreWalActions| {
                                    let result = Self::replica_cursor_config(
                                        change.lsn,
                                        Some(next_watermark),
                                        primary_lsn,
                                        oldest_available_lsn,
                                    ).and_then(|cursor| {
                                        self.record_replica_relay_batch_with_cursor(
                                            &replica_id,
                                            &[(change.lsn, record.data.as_slice())],
                                            change.lsn,
                                            Some(&cursor),
                                            actions,
                                            true,
                                        )
                                    });
                                    progress_publication = Some(result.is_ok());
                                    result.map(|deferral| relay_deferral = deferral)
                                };
                                let publisher = combine_publications.then_some(
                                    &mut publish_progress as &mut ReplicaProgressPublisher<'_>,
                                );
                                match applier.apply_fenced_with_progress(
                                    self.inner.db.snapshot().as_ref(),
                                    &change,
                                    ApplyMode::Replica,
                                    range_authority.as_ref(),
                                    publisher,
                                ) {
                                    Ok(crate::replication::logical::ApplyOutcome::Applied) => {
                                        self.sync_replicated_aux_state(
                                            &change.collection,
                                            change.entity_id,
                                            &change.entity_kind,
                                            change.operation,
                                        );
                                        finalize_replicated_queue_meta_delete(
                                            self,
                                            &change.collection,
                                            change.entity_id,
                                            &change.entity_kind,
                                            change.operation,
                                        );
                                        self.drop_own_sketch_rows(std::slice::from_ref(&change));
                                        self.invalidate_result_cache_for_table(&change.collection);
                                        replayed_wal = Some(next_watermark);
                                    }
                                    Ok(
                                        crate::replication::logical::ApplyOutcome::Idempotent
                                        | crate::replication::logical::ApplyOutcome::Skipped,
                                    ) => {}
                                    Err(err) if progress_publication == Some(false) => {
                                        sync_progress_error = Some(err.to_string());
                                        break;
                                    }
                                    Err(err) => {
                                        self.inner.replica_apply_metrics.record(err.kind());
                                        // Issue #205 — emit operator-grade event
                                        // for the two replication-fatal kinds. `Gap`
                                        // / `Apply` / `Decode` already persist via
                                        // `persist_replication_health`; the
                                        // OperatorEvent variants only cover the
                                        // two "stream is broken" / "follower
                                        // diverged" conditions an operator must act
                                        // on out-of-band.
                                        match &err {
                                            crate::replication::logical::LogicalApplyError::Divergence { lsn, expected: _, got: _, .. } => {
                                                crate::telemetry::operator_event::OperatorEvent::Divergence {
                                                    peer: "primary".to_string(),
                                                    leader_lsn: *lsn,
                                                    follower_lsn: since_lsn,
                                                }
                                                .emit_global();
                                            }
                                            crate::replication::logical::LogicalApplyError::Gap { last, next } => {
                                                crate::telemetry::operator_event::OperatorEvent::ReplicationBroken {
                                                    peer: "primary".to_string(),
                                                    reason: format!("stalled gap last={last} next={next}"),
                                                }
                                                .emit_global();
                                            }
                                            crate::replication::logical::LogicalApplyError::RangeFenced { range_id, lsn, .. } => {
                                                if let Some(authority) = range_authority {
                                                    crate::telemetry::operator_event::OperatorEvent::ReplicaAuthorityDivergence {
                                                        range_identity: format!("system.global/{range_id}"),
                                                        expected_term: authority.min_term,
                                                        expected_ownership_epoch: authority.min_ownership_epoch,
                                                        observed_term: change.term,
                                                        observed_ownership_epoch: change.ownership_epoch.unwrap_or(0),
                                                        lsn: *lsn,
                                                    }
                                                    .emit_global();
                                                }
                                            }
                                            _ => {}
                                        }
                                        let kind = match &err {
                                            crate::replication::logical::LogicalApplyError::Gap { .. } => "stalled_gap",
                                            crate::replication::logical::LogicalApplyError::Divergence { .. } => "divergence",
                                            // Issue #835 — a stale-term record from a
                                            // returning ex-primary was fenced. The
                                            // replica stays put (no apply, no watermark
                                            // advance) until the legitimate primary's
                                            // current-term stream resumes.
                                            crate::replication::logical::LogicalApplyError::StaleTermFenced { .. } => "stale_term_fenced",
                                            crate::replication::logical::LogicalApplyError::RangeFenced { .. } => "authority_divergence",
                                            _ => "apply_error",
                                        };
                                        refuse_record(
                                            kind,
                                            &format!("replica apply rejected: {err}"),
                                            current_lsn,
                                            oldest_available_lsn,
                                        );
                                        // Stop applying this batch. The
                                        // outer loop will retry on next
                                        // pull, which on a real Gap will
                                        // not magically heal — operator
                                        // must rebootstrap. For
                                        // Divergence, we explicitly do
                                        // not advance; this keeps the
                                        // replica visibly unhealthy
                                        // instead of silently swallowing
                                        // corruption.
                                        break;
                                    }
                                }
                                batch_applied_lsn = Some(since_lsn.max(change.lsn));
                                applied_relay_records.push((change.lsn, &record.data));
                            }
                            }
                            }
                            *shared_replayed_wal.lock() = replayed_wal;
                            if let Some(err) = sync_progress_error {
                                active_stream = None;
                                prefetched = None;
                                persist_health(
                                    "relay_error",
                                    &format!("failed to persist replica replay progress: {err}"),
                                    current_lsn,
                                    oldest_available_lsn,
                                );
                                if !cancellable_sleep(
                                    std::time::Duration::from_millis(poll_ms),
                                    &stopped,
                                    &shutdown_notify,
                                )
                                .await
                                {
                                    break 'replay;
                                }
                                continue 'replay;
                            }
                            let rejected = applied_relay_records.len() != chunk.records.len();
                            if rejected {
                                // Both receive slots are past the rejected record. Retry from
                                // the durable cursor, never treating a rejection as an idle pull.
                                active_stream = None;
                                prefetched = None;
                                if batch_applied_lsn.is_none() {
                                    if !cancellable_sleep(
                                        std::time::Duration::from_millis(poll_ms.max(250)),
                                        &stopped,
                                        &shutdown_notify,
                                    )
                                    .await
                                    {
                                        break 'replay;
                                    }
                                    continue 'replay;
                                }
                            }
                            if let Some(applied_lsn) = batch_applied_lsn {
                                let advanced = applied_lsn > since_lsn;
                                let persisted = if progress_publication == Some(true) {
                                    Ok(())
                                } else {
                                    let cursor = advanced
                                        .then(|| {
                                            let replayed = replayed_wal
                                                .filter(|applied| applied.last_lsn == applied_lsn);
                                            Self::replica_cursor_config(
                                                applied_lsn,
                                                replayed,
                                                primary_lsn,
                                                oldest_available_lsn,
                                            )
                                        })
                                        .transpose();
                                    cursor.and_then(|cursor| {
                                        self.record_replica_relay_batch_with_cursor(
                                            &replica_id,
                                            &applied_relay_records,
                                            applied_lsn,
                                            cursor.as_ref(),
                                            DeferredStoreWalActions::default(),
                                            false,
                                        )
                                    }).map(|_| ())
                                };
                                if let Err(err) = persisted {
                                    active_stream = None;
                                    prefetched = None;
                                    persist_health(
                                        "relay_error",
                                        &format!("failed to persist replica replay progress: {err}"),
                                        current_lsn,
                                        oldest_available_lsn,
                                    );
                                    if !cancellable_sleep(
                                        std::time::Duration::from_millis(poll_ms),
                                        &stopped,
                                        &shutdown_notify,
                                    )
                                    .await
                                    {
                                        break 'replay;
                                    }
                                } else {
                                    // On storage failure pull the same records again, even if the
                                    // in-memory applier already accepted them.
                                    since_lsn = applied_lsn;
                                    if let Some(ref pipelined) = pipelined_applier {
                                        pipelined
                                            .shared_applied_lsn
                                            .fetch_max(applied_lsn, AtomicOrdering::AcqRel);
                                    }
                                    if advanced {
                                        self.publish_replica_watermark(
                                            replayed_wal
                                                .filter(|applied| applied.last_lsn == applied_lsn),
                                        );
                                    }
                                    pending_ack_lsn = Some(applied_lsn);
                                    maybe_crash_replica_loop(
                                        REPLICA_LOOP_AFTER_CURSOR_BEFORE_ACK,
                                        applied_lsn,
                                    );
                                    if rejected {
                                        // Reconcile the prefix ACK on the next pull. Publishing
                                        // healthy on this ACK would erase the apply error.
                                        continue 'replay;
                                    }
                                    let deferred_relay = matches!(
                                        relay_deferral,
                                        super::impl_primary_replica_file::RelayDeferral::SealReady
                                    );
                                    has_buffered_relay = matches!(
                                        relay_deferral,
                                        super::impl_primary_replica_file::RelayDeferral::Buffered
                                    );
                                    let hold_relay_for_crash = deferred_relay
                                        && replica_loop_crash_matches(
                                            REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY,
                                            applied_lsn,
                                        );
                                    if deferred_relay && !hold_relay_for_crash {
                                        assert!(relay_files.is_empty());
                                        let runtime = self.clone();
                                        let id = replica_id.clone();
                                        relay_files.spawn(async move {
                                            loop {
                                                let runtime = runtime.clone();
                                                let id = id.clone();
                                                let result = tokio::task::spawn_blocking(move || {
                                                    runtime.materialize_pending_replica_relay(&id)
                                                }).await.expect("invariant: replica relay file write must complete");
                                                match result {
                                                    Ok(()) => break,
                                                    Err(error) => tracing::warn!(%error, applied_lsn, "retrying replica relay file"),
                                                }
                                                tokio::time::sleep(std::time::Duration::from_millis(poll_ms.max(250))).await;
                                            }
                                        });
                                    }
                                    let next_open = reddb_wire::replication::WalStreamOpen {
                                        since_lsn,
                                        installed_snapshot_token: installed_snapshot_token.clone(),
                                        term: self.current_replication_term(),
                                        await_data: true,
                                        ..open
                                    };
                                    let bidi_ack_tx = (!hold_relay_for_crash).then(|| {
                                        active_stream
                                            .as_ref()
                                            .and_then(|s| s.bidi_ack_tx.clone())
                                    }).flatten();
                                    let mut receive_client = client.clone();
                                    let buffered = prefetched.take();
                                    let receive = async {
                                        // The stream is already past a chunk that didn't fit into
                                        // this batch, so that chunk comes next.
                                        if let Some(next) = buffered {
                                            return Ok(next);
                                        }
                                        // Hand a pull error back to the outer loop after publishing
                                        // the ACK of the previous, durable batch.
                                        Ok(pull_wal_chunk(
                                            &mut receive_client,
                                            &request_auth,
                                            &next_open,
                                            &routing_endpoints,
                                            &mut binary_stream_supported,
                                            &mut bidi_stream_supported,
                                            &mut active_stream,
                                        )
                                        .await)
                                    };
                                    let acknowledge = async {
                                        acknowledge_replica_cursor(
                                            &mut client,
                                            &request_auth,
                                            self,
                                            &replica_id,
                                            applied_lsn,
                                            applied_lsn,
                                            bidi_ack_tx.as_ref(),
                                        )
                                        .await?;
                                        if hold_relay_for_crash {
                                            maybe_crash_replica_loop(
                                                REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY,
                                                applied_lsn,
                                            );
                                        }
                                        if advanced {
                                            health_writer.publish();
                                        } else {
                                            persist_health("healthy", "", current_lsn, oldest_available_lsn);
                                        }
                                        Ok::<(), tonic::Status>(())
                                    };
                                    // One receive slot, whether the response is still in flight
                                    // or already buffered. An ACK error drops that slot; the next
                                    // iteration reconciles from the durable cursor before apply.
                                    let notified = shutdown_notify.notified();
                                    if stopped.load(AtomicOrdering::Acquire) {
                                        break 'replay;
                                    }
                                    let joined = tokio::select! {
                                        _ = notified => break 'replay,
                                        res = async { tokio::try_join!(biased; receive, acknowledge) } => res,
                                    };
                                    match joined {
                                        Ok((next, ())) => {
                                            pending_ack_lsn = None;
                                            prefetched = Some(next);
                                        }
                                        Err(_) => {
                                            active_stream = None;
                                            prefetched = None;
                                            await_data = false;
                                            needs_reconnect = true;
                                            pending_ack_lsn = (since_lsn > 0).then_some(since_lsn);
                                            persist_health(
                                                "ack_error",
                                                "primary ack_replica_lsn request failed",
                                                current_lsn,
                                                oldest_available_lsn,
                                            );
                                            if !cancellable_sleep(
                                                std::time::Duration::from_millis(poll_ms),
                                                &stopped,
                                                &shutdown_notify,
                                            )
                                            .await
                                            {
                                                break 'replay;
                                            }
                                        }
                                    }
                                }
                                continue;
                            }
                        }
                        if has_buffered_relay && relay_files.is_empty() {
                            has_buffered_relay = false;
                            let runtime = self.clone();
                            let id = replica_id.clone();
                            relay_files.spawn(async move {
                                let _ = tokio::task::spawn_blocking(move || {
                                    runtime.materialize_pending_replica_relay(&id)
                                })
                                .await;
                            });
                        }
                        persist_health("healthy", "", current_lsn, oldest_available_lsn);
                    }
                    Err(_) => {
                        if !cancellable_sleep(
                            std::time::Duration::from_millis(poll_ms.max(250)),
                            &stopped,
                            &shutdown_notify,
                        )
                        .await
                        {
                            break 'replay;
                        }
                    }
                }
            }
            if let Some(ref sw) = stage_wal_worker {
                let _ = sw.drain().await;
            }
            if let Some(pipelined) = pipelined_applier.take() {
                pipelined.shutdown().await;
            }
            if let Some(sw) = stage_wal_worker.take() {
                sw.shutdown(true).await;
            }
            while let Some(result) = relay_files.join_next().await {
                let _ = result;
            }
            if has_buffered_relay {
                let runtime = self.clone();
                let id = replica_id.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    runtime.materialize_pending_replica_relay(&id)
                })
                .await;
            }
            health_writer.shutdown().await;
        });
    }
}
