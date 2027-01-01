#[cfg(all(feature = "server", not(target_family = "wasm")))]
use super::impl_primary_replica_file::{NewCopyError, RelayDeferral, ReplicaStageWal};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use super::replica_saves::{waves, SavesOfReplica};
use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord, RangeAuthority};
use crate::replication::logical::{
    ApplyErrorKind, ApplyMode, ApplyOutcome, LogicalApplyError, LogicalChangeApplier,
    ReplicaProgressPublisher,
};
use crate::replication::lsn_wait::LsnWatermark;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::replication::request_auth::ReplicaRequestAuth;
use crate::storage::unified::DeferredStoreWalActions;
use crate::telemetry::operator_event::OperatorEvent;
use reddb_wire::replication::{
    CatchupMode, CatchupModeReply, WalStreamChunk, WalStreamOpen, WalStreamRecord,
};
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, TrySendError};
use std::time::{Duration, Instant};

#[cfg(all(feature = "server", not(target_family = "wasm")))]
type GrpcClient = crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
type BidiAckTx = tokio::sync::mpsc::Sender<crate::grpc::proto::WalStreamBidiRequest>;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
type DecodedChunk = (
    WalStreamChunk,
    Option<reddb_wire::routing::RoutingEndpoints>,
);

#[cfg(test)]
thread_local! {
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
    published_healthy: Arc<AtomicBool>,
}

impl ReplicaHealthPublisher {
    fn publish(&self) {
        if !self.published_healthy.swap(true, AtomicOrdering::AcqRel) {
            let _ = self.pending.send(true);
        }
    }
}

struct ReplicaHealthWriter {
    pending: tokio::sync::watch::Sender<bool>,
    published_healthy: Arc<AtomicBool>,
    write_lock: Arc<parking_lot::Mutex<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl ReplicaHealthWriter {
    fn start(runtime: RedDBRuntime) -> Self {
        let (pending, mut receiver) = tokio::sync::watch::channel(false);
        let write_lock = Arc::new(parking_lot::Mutex::new(()));
        let worker_lock = Arc::clone(&write_lock);
        let task = tokio::spawn(async move {
            while receiver.changed().await.is_ok() {
                let (runtime, write_lock) = (runtime.clone(), Arc::clone(&worker_lock));
                receiver = tokio::task::spawn_blocking(move || {
                    let _write = write_lock.lock();
                    if *receiver.borrow_and_update() {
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
            published_healthy: Arc::new(AtomicBool::new(false)),
            write_lock,
            task,
        }
    }
    fn publisher(&self) -> ReplicaHealthPublisher {
        ReplicaHealthPublisher {
            pending: self.pending.clone(),
            published_healthy: Arc::clone(&self.published_healthy),
        }
    }
    fn publish(&self) {
        if !self.published_healthy.swap(true, AtomicOrdering::AcqRel) {
            assert!(
                self.pending.send(true).is_ok(),
                "invariant: replica health worker must accept updates"
            );
        }
    }
    fn discard_pending(&self) {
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
const COPYING_AGAIN: &str = concat!(
    "the primary no longer has all changes that this replica needs, ",
    "so it copies everything again and shows old data until then"
);
#[cfg(all(feature = "server", not(target_family = "wasm")))]
const WAIT_AFTER_A_BAD_COPY: Duration = Duration::from_secs(30);
#[cfg(all(feature = "server", not(target_family = "wasm")))]
const WAIT_FOR_AN_UPDATE: Duration = Duration::from_secs(30);

#[cfg(all(feature = "server", not(target_family = "wasm")))]
#[derive(Default)]
struct UnusableCopies {
    failures: u32,
    needs_update: Option<String>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl UnusableCopies {
    fn next_wait(&mut self, first: Duration, longest: Duration) -> Duration {
        let wait = first.saturating_mul(1 << self.failures.min(16));
        self.failures = self.failures.saturating_add(1);
        wait.min(longest)
    }
    fn note(&mut self, error: &NewCopyError, poll_ms: u64) -> (&'static str, String, Duration) {
        let first = Duration::from_millis(poll_ms.max(250));
        let longest = match error {
            NewCopyError::NeedsUpdate(_) => {
                let message = error.to_string();
                tracing::error!(target: "reddb::replication::rebootstrap", "{message}");
                self.needs_update = Some(message.clone());
                return ("update_required", message, WAIT_FOR_AN_UPDATE);
            }
            NewCopyError::Interrupted(_) => Duration::from_secs(60),
            NewCopyError::Failed(_) => Duration::from_secs(60 * 15),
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
        .and_then(|v| v.parse::<u64>().ok())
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
const REPLICA_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(all(feature = "server", not(target_family = "wasm")))]
const REPLICA_HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
#[cfg(all(feature = "server", not(target_family = "wasm")))]
const REPLICA_HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(all(feature = "server", not(target_family = "wasm")))]
const REPLICA_TCP_KEEPALIVE: Duration = Duration::from_secs(5);
#[cfg(all(feature = "server", not(target_family = "wasm")))]
const REPLICA_UNARY_RPC_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
static TEST_REPLICA_DNS_OVERRIDES: std::sync::OnceLock<
    parking_lot::RwLock<HashMap<String, String>>,
> = std::sync::OnceLock::new();

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn resolve_replica_endpoint(endpoint: &str) -> String {
    #[cfg(test)]
    if let Some(mapped) = TEST_REPLICA_DNS_OVERRIDES
        .get_or_init(|| parking_lot::RwLock::new(HashMap::new()))
        .read()
        .get(endpoint)
        .cloned()
    {
        return mapped;
    }
    endpoint.to_string()
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(super) async fn connect_replica_client(endpoint: &str) -> Result<GrpcClient, String> {
    let ep = tonic::transport::Endpoint::from_shared(resolve_replica_endpoint(endpoint))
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
    let max_bytes = crate::transport::grpc_max_message_bytes();
    Ok(crate::grpc::proto::red_db_client::RedDbClient::new(channel)
        .max_decoding_message_size(max_bytes)
        .max_encoding_message_size(max_bytes))
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct ActiveBinaryWalStream {
    inbound: tonic::Streaming<crate::grpc::proto::WalStreamChunk>,
    bidi_ack_tx: Option<BidiAckTx>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn replica_ack_error_counts(runtime: &RedDBRuntime) -> (u64, u64) {
    let counts = runtime.replica_apply_error_counts();
    let total = counts.iter().map(|(_, c)| *c).sum();
    let divergence = counts
        .iter()
        .find(|(kind, _)| matches!(kind, ApplyErrorKind::Divergence))
        .map_or(0, |(_, c)| *c);
    (total, divergence)
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn bidi_ack_frame(
    applied_lsn: u64,
    durable_lsn: u64,
    apply_errors_total: u64,
    divergence_total: u64,
) -> crate::grpc::proto::WalStreamBidiRequest {
    crate::grpc::proto::WalStreamBidiRequest {
        open: None,
        ack: Some(crate::grpc::proto::WalStreamBidiAck {
            applied_lsn,
            durable_lsn,
            apply_errors_total,
            divergence_total,
        }),
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
#[allow(clippy::too_many_arguments)]
async fn acknowledge_replica_cursor(
    client: &mut GrpcClient,
    request_auth: &ReplicaRequestAuth,
    runtime: &RedDBRuntime,
    replica_id: &str,
    applied_lsn: u64,
    durable_lsn: u64,
    bidi_ack_tx: Option<&BidiAckTx>,
) -> Result<(), tonic::Status> {
    let (apply_errors_total, divergence_total) = replica_ack_error_counts(runtime);
    if let Some(ack_tx) = bidi_ack_tx {
        let frame = bidi_ack_frame(
            applied_lsn,
            durable_lsn,
            apply_errors_total,
            divergence_total,
        );
        match ack_tx.try_send(frame) {
            Ok(()) => return Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(frame)) => {
                if ack_tx.send(frame).await.is_ok() {
                    return Ok(());
                }
            }
            Err(_) => {}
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactChangeHeader {
    operation: ChangeOperation,
    term: u64,
    lsn: u64,
    range_id: Option<u64>,
    ownership_epoch: Option<u64>,
    has_metadata: bool,
    is_op_dedup: bool,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn peek_compact_change_header(bytes: &[u8]) -> Option<CompactChangeHeader> {
    const BIN_FLAG_ENTITY_BYTES: u16 = 1 << 0;
    const BIN_FLAG_METADATA: u16 = 1 << 1;
    const BIN_FLAG_RANGE_ID: u16 = 1 << 5;
    const BIN_FLAG_OWNERSHIP_EPOCH: u16 = 1 << 6;
    const BIN_FLAG_CUSTOM_KIND: u16 = 1 << 7;
    const BIN_FLAG_KNOWN_MASK: u16 = 0x00ff;
    let rest =
        bytes.strip_prefix(&reddb_wire::replication::change_record::CHANGE_RECORD_BINARY_MAGIC)?;
    if rest.len() < 39 {
        return None;
    }
    let flags = u16::from_le_bytes([rest[0], rest[1]]);
    if (flags & !BIN_FLAG_KNOWN_MASK) != 0 {
        return None;
    }
    let read_u32 =
        |at: usize| Some(u32::from_le_bytes(rest.get(at..at + 4)?.try_into().ok()?) as usize);
    let read_u64 = |at: usize| Some(u64::from_le_bytes(rest.get(at..at + 8)?.try_into().ok()?));
    let operation = ChangeOperation::from_wire_byte(rest[2])?;
    let (term, lsn, coll_len) = (read_u64(3)?, read_u64(11)?, read_u32(35)?);
    let mut cursor = 39usize.checked_add(coll_len)?;
    if cursor > rest.len() {
        return None;
    }
    let is_op_dedup = &rest[39..cursor]
        == reddb_wire::replication::change_record::OP_DEDUP_SYSTEM_COLLECTION.as_bytes();
    if (flags & BIN_FLAG_CUSTOM_KIND) != 0 {
        let kind_len = read_u32(cursor)?;
        cursor = cursor.checked_add(4)?.checked_add(kind_len)?;
        if cursor > rest.len() {
            return None;
        }
    }
    let range_id = if (flags & BIN_FLAG_RANGE_ID) != 0 {
        if cursor + 8 > rest.len() {
            return None;
        }
        let id = u64::from_le_bytes(rest[cursor..cursor + 8].try_into().ok()?);
        cursor += 8;
        Some(id)
    } else {
        None
    };
    let ownership_epoch = if (flags & BIN_FLAG_OWNERSHIP_EPOCH) != 0 {
        let epoch = read_u64(cursor)?;
        cursor += 8;
        Some(epoch)
    } else {
        None
    };
    if (flags & BIN_FLAG_ENTITY_BYTES) != 0 {
        let entity_len = read_u32(cursor)?;
        if cursor.checked_add(4)?.checked_add(entity_len)? > rest.len() {
            return None;
        }
    }
    Some(CompactChangeHeader {
        operation,
        term,
        lsn,
        range_id,
        ownership_epoch,
        has_metadata: (flags & BIN_FLAG_METADATA) != 0,
        is_op_dedup,
    })
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn finalize_replicated_queue_meta_delete(
    runtime: &RedDBRuntime,
    collection: &str,
    entity_id: u64,
    entity_kind: &str,
    operation: ChangeOperation,
) {
    if operation != ChangeOperation::Delete {
        return;
    }
    if collection == "red.queue.meta" || entity_kind == "queue_meta" {
        let _ = runtime
            .inner
            .db
            .snapshot()
            .store()
            .delete("red.queue.meta", EntityId::new(entity_id));
        runtime.queue_hot_index().invalidate_all();
    } else if collection == "red.stream.meta" {
        let _ = runtime
            .inner
            .db
            .snapshot()
            .store()
            .delete("red.stream.meta", EntityId::new(entity_id));
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn sync_single_change_aux_state(runtime: &RedDBRuntime, c: &ChangeRecord) {
    runtime.sync_replicated_aux_state(&c.collection, c.entity_id, &c.entity_kind, c.operation);
    finalize_replicated_queue_meta_delete(
        runtime,
        &c.collection,
        c.entity_id,
        &c.entity_kind,
        c.operation,
    );
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
pub(super) fn sync_replicated_change_aux_state(runtime: &RedDBRuntime, change: &ChangeRecord) {
    if change.operation == ChangeOperation::Transaction {
        if let Some(encoded) = change.refresh_records.as_ref() {
            for raw in encoded {
                if let Ok(member) = ChangeRecord::decode(raw) {
                    sync_single_change_aux_state(runtime, &member);
                }
            }
        }
        return;
    }
    sync_single_change_aux_state(runtime, change);
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn drain_channel_worker<M: Send + 'static>(
    tx: SyncSender<M>,
    make: impl FnOnce(SyncSender<Result<u64, String>>) -> M + Send + 'static,
    label: &'static str,
) -> Result<u64, String> {
    tokio::task::spawn_blocking(move || {
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        if tx.send(make(reply_tx)).is_err() {
            return Err(format!("{label} stopped"));
        }
        reply_rx
            .recv()
            .unwrap_or_else(|_| Err(format!("{label} dropped")))
    })
    .await
    .unwrap_or_else(|err| Err(err.to_string()))
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn join_worker_thread(join: Option<std::thread::JoinHandle<()>>) {
    if let Some(join) = join {
        let _ = tokio::task::spawn_blocking(move || {
            let _ = join.join();
        })
        .await;
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct StageWalBatch {
    decoded_changes: Option<Vec<ChangeRecord>>,
    raw_records: Vec<(u64, Vec<u8>)>,
    stage_terms: Vec<u64>,
    batch_max_lsn: u64,
    primary_lsn: u64,
    oldest_available_lsn: Option<u64>,
    ack_tx: BidiAckTx,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
enum StageWalMsg {
    Append(StageWalBatch),
    Drain(SyncSender<Result<u64, String>>),
    Shutdown { truncate_if_clean: bool },
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct StageWalWorkerLoop {
    runtime: RedDBRuntime,
    wal: Arc<parking_lot::Mutex<ReplicaStageWal>>,
    pipelined_tx: SyncSender<StageApplyMsg>,
    applied_lsn: Arc<AtomicU64>,
    safe_reset_lsn: Arc<AtomicU64>,
    staged_lsn: Arc<AtomicU64>,
    has_error: Arc<AtomicBool>,
    health_publisher: ReplicaHealthPublisher,
    failed: bool,
    worker_error: Option<String>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl StageWalWorkerLoop {
    fn finish_drain(&mut self, reply: SyncSender<Result<u64, String>>) {
        let err = self.worker_error.take();
        self.has_error.store(false, AtomicOrdering::Release);
        self.failed = false;
        let res = err.map_or_else(|| Ok(self.staged_lsn.load(AtomicOrdering::Acquire)), Err);
        let _ = reply.send(res);
    }
    fn mark_fail(&mut self, msg: String) {
        self.failed = true;
        self.worker_error = Some(msg);
        self.has_error.store(true, AtomicOrdering::Release);
    }
    fn persist_batch(&mut self, batch: StageWalBatch) {
        let safe_reset = self.safe_reset_lsn.load(AtomicOrdering::Acquire);
        let stage_res = {
            let mut guard = self.wal.lock();
            guard.rewind_before_write_if_caught_up(safe_reset);
            let refs: Vec<(u64, u64, &[u8])> = batch
                .raw_records
                .iter()
                .zip(batch.stage_terms.iter())
                .map(|((lsn, data), &term)| (*lsn, term, data.as_slice()))
                .collect();
            guard.append_batch_and_sync(&refs)
        };
        let (staged_lsn, stage_start_offset, stage_end_offset) = match stage_res {
            Ok(v) => v,
            Err(err) => {
                return self.mark_fail(format!("failed to persist replica stage WAL: {err}"))
            }
        };
        let durable_lsn = staged_lsn.max(batch.batch_max_lsn);
        self.staged_lsn.store(durable_lsn, AtomicOrdering::Release);
        let applied_so_far = self.applied_lsn.load(AtomicOrdering::Acquire);
        let (errors, div) = replica_ack_error_counts(&self.runtime);
        let frame = bidi_ack_frame(applied_so_far, durable_lsn, errors, div);
        let ack_ok = match batch.ack_tx.try_send(frame) {
            Ok(()) => true,
            Err(tokio::sync::mpsc::error::TrySendError::Full(f)) => {
                batch.ack_tx.blocking_send(f).is_ok()
            }
            Err(_) => false,
        };
        let apply_msg = StageApplyMsg::Batch(StageApplyBatch {
            decoded_changes: batch.decoded_changes,
            raw_records: batch.raw_records,
            stage_start_offset,
            stage_end_offset,
            primary_lsn: batch.primary_lsn,
            oldest_available_lsn: batch.oldest_available_lsn,
            bidi_ack_tx: Some(batch.ack_tx),
        });
        if self.pipelined_tx.send(apply_msg).is_err() {
            self.mark_fail("replica Stage-2 applier disconnected".into());
        } else if !ack_ok {
            self.mark_fail("primary bidi ACK stream closed".into());
        } else {
            self.health_publisher.publish();
        }
    }
    fn run(mut self, rx: Receiver<StageWalMsg>) {
        const MAX_STAGE_COALESCE_RECORDS: usize = 1_024;
        let (mut deferred_msg, mut truncate_on_exit) = (None, false);
        while let Some(msg) = deferred_msg.take().or_else(|| rx.recv().ok()) {
            match msg {
                StageWalMsg::Append(mut batch) => {
                    let (mut pending_drain, mut saw_shutdown) = (None, false);
                    while !self.failed && batch.raw_records.len() < MAX_STAGE_COALESCE_RECORDS {
                        match rx.try_recv() {
                            Ok(StageWalMsg::Append(more)) => {
                                if batch.decoded_changes.is_some() != more.decoded_changes.is_some()
                                    || batch
                                        .raw_records
                                        .len()
                                        .saturating_add(more.raw_records.len())
                                        > MAX_STAGE_COALESCE_RECORDS
                                {
                                    deferred_msg = Some(StageWalMsg::Append(more));
                                    break;
                                }
                                if let (Some(dst), Some(src)) =
                                    (batch.decoded_changes.as_mut(), more.decoded_changes)
                                {
                                    dst.extend(src);
                                }
                                batch.raw_records.extend(more.raw_records);
                                batch.stage_terms.extend(more.stage_terms);
                                batch.batch_max_lsn = batch.batch_max_lsn.max(more.batch_max_lsn);
                                batch.primary_lsn = batch.primary_lsn.max(more.primary_lsn);
                                batch.oldest_available_lsn =
                                    more.oldest_available_lsn.or(batch.oldest_available_lsn);
                                batch.ack_tx = more.ack_tx;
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
                    if !self.failed {
                        self.persist_batch(batch);
                    }
                    if let Some(reply) = pending_drain {
                        self.finish_drain(reply);
                    }
                    if saw_shutdown {
                        break;
                    }
                }
                StageWalMsg::Drain(reply) => self.finish_drain(reply),
                StageWalMsg::Shutdown { truncate_if_clean } => {
                    truncate_on_exit = truncate_if_clean;
                    break;
                }
            }
        }
        if truncate_on_exit && !self.failed {
            let safe_reset = self.safe_reset_lsn.load(AtomicOrdering::Acquire);
            let mut guard = self.wal.lock();
            if safe_reset >= self.staged_lsn.load(AtomicOrdering::Acquire) {
                let _ = guard.truncate_all();
            }
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct ReplicaStageWalWorker {
    tx: SyncSender<StageWalMsg>,
    shared_staged_lsn: Arc<AtomicU64>,
    has_error: Arc<AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl ReplicaStageWalWorker {
    #[allow(clippy::too_many_arguments)]
    fn start(
        runtime: RedDBRuntime,
        wal: Arc<parking_lot::Mutex<ReplicaStageWal>>,
        pipelined_tx: SyncSender<StageApplyMsg>,
        applied_lsn: Arc<AtomicU64>,
        safe_reset_lsn: Arc<AtomicU64>,
        health_publisher: ReplicaHealthPublisher,
        initial_staged_lsn: u64,
    ) -> Option<Self> {
        let (tx, rx) = std::sync::mpsc::sync_channel::<StageWalMsg>(64);
        let shared_staged_lsn = Arc::new(AtomicU64::new(initial_staged_lsn));
        let has_error = Arc::new(AtomicBool::new(false));
        let worker = StageWalWorkerLoop {
            runtime,
            wal,
            pipelined_tx,
            applied_lsn,
            safe_reset_lsn,
            staged_lsn: Arc::clone(&shared_staged_lsn),
            has_error: Arc::clone(&has_error),
            health_publisher,
            failed: false,
            worker_error: None,
        };
        let join = std::thread::Builder::new()
            .name("reddb-replica-stage-wal".to_string())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || worker.run(rx))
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
        drain_channel_worker(
            self.tx.clone(),
            StageWalMsg::Drain,
            "replica Stage-1 WAL worker",
        )
        .await
    }
    async fn shutdown(mut self, truncate_if_clean: bool) {
        let _ = self.tx.send(StageWalMsg::Shutdown { truncate_if_clean });
        join_worker_thread(self.join.take()).await;
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct StageApplyBatch {
    decoded_changes: Option<Vec<ChangeRecord>>,
    raw_records: Vec<(u64, Vec<u8>)>,
    stage_start_offset: u64,
    stage_end_offset: u64,
    primary_lsn: u64,
    oldest_available_lsn: Option<u64>,
    bidi_ack_tx: Option<BidiAckTx>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
enum StageApplyMsg {
    Batch(StageApplyBatch),
    Drain(SyncSender<Result<u64, String>>),
    Shutdown,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn stage_ends(start: u64, batch_end: u64, records: &[(u64, Vec<u8>)], ends: &mut Vec<u64>) {
    let mut end = start;
    let last_idx = records.len().saturating_sub(1);
    for (idx, (_, record)) in records.iter().enumerate() {
        end += super::impl_primary_replica_file::staged_len(record);
        if idx == last_idx {
            debug_assert!(end <= batch_end);
            ends.push(batch_end);
        } else {
            ends.push(end);
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn decode_staged_changes(
    decoded: Option<Vec<ChangeRecord>>,
    raw: &[(u64, Vec<u8>)],
) -> Result<Vec<ChangeRecord>, String> {
    if let Some(changes) = decoded {
        return Ok(changes);
    }
    raw.iter()
        .map(|(lsn, bytes)| {
            ChangeRecord::decode(bytes).map_err(|err| {
                format!("failed to decode staged logical WAL record at LSN {lsn}: {err}")
            })
        })
        .collect()
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct ApplyWorkerLoop {
    runtime: RedDBRuntime,
    replica_id: String,
    applier: Arc<parking_lot::Mutex<LogicalChangeApplier>>,
    replayed_wal: Arc<parking_lot::Mutex<Option<ReplicaReplayWatermark>>>,
    saves: Arc<SavesOfReplica>,
    shared_applied: Arc<AtomicU64>,
    shared_safe_reset: Arc<AtomicU64>,
    last_error: Arc<parking_lot::Mutex<Option<String>>>,
    current_applied: u64,
    materialized: u64,
    has_buffered: bool,
    failed: bool,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl ApplyWorkerLoop {
    fn fail(&mut self, err: String) {
        self.failed = true;
        *self.last_error.lock() = Some(err);
    }
    fn seal_if_buffered(&mut self) {
        if self.has_buffered && !self.failed {
            self.has_buffered = false;
            if let Ok(sealed) = self
                .runtime
                .seal_stage_backed_replica_relay(&self.replica_id)
            {
                self.materialized = self.materialized.max(sealed);
            }
        }
    }
    fn update_safe_reset(&self) {
        if !self.has_buffered {
            self.shared_safe_reset.fetch_max(
                self.current_applied.min(self.materialized),
                AtomicOrdering::Release,
            );
        }
    }
    fn finish_drain(&mut self, reply: SyncSender<Result<u64, String>>) {
        self.seal_if_buffered();
        self.update_safe_reset();
        let err = self.last_error.lock().take();
        self.failed = false;
        let _ = reply.send(err.map_or(Ok(self.current_applied), Err));
    }
    fn apply_wave(
        &mut self,
        wave_changes: &[ChangeRecord],
        wave_start: u64,
        wave_end: u64,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
        bidi_ack_tx: Option<&BidiAckTx>,
    ) -> Result<(), String> {
        if wave_changes.is_empty() {
            return Ok(());
        }
        let applier_guard = self.applier.lock();
        let mut wm_guard = self.replayed_wal.lock();
        let range_authority = self
            .runtime
            .inner
            .write_gate
            .primary_replica_range_authority();
        let mut final_watermark = *wm_guard;
        let first_lsn = wave_changes.first().map_or(0, |c| c.lsn);
        let mut last_lsn = self.current_applied;
        for change in wave_changes {
            final_watermark = Some(ReplicaReplayWatermark::including(final_watermark, change));
            last_lsn = last_lsn.max(change.lsn);
        }
        let wave_count = wave_changes.len() as u64;
        let mut relay_deferral = RelayDeferral::Synced;
        let mut publish_progress = |actions: DeferredStoreWalActions| {
            let cursor = RedDBRuntime::replica_cursor_config(
                last_lsn,
                final_watermark,
                primary_lsn,
                oldest_available_lsn,
            )?;
            relay_deferral = self.runtime.record_replica_stage_backed_relay_with_cursor(
                &self.replica_id,
                first_lsn,
                last_lsn,
                wave_count,
                wave_start,
                wave_end,
                &cursor,
                actions,
            )?;
            Ok(())
        };
        applier_guard
            .apply_replica_batch_with_progress(
                self.runtime.inner.db.snapshot().as_ref(),
                wave_changes,
                range_authority.as_ref(),
                Some(&mut publish_progress as &mut ReplicaProgressPublisher<'_>),
            )
            .map_err(|err| err.to_string())?;
        let skip_aux_sync = wave_changes.first().is_some_and(|first| {
            let col = first.collection.as_str();
            wave_changes.iter().all(|c| {
                c.collection == col
                    && c.entity_kind == "row"
                    && matches!(
                        c.operation,
                        ChangeOperation::Insert | ChangeOperation::Update
                    )
            }) && !self.runtime.collection_needs_row_aux_sync(col)
        });
        if !skip_aux_sync {
            for change in wave_changes {
                sync_replicated_change_aux_state(&self.runtime, change);
            }
            self.runtime.drop_own_sketch_rows(wave_changes);
        }
        *wm_guard = final_watermark;
        drop((wm_guard, applier_guard));
        if last_lsn > self.current_applied {
            self.current_applied = last_lsn;
            self.shared_applied.store(last_lsn, AtomicOrdering::Release);
            self.runtime
                .publish_replica_watermark(final_watermark.filter(|w| w.last_lsn == last_lsn));
            if let Some(ack_tx) = bidi_ack_tx {
                let _ = ack_tx.try_send(bidi_ack_frame(last_lsn, last_lsn, 0, 0));
            }
        }
        match relay_deferral {
            RelayDeferral::SealReady => {
                self.has_buffered = true;
                self.seal_if_buffered();
            }
            RelayDeferral::Buffered => self.has_buffered = true,
            RelayDeferral::Synced => {
                self.has_buffered = false;
                self.materialized = self.materialized.max(self.current_applied);
            }
        }
        self.update_safe_reset();
        Ok(())
    }
    fn run(mut self, rx: Receiver<StageApplyMsg>) {
        const MAX_COALESCED_RECORDS: usize = 1_024;
        let mut deferred_msg: Option<StageApplyMsg> = None;
        while let Some(msg) = deferred_msg.take().or_else(|| rx.recv().ok()) {
            match msg {
                StageApplyMsg::Batch(mut batch) => {
                    let mut changes =
                        match decode_staged_changes(batch.decoded_changes, &batch.raw_records) {
                            Ok(c) => c,
                            Err(err) => {
                                self.fail(err);
                                Vec::new()
                            }
                        };
                    let mut ends = Vec::with_capacity(batch.raw_records.len());
                    stage_ends(
                        batch.stage_start_offset,
                        batch.stage_end_offset,
                        &batch.raw_records,
                        &mut ends,
                    );
                    let (mut pending_drain, mut saw_shutdown) = (None, false);
                    while !self.failed && changes.len() < MAX_COALESCED_RECORDS {
                        match rx.try_recv() {
                            Ok(StageApplyMsg::Batch(more)) => {
                                if more.stage_start_offset != batch.stage_end_offset
                                    || (!changes.is_empty()
                                        && changes.len().saturating_add(more.raw_records.len())
                                            > MAX_COALESCED_RECORDS)
                                {
                                    deferred_msg = Some(StageApplyMsg::Batch(more));
                                    break;
                                }
                                match decode_staged_changes(more.decoded_changes, &more.raw_records)
                                {
                                    Ok(more_changes) => {
                                        stage_ends(
                                            more.stage_start_offset,
                                            more.stage_end_offset,
                                            &more.raw_records,
                                            &mut ends,
                                        );
                                        changes.extend(more_changes);
                                        batch.stage_end_offset = more.stage_end_offset;
                                        batch.primary_lsn = batch.primary_lsn.max(more.primary_lsn);
                                        batch.oldest_available_lsn = more
                                            .oldest_available_lsn
                                            .or(batch.oldest_available_lsn);
                                        if more.bidi_ack_tx.is_some() {
                                            batch.bidi_ack_tx = more.bidi_ack_tx;
                                        }
                                    }
                                    Err(err) => {
                                        self.fail(err);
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
                            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
                        }
                    }
                    let mut wave_start = batch.stage_start_offset;
                    for wave in waves(&changes) {
                        if self.failed {
                            break;
                        }
                        let wave_end = ends[wave.end - 1];
                        self.saves.before_changes(&self.runtime);
                        if let Err(err) = self.apply_wave(
                            &changes[wave],
                            wave_start,
                            wave_end,
                            batch.primary_lsn,
                            batch.oldest_available_lsn,
                            batch.bidi_ack_tx.as_ref(),
                        ) {
                            self.fail(err);
                        }
                        wave_start = wave_end;
                    }
                    if let Some(reply) = pending_drain {
                        self.finish_drain(reply);
                    }
                    if saw_shutdown {
                        break;
                    }
                }
                StageApplyMsg::Drain(reply) => self.finish_drain(reply),
                StageApplyMsg::Shutdown => break,
            }
        }
        self.seal_if_buffered();
        if !self.failed && self.materialized >= self.current_applied {
            self.shared_safe_reset.fetch_max(
                self.current_applied.min(self.materialized),
                AtomicOrdering::Release,
            );
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct PipelinedReplicaApplier {
    tx: SyncSender<StageApplyMsg>,
    shared_applied_lsn: Arc<AtomicU64>,
    shared_safe_reset_lsn: Arc<AtomicU64>,
    last_error: Arc<parking_lot::Mutex<Option<String>>>,
    join: Option<std::thread::JoinHandle<()>>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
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
        let shared_applied_lsn = Arc::new(AtomicU64::new(initial_applied_lsn));
        let shared_safe_reset_lsn = Arc::new(AtomicU64::new(initial_applied_lsn));
        let last_error = Arc::new(parking_lot::Mutex::new(None::<String>));
        let worker = ApplyWorkerLoop {
            runtime,
            replica_id,
            applier,
            replayed_wal,
            saves,
            shared_applied: Arc::clone(&shared_applied_lsn),
            shared_safe_reset: Arc::clone(&shared_safe_reset_lsn),
            last_error: Arc::clone(&last_error),
            current_applied: initial_applied_lsn,
            materialized: initial_applied_lsn,
            has_buffered: false,
            failed: false,
        };
        let join = std::thread::Builder::new()
            .name("reddb-replica-apply".to_string())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || worker.run(rx))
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
        drain_channel_worker(
            self.tx.clone(),
            StageApplyMsg::Drain,
            "replica Stage-2 applier",
        )
        .await
    }
    async fn shutdown(mut self) {
        let _ = self.drain().await;
        let _ = self.tx.send(StageApplyMsg::Shutdown);
        join_worker_thread(self.join.take()).await;
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct ReplicaPipeline {
    stage_wal: Option<Arc<parking_lot::Mutex<ReplicaStageWal>>>,
    applier: Option<PipelinedReplicaApplier>,
    stage_worker: Option<ReplicaStageWalWorker>,
    inflight: bool,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl ReplicaPipeline {
    fn open(runtime: &RedDBRuntime, replica_id: &str, since_lsn: u64) -> Self {
        let stage_wal = (std::env::var(REPLICA_LOOP_CRASH_ENV).is_err())
            .then(|| {
                runtime
                    .replica_stage_wal_path(replica_id)
                    .and_then(|path| ReplicaStageWal::open(&path, since_lsn).ok())
                    .map(|wal| Arc::new(parking_lot::Mutex::new(wal)))
            })
            .flatten();
        Self {
            stage_wal,
            applier: None,
            stage_worker: None,
            inflight: false,
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn start_workers(
        &mut self,
        runtime: &RedDBRuntime,
        replica_id: &str,
        shared_applier: &Arc<parking_lot::Mutex<LogicalChangeApplier>>,
        shared_replayed_wal: &Arc<parking_lot::Mutex<Option<ReplicaReplayWatermark>>>,
        saves: &Arc<SavesOfReplica>,
        health_writer: &ReplicaHealthWriter,
        since_lsn: u64,
        truncate: bool,
    ) {
        let Some(ref wal) = self.stage_wal else {
            return;
        };
        if truncate {
            let _ = wal.lock().truncate_all();
        }
        self.applier = PipelinedReplicaApplier::start(
            runtime.clone(),
            replica_id.to_string(),
            Arc::clone(shared_applier),
            Arc::clone(shared_replayed_wal),
            Arc::clone(saves),
            since_lsn,
        );
        self.stage_worker = self.applier.as_ref().and_then(|pipelined| {
            ReplicaStageWalWorker::start(
                runtime.clone(),
                Arc::clone(wal),
                pipelined.tx.clone(),
                Arc::clone(&pipelined.shared_applied_lsn),
                Arc::clone(&pipelined.shared_safe_reset_lsn),
                health_writer.publisher(),
                since_lsn,
            )
        });
    }
    async fn drain_quiet(&mut self) {
        if !self.inflight {
            return;
        }
        if let Some(ref sw) = self.stage_worker {
            let _ = sw.drain().await;
        }
        if let Some(ref applier) = self.applier {
            let _ = applier.drain().await;
        }
        self.inflight = false;
    }
    async fn drain_for_error(&mut self, runtime: &RedDBRuntime, since_lsn: &mut u64) {
        if !self.inflight {
            return;
        }
        if let Some(ref sw) = self.stage_worker {
            *since_lsn = sw
                .drain()
                .await
                .unwrap_or_else(|_| sw.shared_staged_lsn.load(AtomicOrdering::Acquire));
        }
        if let Some(ref applier) = self.applier {
            match applier.drain().await {
                Ok(applied) => *since_lsn = (*since_lsn).max(applied),
                Err(_) => *since_lsn = runtime.config_u64("replication.last_applied_lsn", 0),
            }
        }
        self.inflight = false;
    }
    async fn stop_workers(&mut self, truncate_if_clean: bool) {
        if let Some(ref sw) = self.stage_worker {
            let _ = sw.drain().await;
        }
        if let Some(applier) = self.applier.take() {
            applier.shutdown().await;
        }
        if let Some(sw) = self.stage_worker.take() {
            sw.shutdown(truncate_if_clean).await;
        }
        self.inflight = false;
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct SyncChunkOutcome<'a> {
    batch_applied_lsn: Option<u64>,
    applied_relay_records: Vec<(u64, &'a [u8])>,
    progress_publication: Option<bool>,
    relay_deferral: RelayDeferral,
    sync_progress_error: Option<String>,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn validate_wal_first_batch(
    runtime: &RedDBRuntime,
    records: &[WalStreamRecord],
    since_lsn: u64,
) -> Option<(Option<Vec<ChangeRecord>>, Vec<u64>, u64)> {
    let current_term = runtime.current_replication_term();
    let range_authority = runtime.inner.write_gate.primary_replica_range_authority();
    let mut expected_lsn = since_lsn;
    let mut terms = Vec::with_capacity(records.len());
    let mut decoded_legacy: Option<Vec<ChangeRecord>> = None;
    for (idx, record) in records.iter().enumerate() {
        let (is_plain, term, lsn, range_id, ownership_epoch) = if let Some(hdr) =
            peek_compact_change_header(&record.data)
                .filter(|h| !h.is_op_dedup && h.operation != ChangeOperation::Transaction)
        {
            if let Some(prev) = decoded_legacy.as_mut() {
                prev.push(ChangeRecord::decode(&record.data).ok()?);
            }
            let plain = matches!(
                hdr.operation,
                ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
            );
            (plain, hdr.term, hdr.lsn, hdr.range_id, hdr.ownership_epoch)
        } else {
            let change = ChangeRecord::decode(&record.data).ok()?;
            if decoded_legacy.is_none() {
                let mut prev = Vec::with_capacity(records.len());
                for prior in &records[..idx] {
                    prev.push(ChangeRecord::decode(&prior.data).ok()?);
                }
                decoded_legacy = Some(prev);
            }
            let plain = is_plain_dml_change(&change)
                && change.collection
                    != reddb_wire::replication::change_record::OP_DEDUP_SYSTEM_COLLECTION;
            let hdr = (
                plain,
                change.term,
                change.lsn,
                change.range_id,
                change.ownership_epoch,
            );
            decoded_legacy.as_mut().unwrap().push(change);
            hdr
        };
        let auth_ok = range_authority.as_ref().is_none_or(|a| {
            range_id != Some(a.range_id)
                || (term >= a.min_term
                    && ownership_epoch.is_none_or(|epoch| epoch >= a.min_ownership_epoch))
        });
        if !is_plain || lsn != expected_lsn.saturating_add(1) || term < current_term || !auth_ok {
            return None;
        }
        expected_lsn = lsn;
        terms.push(term);
    }
    Some((decoded_legacy, terms, expected_lsn))
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn emit_apply_error_event(
    err: &LogicalApplyError,
    since_lsn: u64,
    change: &ChangeRecord,
    range_authority: Option<&RangeAuthority>,
) -> &'static str {
    match err {
        LogicalApplyError::Divergence { lsn, .. } => {
            OperatorEvent::Divergence {
                peer: "primary".to_string(),
                leader_lsn: *lsn,
                follower_lsn: since_lsn,
            }
            .emit_global();
            "divergence"
        }
        LogicalApplyError::Gap { last, next } => {
            OperatorEvent::ReplicationBroken {
                peer: "primary".to_string(),
                reason: format!("stalled gap last={last} next={next}"),
            }
            .emit_global();
            "stalled_gap"
        }
        LogicalApplyError::StaleTermFenced { .. } => "stale_term_fenced",
        LogicalApplyError::RangeFenced { range_id, lsn, .. } => {
            if let Some(authority) = range_authority {
                OperatorEvent::ReplicaAuthorityDivergence {
                    range_identity: format!("system.global/{range_id}"),
                    expected_term: authority.min_term,
                    expected_ownership_epoch: authority.min_ownership_epoch,
                    observed_term: change.term,
                    observed_ownership_epoch: change.ownership_epoch.unwrap_or(0),
                    lsn: *lsn,
                }
                .emit_global();
            }
            "authority_divergence"
        }
        _ => "apply_error",
    }
}

fn catchup_mode_from_wire(catchup: Option<&CatchupModeReply>) -> reddb_file::ReplicaCatchupMode {
    match catchup.map(|reply| reply.mode) {
        Some(CatchupMode::Reclone) => reddb_file::ReplicaCatchupMode::Reclone,
        Some(CatchupMode::Wal) => reddb_file::ReplicaCatchupMode::WalOnly,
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn should_fallback_to_legacy_wal(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unimplemented
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn decode_grpc_wal_chunk(
    chunk: crate::grpc::proto::WalStreamChunk,
) -> Result<DecodedChunk, tonic::Status> {
    if chunk.version != 1 {
        return Err(tonic::Status::data_loss(format!(
            "primary returned unsupported WAL stream version {}",
            chunk.version
        )));
    }
    let endpoints = crate::grpc::validated_routing_endpoints(chunk.primary_endpoints);
    let endpoints = (!endpoints.is_empty()).then_some(endpoints);
    Ok((
        WalStreamChunk {
            records: chunk
                .records
                .into_iter()
                .map(|r| WalStreamRecord {
                    lsn: r.lsn,
                    data: r.data.to_vec(),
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn cancellable_sleep(
    duration: Duration,
    stopped: &AtomicBool,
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn merge_wal_chunk_into(
    target: &mut WalStreamChunk,
    target_endpoints: &mut Option<reddb_wire::routing::RoutingEndpoints>,
    extra: WalStreamChunk,
    extra_endpoints: Option<reddb_wire::routing::RoutingEndpoints>,
    max_count: usize,
) -> Option<DecodedChunk> {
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

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
struct HeldReplica {
    endpoint: String,
    reached: Arc<tokio::sync::Semaphore>,
    go_on: Arc<tokio::sync::Semaphore>,
}

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
static HELD_REPLICA: parking_lot::Mutex<Option<HeldReplica>> = parking_lot::Mutex::new(None);

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
fn hold_before_joining(
    endpoint: &str,
) -> (Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>) {
    let (reached, go_on) = (
        Arc::new(tokio::sync::Semaphore::new(0)),
        Arc::new(tokio::sync::Semaphore::new(0)),
    );
    *HELD_REPLICA.lock() = Some(HeldReplica {
        endpoint: endpoint.to_string(),
        reached: Arc::clone(&reached),
        go_on: Arc::clone(&go_on),
    });
    (reached, go_on)
}

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
async fn wait_if_held(endpoint: &str) {
    let held = HELD_REPLICA.lock().take_if(|h| h.endpoint == endpoint);
    if let Some(held) = held {
        held.reached.add_permits(1);
        if let Ok(Ok(permit)) =
            tokio::time::timeout(Duration::from_secs(90), held.go_on.acquire()).await
        {
            permit.forget();
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
#[derive(Default)]
struct WalStreamState {
    active: Option<ActiveBinaryWalStream>,
    prefetched: Option<Result<DecodedChunk, tonic::Status>>,
    binary_supported: Option<bool>,
    bidi_supported: Option<bool>,
    await_data: bool,
    needs_reconnect: bool,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl WalStreamState {
    fn reset_stream(&mut self) {
        self.active = None;
        self.prefetched = None;
    }
    fn reset_for_reconnect(&mut self, clear_caps: bool) {
        self.reset_stream();
        self.await_data = false;
        self.needs_reconnect = true;
        if clear_caps {
            self.binary_supported = None;
            self.bidi_supported = None;
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn coalesce_buffered_stream_chunks(
    chunk: &mut WalStreamChunk,
    endpoints: &mut Option<reddb_wire::routing::RoutingEndpoints>,
    stream: &mut WalStreamState,
    max_count: usize,
) {
    while !chunk.needs_rebootstrap && chunk.records.len() < max_count && stream.prefetched.is_none()
    {
        let Some(active) = stream.active.as_mut() else {
            break;
        };
        let ready = tokio::select! {
            biased;
            res = active.inbound.message() => Some(res),
            _ = std::future::ready(()) => None,
        };
        let Some(res) = ready else { break };
        let decoded = match res {
            Ok(Some(proto)) => decode_grpc_wal_chunk(proto),
            Ok(None) => {
                stream.active = None;
                break;
            }
            Err(status) => Err(status),
        };
        match decoded {
            Ok((extra, extra_ep)) => {
                if let Some(deferred) =
                    merge_wal_chunk_into(chunk, endpoints, extra, extra_ep, max_count)
                {
                    if deferred.0.needs_rebootstrap || deferred.0.records.is_empty() {
                        stream.active = None;
                    }
                    stream.prefetched = Some(Ok(deferred));
                    break;
                }
            }
            Err(status) => {
                stream.active = None;
                stream.prefetched = Some(Err(status));
                break;
            }
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn recv_wal_chunk(
    stream: &mut tonic::Streaming<crate::grpc::proto::WalStreamChunk>,
    rpc_timeout: Duration,
    timeout_msg: &'static str,
    empty_msg: &'static str,
) -> Result<DecodedChunk, tonic::Status> {
    let chunk = tokio::time::timeout(rpc_timeout, stream.message())
        .await
        .map_err(|_| tonic::Status::deadline_exceeded(timeout_msg))??
        .ok_or_else(|| tonic::Status::data_loss(empty_msg))?;
    decode_grpc_wal_chunk(chunk)
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn pull_wal_chunk(
    client: &mut GrpcClient,
    request_auth: &ReplicaRequestAuth,
    open: &WalStreamOpen,
    routing_endpoints: &reddb_wire::routing::RoutingEndpoints,
    state: &mut WalStreamState,
) -> Result<DecodedChunk, tonic::Status> {
    let rpc_timeout = if open.await_data {
        Duration::from_millis(open.await_timeout_ms.saturating_add(5_000))
    } else {
        REPLICA_UNARY_RPC_TIMEOUT
    };
    if !open.await_data {
        state.active = None;
    }
    if state.binary_supported != Some(false) {
        if let Some(active) = state.active.as_mut() {
            match tokio::time::timeout(rpc_timeout, active.inbound.message())
                .await
                .map_err(|_| tonic::Status::deadline_exceeded("primary WAL stream timed out"))
            {
                Ok(Ok(Some(chunk))) => {
                    let decoded = decode_grpc_wal_chunk(chunk)?;
                    if decoded.0.needs_rebootstrap || decoded.0.records.is_empty() {
                        state.active = None;
                    }
                    return Ok(decoded);
                }
                Ok(Ok(None)) => state.active = None,
                Ok(Err(status)) | Err(status) => {
                    state.active = None;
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
                .map(|(p, a)| (p.clone(), a.clone()))
                .collect(),
            max_chunk_bytes: 1024 * 1024,
            installed_snapshot_token: open.installed_snapshot_token.clone(),
        };
        if open.await_data && state.bidi_supported != Some(false) {
            let (ack_tx, ack_rx) = tokio::sync::mpsc::channel(64);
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
                    state.binary_supported = Some(true);
                    state.bidi_supported = Some(true);
                    let mut inbound = response.into_inner();
                    let decoded = recv_wal_chunk(
                        &mut inbound,
                        rpc_timeout,
                        "primary bidi WAL stream timed out",
                        "primary returned an empty bidi WAL stream",
                    )
                    .await?;
                    if !decoded.0.needs_rebootstrap && !decoded.0.records.is_empty() {
                        state.active = Some(ActiveBinaryWalStream {
                            inbound,
                            bidi_ack_tx: Some(ack_tx),
                        });
                    }
                    return Ok(decoded);
                }
                Err(status) if should_fallback_to_legacy_wal(&status) => {
                    state.bidi_supported = Some(false);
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
                state.binary_supported = Some(true);
                let mut inbound = response.into_inner();
                let decoded = recv_wal_chunk(
                    &mut inbound,
                    rpc_timeout,
                    "primary WAL stream timed out",
                    "primary returned an empty WAL stream",
                )
                .await?;
                if open.await_data && !decoded.0.needs_rebootstrap && !decoded.0.records.is_empty()
                {
                    state.active = Some(ActiveBinaryWalStream {
                        inbound,
                        bidi_ack_tx: None,
                    });
                }
                return Ok(decoded);
            }
            Err(status) if should_fallback_to_legacy_wal(&status) => {
                state.binary_supported = Some(false);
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
    WalStreamChunk::decode_json_with_endpoints(response.into_inner().payload.as_bytes())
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
    use crate::api::DurabilityMode;
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::proto::red_db_client::RedDbClient;
    use crate::replication::{CommitPolicy, ReplicationConfig};
    use crate::storage::profile::StorageDeployPreset;
    use crate::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions};
    use std::path::Path;
    struct DnsOverrideGuard(String);
    impl DnsOverrideGuard {
        fn new(dns: String) -> Self {
            Self(dns)
        }
        fn set(&self, target: String) {
            TEST_REPLICA_DNS_OVERRIDES
                .get_or_init(|| parking_lot::RwLock::new(HashMap::new()))
                .write()
                .insert(self.0.clone(), target);
        }
    }
    impl Drop for DnsOverrideGuard {
        fn drop(&mut self) {
            if let Some(map) = TEST_REPLICA_DNS_OVERRIDES.get() {
                map.write().remove(&self.0);
            }
        }
    }
    fn spawn_grpc_on(
        handle: &tokio::runtime::Handle,
        primary: &RedDBRuntime,
    ) -> (std::net::SocketAddr, String, tokio::task::JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: addr.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig::default())),
        );
        let task = handle.spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        (addr, endpoint, task)
    }
    fn spawn_grpc(
        primary: &RedDBRuntime,
    ) -> (std::net::SocketAddr, String, tokio::task::JoinHandle<()>) {
        spawn_grpc_on(&tokio::runtime::Handle::current(), primary)
    }
    fn open_temp_primary() -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::temporary().with_replication(ReplicationConfig::primary()),
        )
        .unwrap()
    }
    fn replica_cfg(endpoint: &str, poll_ms: u64) -> ReplicationConfig {
        let mut cfg = ReplicationConfig::replica(endpoint.to_string());
        cfg.poll_interval_ms = poll_ms;
        cfg
    }
    fn open_temp_replica(endpoint: &str, poll_ms: u64, max_batch: Option<usize>) -> RedDBRuntime {
        let mut cfg = replica_cfg(endpoint, poll_ms);
        if let Some(max) = max_batch {
            cfg.max_batch_size = max;
        }
        RedDBRuntime::with_options(
            RedDBOptions::temporary()
                .with_replication(cfg)
                .with_replica_loop_enabled(false),
        )
        .unwrap()
    }
    fn open_persistent(
        path: &Path,
        repl: ReplicationConfig,
        ha: bool,
        grouped: bool,
    ) -> RedDBRuntime {
        let mut opts = RedDBOptions::persistent(path);
        if ha {
            opts = opts
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .unwrap();
        }
        if grouped {
            opts = opts.with_durability_mode(DurabilityMode::WalDurableGrouped);
        }
        RedDBRuntime::with_options(opts.with_replication(repl).with_replica_loop_enabled(false))
            .unwrap()
    }
    fn start_persistent_pair(
        dir: &Path,
        prefix: &str,
        ha: bool,
        grouped: bool,
    ) -> (RedDBRuntime, RedDBRuntime, tokio::task::JoinHandle<()>) {
        let primary = open_persistent(
            &dir.join(format!("{prefix}primary.rdb")),
            ReplicationConfig::primary(),
            ha,
            grouped,
        );
        let (_, endpoint, task) = spawn_grpc(&primary);
        let replica = open_persistent(
            &dir.join(format!("{prefix}replica.rdb")),
            replica_cfg(&endpoint, 20),
            ha,
            grouped,
        );
        replica.start_replica_loop(endpoint);
        (primary, replica, task)
    }
    fn exec_ack1(p: &RedDBRuntime, sql: &str) {
        p.exec(sql);
        p.enforce_commit_policy_for_policy(p.primary_logical_head_lsn(), CommitPolicy::AckN(1))
            .unwrap();
    }
    async fn wait_until(secs: u64, poll_ms: u64, mut cond: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(secs), async {
            while !cond() {
                tokio::time::sleep(Duration::from_millis(poll_ms)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn wait_replica_lsn(replica: &RedDBRuntime, lsn: u64, secs: u64) {
        let r = replica.clone();
        tokio::task::spawn_blocking(move || {
            r.wait_for_lsn(lsn, Duration::from_secs(secs))
                .unwrap()
                .unwrap();
        })
        .await
        .unwrap();
    }
    fn runtime_with_repl_cfg(cfg: JsonValue) -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.inner
            .db
            .snapshot()
            .store()
            .set_config_tree("replication", &cfg);
        rt
    }
    #[tokio::test]
    async fn healthy_replica_progress_coalesces_without_blocking_cursor_publication() {
        let rt = RedDBRuntime::mem();
        let writer = ReplicaHealthWriter::start(rt.clone());
        {
            let _write = writer.write_lock.lock();
            writer.publish();
            writer.publish();
            let cursor = RedDBRuntime::replica_cursor_config(10, None, 12, Some(2)).unwrap();
            rt.inner
                .db
                .snapshot()
                .store()
                .publish_replica_control(None, &cursor)
                .unwrap();
            assert_eq!(rt.config_u64("replication.last_applied_lsn", 0), 10);
            assert_eq!(rt.config_u64("replication.last_seen_primary_lsn", 0), 12);
            assert_ne!(rt.config_string("replication.state", ""), "healthy");
        }
        wait_until(5, 5, || {
            rt.config_string("replication.state", "") == "healthy"
        })
        .await;
        assert_eq!(rt.config_u64("replication.last_seen_primary_lsn", 0), 12);
        assert_eq!(rt.config_u64("replication.last_seen_oldest_lsn", 0), 2);
        assert_eq!(rt.config_u64("replication.last_applied_lsn", 0), 10);
        writer.publish();
        writer.discard_pending();
        rt.persist_replication_health("ack_error", "ACK failed", None, None);
        assert!(!*writer.pending.borrow());
        assert_eq!(rt.config_string("replication.state", ""), "ack_error");
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejected_wal_keeps_apply_error_and_acks_only_the_valid_prefix() {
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
            let primary = open_temp_primary();
            let (_, endpoint, task) = spawn_grpc(&primary);
            let replica = open_temp_replica(&endpoint, 20, None);
            let log = primary.primary_replication().unwrap();
            let valid = log.register_replica(replica.resolve_replica_id()) + 1;
            let rejected = valid + 1;
            let refresh = |lsn| ChangeRecord::for_refresh(lsn, lsn, "items", vec![]).encode();
            log.append_logical_record(valid, refresh(valid));
            log.append_logical_record(rejected, malformed(rejected));
            log.append_logical_record(rejected + 1, refresh(rejected + 1));
            assert_eq!(primary.primary_logical_head_lsn(), rejected + 1);
            replica.start_replica_loop(endpoint);
            let metrics = &replica.inner.replica_apply_metrics;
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
            assert!(retried.is_ok());
            assert_eq!(
                replica.config_string("replication.state", ""),
                "apply_error"
            );
            assert!(error.contains(&format!("{expected_error}{rejected}")));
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
        let primary = open_temp_primary();
        let (_, endpoint, task) = spawn_grpc(&primary);
        let replica = open_temp_replica(&endpoint, 20, Some(4));
        let log = primary.primary_replication().unwrap();
        let first = log.register_replica(replica.resolve_replica_id()) + 1;
        let gaps = &replica.inner.replica_apply_metrics.gap_total;
        let applied = || replica.config_u64("replication.last_applied_lsn", 0);
        let sent = || {
            log.replica_snapshots()
                .iter()
                .map(|r| r.last_sent_lsn)
                .max()
                .unwrap_or(0)
        };
        let append = |from: u64, count: u64| {
            let mut records: Vec<_> = (from..from + count)
                .map(|lsn| {
                    (
                        lsn,
                        ChangeRecord::for_refresh(lsn, lsn, "items", vec![]).encode(),
                    )
                })
                .collect();
            log.try_append_logical_records(&mut records).unwrap();
        };
        replica.start_replica_loop(endpoint.clone());
        let mut last = first;
        let finished = tokio::time::timeout(Duration::from_secs(60), async {
            append(first, 1);
            while applied() < first {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for _ in 0..4 {
                let (reached, go_on) = hold_before_joining(&endpoint);
                append(last + 1, 1);
                reached.acquire().await.unwrap().forget();
                for from in [last + 2, last + 6] {
                    append(from, 4);
                    while sent() < from + 3 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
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
        })
        .await;
        replica.stop_replica_loop();
        task.abort();
        assert_eq!(gaps.load(AtomicOrdering::Relaxed), 0);
        assert!(finished.is_ok(), "{} {last}", applied());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_wal_bidi_delivers_chunks_and_acknowledges_inline_without_unary_ack() {
        let primary = open_temp_primary();
        let (_, endpoint, task) = spawn_grpc(&primary);
        primary.exec("CREATE TABLE bidi_t (id INTEGER PRIMARY KEY, v TEXT)");
        primary.exec("INSERT INTO bidi_t (id, v) VALUES (1, 'a')");
        let head = primary.primary_logical_head_lsn();
        assert!(head >= 2);
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = RedDbClient::new(channel);
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tx.send(crate::grpc::proto::WalStreamBidiRequest {
            open: Some(crate::grpc::proto::WalStreamRequest {
                version: 1,
                since_lsn: 0,
                max_count: 64,
                replica_id: Some("bidi-rep-1".into()),
                term: primary.current_replication_term(),
                await_data: true,
                await_timeout_ms: 5_000,
                routing_endpoints: HashMap::new(),
                max_chunk_bytes: 1024 * 1024,
                installed_snapshot_token: None,
            }),
            ack: None,
        })
        .await
        .unwrap();
        let mut inbound = client
            .stream_wal_bidi(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let mut seen_lsn = 0u64;
        while seen_lsn < head {
            let chunk = tokio::time::timeout(Duration::from_secs(5), inbound.message())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let Some(last) = chunk.records.last() {
                seen_lsn = seen_lsn.max(last.lsn);
            }
        }
        tx.send(bidi_ack_frame(seen_lsn, seen_lsn, 0, 0))
            .await
            .unwrap();
        wait_until(5, 10, || {
            primary
                .primary_replica_snapshots()
                .iter()
                .any(|s| s.id == "bidi-rep-1" && s.last_acked_lsn >= seen_lsn)
        })
        .await;
        drop(tx);
        task.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b49_replica_re_resolves_endpoint_and_re_acks_after_primary_pod_ip_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let (primary_path, replica_path) = (
            dir.path().join("primary_pvc.rdb"),
            dir.path().join("replica_pvc.rdb"),
        );
        let dns = format!(
            "http://reddb-p-0.b49-test-{}.svc.cluster.local:50051",
            std::process::id()
        );
        let dns_guard = DnsOverrideGuard::new(dns.clone());
        let rt1 = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let primary1 = open_persistent(&primary_path, ReplicationConfig::primary(), false, false);
        let (addr1, target1, _) = spawn_grpc_on(rt1.handle(), &primary1);
        dns_guard.set(target1);
        let replica = open_persistent(&replica_path, replica_cfg(&dns, 25), false, false);
        replica.start_replica_loop(dns.clone());
        wait_until(5, 10, || !primary1.primary_replica_snapshots().is_empty()).await;
        let p1 = primary1.clone();
        let head1 = tokio::task::spawn_blocking(move || {
            p1.exec("CREATE TABLE b49_items (id INTEGER PRIMARY KEY, phase TEXT)");
            for i in 1..=3i64 {
                exec_ack1(
                    &p1,
                    &format!("INSERT INTO b49_items (id, phase) VALUES ({i}, 'before')"),
                );
            }
            p1.primary_replication()
                .unwrap()
                .sync_durable_projections()
                .unwrap();
            p1.primary_logical_head_lsn()
        })
        .await
        .unwrap();
        wait_replica_lsn(&replica, head1, 5).await;
        drop(primary1);
        tokio::task::spawn_blocking(move || rt1.shutdown_timeout(Duration::from_secs(2)))
            .await
            .unwrap();
        let primary2 = open_persistent(&primary_path, ReplicationConfig::primary(), false, false);
        let (addr2, target2, task2) = spawn_grpc(&primary2);
        assert_ne!(addr1, addr2);
        dns_guard.set(target2);
        wait_until(5, 20, || {
            primary2
                .primary_replica_snapshots()
                .iter()
                .any(|s| s.last_durable_lsn >= head1 || s.last_acked_lsn >= head1)
        })
        .await;
        let p2 = primary2.clone();
        let head2 = tokio::task::spawn_blocking(move || {
            for i in 4..=6i64 {
                exec_ack1(
                    &p2,
                    &format!("INSERT INTO b49_items (id, phase) VALUES ({i}, 'after')"),
                );
            }
            p2.primary_logical_head_lsn()
        })
        .await
        .unwrap();
        assert!(head2 > head1);
        wait_replica_lsn(&replica, head2, 5).await;
        assert_eq!(
            replica.rows("SELECT COUNT(*) AS cnt FROM b49_items")[0].get("cnt"),
            Some(&Value::Integer(6))
        );
        replica.stop_replica_loop();
        task2.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b49_observe_volumes_re_resolves_rotated_primary_endpoint() {
        let dns = format!(
            "http://reddb-p-0.b49-vol-{}.svc.cluster.local:50051",
            std::process::id()
        );
        let dns_guard = DnsOverrideGuard::new(dns.clone());
        let primary1 = open_temp_primary();
        let (_, target1, task1) = spawn_grpc(&primary1);
        dns_guard.set(target1);
        let replica = open_temp_replica(&dns, 25, None);
        let (client_tx, client_rx) =
            tokio::sync::watch::channel(connect_replica_client(&dns).await.unwrap());
        let auth = ReplicaRequestAuth::from_env().unwrap();
        let obs_task = tokio::spawn(replica.clone().observe_volumes(
            client_rx,
            auth,
            "b49-vol-rep".to_string(),
            dns.clone(),
        ));
        task1.abort();
        let _ = task1.await;
        let primary2 = open_temp_primary();
        primary2
            .primary_replication()
            .unwrap()
            .register_replica("b49-vol-rep".into());
        let p2_id = primary2.node_id();
        let (_, target2, task2) = spawn_grpc(&primary2);
        dns_guard.set(target2);
        let _ = client_tx.send(connect_replica_client(&dns).await.unwrap());
        wait_until(5, 25, || {
            replica
                .volume_topology("b49-vol-rep".to_string(), None)
                .get("group_id")
                .and_then(|v| v.as_str())
                == Some(p2_id.as_str())
        })
        .await;
        drop(client_tx);
        obs_task.abort();
        task2.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wal_first_bidi_ack_and_wait_for_lsn_survives_promotion_with_zero_loss() {
        let dir = tempfile::tempdir().unwrap();
        let (primary, replica, task) = start_persistent_pair(dir.path(), "", false, false);
        let replica_id = replica.resolve_replica_id();
        wait_until(5, 10, || !primary.primary_replica_snapshots().is_empty()).await;
        let p = primary.clone();
        let head = tokio::task::spawn_blocking(move || {
            p.exec("CREATE TABLE wf_items (id INTEGER PRIMARY KEY, val INTEGER)");
            for i in 1..=40i64 {
                exec_ack1(
                    &p,
                    &format!("INSERT INTO wf_items (id, val) VALUES ({i}, {})", i * 3),
                );
            }
            p.primary_logical_head_lsn()
        })
        .await
        .unwrap();
        assert!(head >= 41);
        wait_replica_lsn(&replica, head, 10).await;
        let rec = &replica.rows("SELECT COUNT(*) AS cnt, SUM(val) AS total FROM wf_items")[0];
        assert_eq!(rec.get("cnt"), Some(&Value::Integer(40)));
        assert_eq!(rec.get("total"), Some(&Value::Integer(3 * (40 * 41 / 2))));
        let log = primary.primary_replication().unwrap();
        log.sync_durable_projections().unwrap();
        assert!(log.durable_projection_lsn() >= head);
        let promoted = replica
            .promote_to_primary_in_process(&replica_id, 2, head)
            .unwrap();
        assert_eq!(promoted.term, 2);
        assert_eq!(
            replica.rows("SELECT COUNT(*) AS cnt FROM wf_items")[0].get("cnt"),
            Some(&Value::Integer(40))
        );
        task.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn b48_1p1r_native_kv_inserts_overwrites_incr_cas_stay_on_wal_first_fast_path() {
        let dir = tempfile::tempdir().unwrap();
        let (primary, replica, task) = start_persistent_pair(dir.path(), "b48_", true, true);
        let replica_id = replica.resolve_replica_id();
        wait_until(5, 10, || !primary.primary_replica_snapshots().is_empty()).await;
        let p = primary.clone();
        let head = tokio::task::spawn_blocking(move || {
            p.exec("CREATE KV bench");
            for k in 0..20usize {
                p.exec(&format!("KV PUT bench.k{k} = 'init-{k}' EXPIRE 600s"));
            }
            for round in 1..=150usize {
                exec_ack1(
                    &p,
                    &format!("KV PUT bench.k{} = 'round-{round}'", round % 20),
                );
            }
            for _ in 0..40usize {
                p.exec("KV INCR bench.hits");
            }
            p.exec("KV PUT bench.cas_key = 'v0'");
            for step in 0..10usize {
                p.exec(&format!(
                    "KV CAS bench.cas_key EXPECT 'v{step}' SET 'v{}'",
                    step + 1
                ));
            }
            p.exec("SET CONFIG durability.mode = 'strict'");
            for step in 1..=20usize {
                exec_ack1(&p, &format!("KV PUT bench.strict_key = 's-{step}'"));
            }
            p.primary_logical_head_lsn()
        })
        .await
        .unwrap();
        assert!(head >= 240);
        wait_replica_lsn(&replica, head, 15).await;
        let manifest_path = replica
            .primary_replica_file_plan()
            .unwrap()
            .relay_manifest_path(&replica_id);
        let segment_count = if manifest_path.exists() {
            reddb_file::ReplicaRelayLogManifest::read_from_path(&manifest_path)
                .unwrap()
                .segments
                .len()
        } else {
            0
        };
        assert!(segment_count <= 8);
        for k in 0..20usize {
            assert_eq!(
                primary.rows(&format!("KV GET bench.k{k}"))[0].get("value"),
                replica.rows(&format!("KV GET bench.k{k}"))[0].get("value")
            );
        }
        for (k, expected) in [
            ("bench.hits", Value::Integer(40)),
            ("bench.cas_key", Value::text("v10")),
            ("bench.strict_key", Value::text("s-20")),
        ] {
            assert_eq!(
                replica.rows(&format!("KV GET {k}"))[0].get("value"),
                Some(&expected)
            );
        }
        assert_eq!(primary.rows("KV LIST bench").len(), 23);
        assert_eq!(replica.rows("KV LIST bench").len(), 23);
        let promoted = replica
            .promote_to_primary_in_process(&replica_id, 2, head)
            .unwrap();
        assert_eq!(promoted.term, 2);
        assert_eq!(
            replica.rows("KV GET bench.hits")[0].get("value"),
            Some(&Value::Integer(40))
        );
        assert_eq!(replica.rows("KV LIST bench").len(), 23);
        task.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replica_keeps_running_when_a_change_removes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (primary, replica, task) = start_persistent_pair(dir.path(), "", true, false);
        let (writer, reader) = (primary.clone(), replica.clone());
        tokio::task::spawn_blocking(move || {
            let run = |sql: &str| {
                writer.exec(sql);
                reader
                    .wait_for_lsn(writer.primary_logical_head_lsn(), Duration::from_secs(15))
                    .unwrap()
                    .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            };
            let count = |rt: &RedDBRuntime| rt.rows("SELECT id FROM items").len();
            for sql in [
                "CREATE TABLE items (id INT)",
                "CREATE QUEUE empty",
                "DROP QUEUE empty",
                "CREATE QUEUE jobs",
                "QUEUE GROUP CREATE jobs workers",
                "QUEUE PUSH jobs 'one'",
                "DROP QUEUE jobs",
                "INSERT INTO items (id) VALUES (1)",
            ] {
                run(sql);
            }
            assert_eq!((count(&writer), count(&reader)), (1, 1));
            let store = reader.db().store();
            for row in store.get_collection("items").unwrap().query_all(|_| true) {
                store.delete("items", row.id).unwrap();
            }
            run("DELETE FROM items WHERE id = 1");
            run("INSERT INTO items (id) VALUES (2)");
            assert_eq!((count(&writer), count(&reader)), (1, 1));
        })
        .await
        .unwrap();
        replica.stop_replica_loop();
        task.abort();
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn primary_replicates_create_table_pk_index_and_secondary_index_to_replica() {
        let primary = open_temp_primary();
        let (_, endpoint, task) = spawn_grpc(&primary);
        let replica = open_temp_replica(&endpoint, 20, None);
        replica.start_replica_loop(endpoint);
        primary
            .exec("CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance INTEGER)");
        primary.exec("CREATE INDEX idx_accounts_tenant ON accounts (tenant)");
        wait_until(10, 20, || {
            let indices = replica.index_store_ref().list_indices("accounts");
            replica
                .execute_query("SELECT COUNT(*) AS cnt FROM accounts")
                .is_ok()
                && indices.iter().any(|i| i.name == "__pk_idx_accounts")
                && indices.iter().any(|i| i.name == "idx_accounts_tenant")
        })
        .await;
        for i in 1..=25i64 {
            primary.exec(&format!(
                "INSERT INTO accounts (id, tenant, balance) VALUES ({i}, 't-{}', {})",
                i % 5,
                i * 10
            ));
        }
        wait_until(10, 20, || {
            replica
                .execute_query("SELECT COUNT(*) AS cnt FROM accounts")
                .ok()
                .and_then(|r| {
                    r.result
                        .records
                        .first()
                        .and_then(|row| row.get("cnt").cloned())
                })
                == Some(Value::Integer(25))
        })
        .await;
        let pk_rows = replica.rows("SELECT id, balance FROM accounts WHERE id = 17");
        assert_eq!(pk_rows.len(), 1);
        assert_eq!(pk_rows[0].get("balance"), Some(&Value::Integer(170)));
        assert_eq!(
            replica.rows("SELECT COUNT(*) AS cnt FROM accounts WHERE tenant = 't-2'")[0].get("cnt"),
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
            assert!(!should_fallback_to_legacy_wal(&status));
        }
    }
    #[test]
    fn catchup_mode_from_wire_defaults_to_basebackup_then_wal() {
        assert_eq!(
            catchup_mode_from_wire(None),
            reddb_file::ReplicaCatchupMode::BaseBackupThenWal
        );
        assert_eq!(
            catchup_mode_from_wire(Some(&CatchupModeReply {
                mode: CatchupMode::BaseBackupThenWal,
                available_from_lsn: Some(10),
                replica_lsn: Some(3),
                reason: None,
            })),
            reddb_file::ReplicaCatchupMode::BaseBackupThenWal
        );
        assert_eq!(
            catchup_mode_from_wire(Some(&CatchupModeReply {
                mode: CatchupMode::Reclone,
                available_from_lsn: None,
                replica_lsn: None,
                reason: Some("slot-invalidated".into()),
            })),
            reddb_file::ReplicaCatchupMode::Reclone
        );
    }
    #[test]
    fn replication_health_persists_catchup_mode_for_operator_state() {
        let rt = RedDBRuntime::mem();
        rt.persist_replication_health_with_catchup_mode(
            "reclone_required",
            "no usable basebackup is available",
            Some(10),
            Some(3),
            Some(reddb_file::ReplicaCatchupMode::Reclone),
        );
        assert_eq!(
            rt.config_string("replication.state", ""),
            "reclone_required"
        );
        assert_eq!(rt.config_string("replication.catchup_mode", ""), "reclone");
        assert_eq!(
            rt.config_string("replication.last_error", ""),
            "no usable basebackup is available"
        );
    }
    #[test]
    fn repeated_replication_health_does_not_persist_a_new_timestamp() {
        let rt = RedDBRuntime::mem();
        rt.persist_replication_health("connecting", "primary unavailable", None, None);
        rt.inner
            .db
            .snapshot()
            .store()
            .set_config_tree("replication", &crate::json!({ "updated_at_unix_ms": 7 }));
        rt.persist_replication_health("connecting", "primary unavailable", None, None);
        assert_eq!(rt.config_u64("replication.updated_at_unix_ms", 0), 7);
        rt.persist_replication_health("healthy", "", Some(3), Some(1));
        assert_ne!(rt.config_u64("replication.updated_at_unix_ms", 0), 7);
    }
    #[test]
    fn reconnecting_replica_retains_the_last_observed_primary_frontier() {
        let rt = RedDBRuntime::mem();
        rt.persist_replication_health("healthy", "", Some(42), Some(7));
        rt.persist_replication_health("connecting", "primary unavailable", None, None);
        assert_eq!(rt.config_u64("replication.last_seen_primary_lsn", 0), 42);
        assert_eq!(rt.config_u64("replication.last_seen_oldest_lsn", 0), 7);
    }
    #[test]
    fn copies_that_fail_are_fetched_less_and_less_often() {
        let mut copies = UnusableCopies::default();
        let full_disk = NewCopyError::Failed(RedDBError::Internal("disk full".into()));
        let waits: Vec<f32> = (0..14)
            .map(|_| copies.note(&full_disk, 100).2.as_secs_f32())
            .collect();
        assert_eq!(waits[..4], [0.25, 0.5, 1.0, 2.0]);
        assert_eq!(waits[13], 15.0 * 60.0);
        assert!(copies.needs_update.is_none());
        let mut copies = UnusableCopies::default();
        let lost = NewCopyError::Interrupted("connection reset".into());
        let (state, _, wait) = (0..40).map(|_| copies.note(&lost, 100)).last().unwrap();
        assert_eq!((state, wait.as_secs_f32()), ("rebootstrap_error", 60.0));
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
        let rt = runtime_with_repl_cfg(
            crate::json!({ "state": "rejoin_follow_wal", "rejoin_start_lsn": 950 }),
        );
        assert_eq!(
            rt.replica_rejoin_startup(1_200),
            ReplicaRejoinStartup::Continue {
                since_lsn: 950,
                force_reclone: false,
            }
        );
        assert_eq!(rt.config_u64("replication.last_applied_lsn", 0), 950);
        assert_eq!(rt.config_string("replication.state", ""), "rejoining");
    }
    #[test]
    fn rejoin_startup_blocks_until_rewind_or_reclone_is_executed() {
        let rt = runtime_with_repl_cfg(crate::json!({
            "state": "rejoin_rewind_required",
            "rejoin_target_timeline": 3,
            "rejoin_rewind_to_lsn": 42,
        }));
        assert_eq!(
            rt.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Blocked {
                state: "rejoin_rewind_required",
                message: "timeline rejoin requires confirmed physical rewind to timeline 3 at LSN 42 before WAL apply can resume".into(),
            }
        );
    }
    #[test]
    fn rejoin_startup_does_not_trust_last_applied_lsn_without_rewind_confirmation() {
        let rt = runtime_with_repl_cfg(crate::json!({
            "state": "rejoin_rewind_required",
            "rejoin_target_timeline": 3,
            "rejoin_rewind_to_lsn": 42,
            "last_applied_lsn": 42,
        }));
        assert_eq!(
            rt.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Blocked {
                state: "rejoin_rewind_required",
                message: "timeline rejoin requires confirmed physical rewind to timeline 3 at LSN 42 before WAL apply can resume".into(),
            }
        );
        assert_eq!(
            rt.config_string("replication.state", ""),
            "rejoin_rewind_required"
        );
    }
    #[test]
    fn rejoin_startup_consumes_rewind_plan_after_confirmed_physical_rewind() {
        let rt = runtime_with_repl_cfg(crate::json!({
            "state": "rejoin_rewind_required",
            "rejoin_target_timeline": 3,
            "rejoin_rewind_to_lsn": 42,
            "last_applied_lsn": 77,
        }));
        rt.mark_replica_rejoin_rewind_confirmed(3, 42).unwrap();
        assert_eq!(
            rt.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Continue {
                since_lsn: 42,
                force_reclone: false,
            }
        );
        assert_eq!(rt.config_string("replication.state", ""), "rejoining");
        assert_eq!(rt.config_u64("replication.last_applied_lsn", 0), 42);
    }
    #[test]
    fn rejoin_startup_schedules_reclone_without_wal_apply() {
        let rt = runtime_with_repl_cfg(
            crate::json!({ "state": "reclone_required", "last_applied_lsn": 77 }),
        );
        assert_eq!(
            rt.replica_rejoin_startup(77),
            ReplicaRejoinStartup::Continue {
                since_lsn: 0,
                force_reclone: true,
            }
        );
        assert_eq!(
            rt.config_string("replication.state", ""),
            "reclone_required"
        );
        assert_eq!(rt.config_u64("replication.last_applied_lsn", 0), 77);
    }
    #[test]
    fn causal_replay_condvar_wakes_immediately_on_watermark_publish() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("causal_condvar.rdb");
        drop(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .unwrap(),
        );
        let runtime = open_persistent(
            &path,
            ReplicationConfig::replica("http://127.0.0.1:1"),
            false,
            false,
        );
        let notifier = runtime.clone();
        let term = crate::replication::DEFAULT_REPLICATION_TERM;
        let bookmark = crate::replication::CausalBookmark::new(term, 42);
        let timed = std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some();
        let (parking, ready) = std::sync::mpsc::channel();
        let timeout = if timed {
            Duration::from_secs(5)
        } else {
            REPLAY_PARKING.set(Some(parking));
            Duration::from_secs(60)
        };
        let started = Instant::now();
        let handle = std::thread::spawn(move || {
            if timed {
                std::thread::sleep(Duration::from_millis(10));
            } else {
                ready.recv_timeout(timeout).unwrap();
            }
            notifier.publish_replica_watermark(Some(ReplicaReplayWatermark {
                term,
                first_lsn: 1,
                last_lsn: 42,
            }));
        });
        let outcome = runtime.wait_for_causal_replay(&bookmark, timeout).unwrap();
        let elapsed = started.elapsed();
        handle.join().unwrap();
        assert!(outcome.is_ok());
        if timed {
            assert!(elapsed < Duration::from_millis(250));
        }
        let next = crate::replication::CausalBookmark::new(term, 43);
        assert!(matches!(
            runtime
                .wait_for_causal_replay(&next, Duration::ZERO)
                .unwrap(),
            Err(crate::replication::logical::BookmarkWaitError::Timeout {
                target_lsn: 43,
                applied_lsn: 42,
            })
        ));
    }
    #[test]
    fn replica_runtime_drop_terminates_background_replica_loop_and_releases_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica_clean_drop.rdb");
        drop(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .unwrap(),
        );
        let options = RedDBOptions::persistent(&path)
            .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"));
        let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
        std::thread::sleep(Duration::from_millis(30));
        let drop_start = Instant::now();
        drop(runtime);
        assert!(drop_start.elapsed() < Duration::from_secs(2));
        drop(RedDBRuntime::with_options(options).unwrap());
    }
    #[test]
    fn flow_control_engages_during_primary_writes_when_sync_replica_stalls() {
        let options = RedDBOptions::in_memory().with_replication(
            ReplicationConfig::primary().with_quorum(crate::replication::QuorumConfig::sync(1)),
        );
        let rt = RedDBRuntime::with_options(options).unwrap();
        rt.write_gate().flow_control().configure_soft_target(2);
        rt.primary_replication()
            .unwrap()
            .register_replica("stalled-sync-replica".into());
        rt.exec("CREATE TABLE fc_items (id INT)");
        for i in 1..=3 {
            let _ = rt.execute_query(&format!("INSERT INTO fc_items (id) VALUES ({i})"));
        }
        let err = rt.exec_err("INSERT INTO fc_items (id) VALUES (999)");
        let msg = err.to_string().to_ascii_lowercase();
        assert!(
            msg.contains("throttl")
                || msg.contains("lag")
                || matches!(err, RedDBError::ReadOnly(_))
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
                ..Default::default()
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
                range_id: Some(3),
                ownership_epoch: Some(11),
                ..Default::default()
            },
            ChangeRecord {
                term: 9,
                lsn: 1002,
                timestamp: 999999,
                operation: ChangeOperation::Delete,
                collection: "kv".into(),
                entity_id: 77,
                entity_kind: "kv".into(),
                range_id: Some(1),
                ownership_epoch: Some(4),
                ..Default::default()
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
            assert_eq!(
                peek_compact_change_header(&rec.encode_compact()).unwrap(),
                CompactChangeHeader {
                    operation: rec.operation,
                    term: rec.term,
                    lsn: rec.lsn,
                    range_id: rec.range_id,
                    ownership_epoch: rec.ownership_epoch,
                    has_metadata: rec.metadata.is_some(),
                    is_op_dedup: rec.collection
                        == reddb_wire::replication::change_record::OP_DEDUP_SYSTEM_COLLECTION,
                }
            );
            assert_eq!(peek_compact_change_header(&rec.encode()), None);
        }
        let mut truncated = samples[1].encode_compact();
        truncated.pop();
        assert_eq!(peek_compact_change_header(&truncated), None);
        assert_eq!(peek_compact_change_header(b"RCB1short"), None);
    }
    #[test]
    fn wal_chunk_coalescing_merges_buffered_records_and_defers_rebootstrap_or_overflow() {
        let mk_chunk = |lsns: &[u64], current_lsn: u64, needs_rebootstrap: bool| WalStreamChunk {
            records: lsns
                .iter()
                .map(|&lsn| WalStreamRecord {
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
        };
        let (mut target, mut endpoints) = (mk_chunk(&[1], 1, false), None);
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
        let deferred = merge_wal_chunk_into(
            &mut target,
            &mut endpoints,
            mk_chunk(&[4], 4, false),
            None,
            3,
        )
        .unwrap();
        assert_eq!(deferred.0.records[0].lsn, 4);
        let mut target2 = mk_chunk(&[1], 1, false);
        let deferred_rb = merge_wal_chunk_into(
            &mut target2,
            &mut endpoints,
            mk_chunk(&[], 5, true),
            None,
            10,
        )
        .unwrap();
        assert!(deferred_rb.0.needs_rebootstrap);
    }
    #[test]
    fn a_row_that_was_visible_twice_stays_repaired() {
        use crate::runtime::execution_context::{
            clear_current_connection_id, set_current_connection_id,
        };
        use crate::storage::unified::store::ROW_VERSION_WALKS;
        fn open(path: &Path, replication: ReplicationConfig) -> RedDBRuntime {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_storage_profile(
                        crate::StorageDeployPreset::PrimaryReplicaSmall.selection(),
                    )
                    .unwrap()
                    .with_replication(replication),
            )
            .unwrap()
        }
        fn copy_tree(from: &Path, to: &Path) {
            std::fs::create_dir(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                let target = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_tree(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), target).unwrap();
                }
            }
        }
        let numbers = |rt: &RedDBRuntime, sql: &str| -> Vec<Vec<String>> {
            let result = rt.exec(sql).result;
            let mut rows: Vec<Vec<String>> = result
                .records
                .iter()
                .map(|row| {
                    result
                        .columns
                        .iter()
                        .map(|c| format!("{:?}", row.get(c)))
                        .collect()
                })
                .collect();
            rows.sort();
            rows
        };
        const ALL: &str = "SELECT id, n FROM notes";
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("replica");
        std::fs::create_dir(&folder).unwrap();
        let primary = open(
            &dir.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        );
        let replica = open(&folder.join("data.rdb"), ReplicationConfig::standalone());
        let position = std::cell::Cell::new(0);
        let follow = |replica: &RedDBRuntime, sql: &str| {
            primary.exec(sql);
            let applier = LogicalChangeApplier::new(position.get());
            for (_, bytes) in primary
                .primary_replication()
                .unwrap()
                .wal_buffer
                .read_since(position.get(), usize::MAX)
            {
                let change = ChangeRecord::decode(&bytes).unwrap();
                applier
                    .apply(&replica.db(), &change, ApplyMode::Replica)
                    .unwrap();
                sync_replicated_change_aux_state(replica, &change);
            }
            position.set(applier.last_applied_lsn());
        };
        let same = |replica: &RedDBRuntime| {
            let mut qs = vec![ALL.to_string(), "SELECT COUNT(*) FROM notes".to_string()];
            qs.extend((1..=6).map(|id| format!("SELECT id, n FROM notes WHERE id = {id}")));
            qs.extend(
                [10, 11, 12, 20, 21, 22, 30, 33, 40, 50, 51, 52]
                    .map(|n| format!("SELECT id, n FROM notes WHERE n = {n}")),
            );
            for sql in qs {
                assert_eq!(numbers(replica, &sql), numbers(&primary, &sql));
            }
        };
        for sql in [
            "CREATE TABLE notes (id INT PRIMARY KEY, n INT)",
            "CREATE INDEX by_n ON notes (n)",
            "INSERT INTO notes (id, n) VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)",
            "UPDATE notes SET n = 11 WHERE id = 1",
            "UPDATE notes SET n = 21 WHERE id = 2",
            "UPDATE notes SET n = 22 WHERE id = 2",
            "DELETE FROM notes WHERE id = 3",
            "INSERT INTO notes (id, n) VALUES (3, 33)",
        ] {
            follow(&replica, sql);
        }
        same(&replica);
        let store = replica.db().store();
        let manager = store.get_collection("notes").unwrap();
        for n in [10, 21] {
            let mut ver = manager
                .query_all(|v| v.data.as_row().unwrap().get_field("n") == Some(&Value::Integer(n)))
                .pop()
                .unwrap();
            assert_ne!(ver.xmax, 0);
            ver.set_xmax(0);
            manager.update(ver.clone()).unwrap();
            store.persist_entities_to_pager("notes", &[ver]).unwrap();
        }
        drop((manager, store, replica));
        let replica = open(&folder.join("data.rdb"), ReplicationConfig::standalone());
        assert_eq!(numbers(&replica, ALL).len(), 7);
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
        same(&replica);
        let killed = dir.path().join("killed");
        copy_tree(&folder, &killed);
        drop(replica);
        let promoted_dir = dir.path().join("promoted");
        copy_tree(&killed, &promoted_dir);
        let reached = position.get();
        for (is_stop, f) in [(true, &folder), (false, &killed)] {
            let replica = open(&f.join("data.rdb"), ReplicationConfig::standalone());
            assert!(replica
                .db()
                .store()
                .try_superseded_open_versions("notes", |_| false)
                .unwrap()
                .is_empty());
            if is_stop {
                same(&replica);
                ROW_VERSION_WALKS.with(|w| w.set(0));
                follow(&replica, "UPDATE notes SET n = 52 WHERE id = 5");
                assert_eq!(ROW_VERSION_WALKS.with(|w| w.get()), 0);
                same(&replica);
            } else {
                let now = position.replace(reached);
                follow(&replica, "UPDATE notes SET n = 41 WHERE id = 4");
                assert!(position.get() > now);
                same(&replica);
            }
        }
        let promoted = open(&promoted_dir.join("data.rdb"), ReplicationConfig::primary());
        assert_eq!(numbers(&promoted, ALL).len(), 5);
        assert_eq!(
            numbers(&promoted, "SELECT id FROM notes WHERE n = 10").len(),
            0
        );
        for id in 1..=5 {
            promoted.exec(&format!("UPDATE notes SET n = n + 100 WHERE id = {id}"));
        }
        assert!(format!(
            "{:?}",
            numbers(&promoted, "SELECT COUNT(*) AS n FROM notes WHERE n > 100")
        )
        .contains("Integer(5)"));
        assert_eq!(numbers(&promoted, ALL).len(), 5);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pipelined_stage_wal_fast_path_activates_with_default_replica_range_authority() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::replication::{CommitPolicy, ReplicationConfig};
        use crate::{GrpcServerOptions, RedDBGrpcServer};
        use std::time::Duration;
        let rec = ChangeRecord {
            term: 2,
            lsn: 7,
            timestamp: 1_000,
            operation: ChangeOperation::Insert,
            collection: "items".into(),
            entity_id: 1,
            entity_kind: "row".into(),
            range_id: Some(42),
            ownership_epoch: Some(5),
            ..Default::default()
        };
        let compact = rec.encode_compact();
        let hdr = peek_compact_change_header(&compact).expect("peek compact header");
        assert_eq!(hdr.operation, ChangeOperation::Insert);
        assert_eq!(hdr.term, 2);
        assert_eq!(hdr.lsn, 7);
        assert_eq!(hdr.range_id, Some(42));
        assert_eq!(hdr.ownership_epoch, Some(5));
        assert!(!hdr.has_metadata);
        assert!(!hdr.is_op_dedup);
        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let endpoint = format!("http://{addr}");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: addr.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let server_task = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        let mut rep_cfg = ReplicationConfig::replica(endpoint.clone());
        rep_cfg.poll_interval_ms = 25;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(rep_cfg)
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        let auth = replica
            .inner
            .write_gate
            .primary_replica_range_authority()
            .expect("default replica exposes primary-replica range authority");
        assert!(auth.min_ownership_epoch >= 1);
        let replica_id = replica.resolve_replica_id();
        let stage_path = replica
            .replica_stage_wal_path(&replica_id)
            .expect("stage wal path");
        replica.start_replica_loop(endpoint.clone());
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !primary.primary_replica_snapshots().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("replica registered with primary");
        let p_writes = primary.clone();
        let (ddl_lsn, head_lsn) = tokio::task::spawn_blocking(move || {
            p_writes.exec("CREATE TABLE stage_fast (id INTEGER PRIMARY KEY, val TEXT)");
            let ddl_lsn = p_writes.primary_logical_head_lsn();
            p_writes
                .enforce_commit_policy_for_policy(ddl_lsn, CommitPolicy::AckN(1))
                .expect("ack_n=1 for DDL");
            for i in 1..=20i64 {
                p_writes.exec(&format!(
                    "INSERT INTO stage_fast (id, val) VALUES ({i}, 'v-{i}')"
                ));
                let lsn = p_writes.primary_logical_head_lsn();
                p_writes
                    .enforce_commit_policy_for_policy(lsn, CommitPolicy::AckN(1))
                    .expect("ack_n=1 for DML");
            }
            (ddl_lsn, p_writes.primary_logical_head_lsn())
        })
        .await
        .expect("primary writes");
        let r_wait = replica.clone();
        tokio::task::spawn_blocking(move || {
            r_wait
                .wait_for_lsn(head_lsn, Duration::from_secs(5))
                .expect("wait_for_lsn runtime")
                .expect("replica caught up to head_lsn");
        })
        .await
        .expect("wait");
        let staged =
            super::impl_primary_replica_file::read_staged_wal_records_after(&stage_path, ddl_lsn)
                .expect("read wal_stage.bin");
        assert_eq!(
            staged.len(),
            20,
            "all 20 plain DML inserts must flow through ReplicaStageWalWorker instead of non-pipelined fallback"
        );
        let pending_key = format!(
            "replication.relay.pending.{}",
            reddb_types::encoding::hex::encode(&replica_id)
        );
        let pending_bytes =
            crate::replication::metadata::read(&replica.inner.db.snapshot().store(), &pending_key)
                .expect("read pending relay metadata")
                .expect("stage-backed bookmark present before seal threshold");
        let bm = super::impl_primary_replica_file::StageRelayBookmark::decode(&pending_bytes)
            .expect("pending relay entry must be a 56-byte RRP1 StageRelayBookmark");
        assert_eq!(bm.start_lsn, ddl_lsn + 1);
        assert_eq!(bm.end_lsn, head_lsn);
        assert_eq!(bm.record_count, 20);
        replica.stop_replica_loop();
        server_task.abort();
    }
}

impl RedDBRuntime {
    pub(super) fn replica_replay_watermark(&self) -> RedDBResult<Option<ReplicaReplayWatermark>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(Value::Text(saved)) = store.try_get_config("replication.replayed_wal")? else {
            return Ok(None);
        };
        if saved.is_empty() {
            return Ok(None);
        }
        let applied: ReplicaReplayWatermark = ::serde_json::from_str(&saved).map_err(|err| {
            RedDBError::Internal(format!("invalid replica replay watermark: {err}"))
        })?;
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
    ) -> RedDBResult<JsonValue> {
        let replayed_wal = applied
            .map(|a| ::serde_json::to_string(&a).map_err(|e| RedDBError::Internal(e.to_string())))
            .transpose()?
            .unwrap_or_default();
        let mut cursor = crate::json!({
            "last_applied_lsn": lsn,
            "replayed_wal": replayed_wal,
            "last_seen_primary_lsn": primary_lsn,
            "updated_at_unix_ms": replica_health_updated_at_unix_ms(),
        });
        if let Some(oldest) = oldest_available_lsn {
            cursor["last_seen_oldest_lsn"] = crate::json!(oldest);
        }
        Ok(cursor)
    }
    pub(crate) fn resolve_replica_id(&self) -> String {
        let configured = self.config_string("replication.replica_id", "");
        if !configured.is_empty() {
            return configured;
        }
        let generated = crate::crypto::uuid::Uuid::new_v4().to_string();
        self.inner
            .db
            .snapshot()
            .store()
            .set_config_tree("replication", &crate::json!({ "replica_id": generated }));
        generated
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn state_after_failed_switch(
        &self,
        copies: &mut UnusableCopies,
        poll_ms: u64,
    ) -> (&'static str, Duration) {
        if self.db().options().data_path.as_ref().is_some_and(|path| {
            reddb_file::layout::rebootstrap_ready_marker_path(path).exists()
                && reddb_file::layout::rebootstrap_pending_path(path).exists()
        }) {
            ("rebootstrap_ready", Duration::from_millis(poll_ms.max(250)))
        } else {
            (
                "rebootstrap_error",
                copies.next_wait(WAIT_AFTER_A_BAD_COPY, Duration::from_secs(60 * 60)),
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
        let catchup_mode = catchup_mode.map_or("", reddb_file::ReplicaCatchupMode::as_str);
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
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
        if let Some(lsn) = primary_lsn {
            health["last_seen_primary_lsn"] = crate::json!(lsn);
        }
        if let Some(lsn) = oldest_available_lsn {
            health["last_seen_oldest_lsn"] = crate::json!(lsn);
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
            .publish(watermark.map(|wm| LsnWatermark {
                term: wm.term,
                first_lsn: wm.first_lsn,
                last_lsn: wm.last_lsn,
            }));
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
        let enter_rejoining = |lsn: u64| {
            self.inner.db.snapshot().store().set_config_tree(
                "replication",
                &crate::json!({ "state": "rejoining", "last_applied_lsn": lsn }),
            );
            ReplicaRejoinStartup::Continue {
                since_lsn: lsn,
                force_reclone: false,
            }
        };
        match self.config_string("replication.state", "").as_str() {
            "rejoin_follow_wal" => {
                enter_rejoining(self.config_u64("replication.rejoin_start_lsn", since_lsn))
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
                    return enter_rejoining(rewind_to_lsn);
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
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn can_combine_publications(&self) -> bool {
        let store = self.inner.db.snapshot().store();
        store.config().embedded_wal_path.is_some() || store.wal_lane_count() > 0
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn spawn_relay_materializer(
        &self,
        relay_files: &mut tokio::task::JoinSet<()>,
        replica_id: &str,
        applied_lsn: u64,
        retry_poll_ms: Option<u64>,
    ) {
        let (runtime, id) = (self.clone(), replica_id.to_string());
        relay_files.spawn(async move {
            loop {
                let (rt, rid) = (runtime.clone(), id.clone());
                let res =
                    tokio::task::spawn_blocking(move || rt.materialize_pending_replica_relay(&rid))
                        .await;
                let Some(retry_ms) = retry_poll_ms else {
                    break;
                };
                match res.expect("invariant: replica relay file write must complete") {
                    Ok(()) => break,
                    Err(error) => {
                        tracing::warn!(%error, applied_lsn, "retrying replica relay file")
                    }
                }
                tokio::time::sleep(Duration::from_millis(retry_ms)).await;
            }
        });
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[allow(clippy::too_many_arguments)]
    fn publish_sync_relay_progress(
        &self,
        replica_id: &str,
        relay_records: &[(u64, &[u8])],
        lsn: u64,
        watermark: Option<ReplicaReplayWatermark>,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
        actions: DeferredStoreWalActions,
        progress_publication: &mut Option<bool>,
        relay_deferral: &mut RelayDeferral,
    ) -> RedDBResult<()> {
        let result = Self::replica_cursor_config(lsn, watermark, primary_lsn, oldest_available_lsn)
            .and_then(|cursor| {
                self.record_replica_relay_batch_with_cursor(
                    replica_id,
                    relay_records,
                    lsn,
                    Some(&cursor),
                    actions,
                    true,
                )
            });
        *progress_publication = Some(result.is_ok());
        result.map(|d| *relay_deferral = d)
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[allow(clippy::too_many_arguments)]
    fn apply_chunk_sync<'a>(
        &self,
        replica_id: &str,
        records: &'a [WalStreamRecord],
        since_lsn: u64,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
        shared_applier: &parking_lot::Mutex<LogicalChangeApplier>,
        replayed_wal: &mut Option<ReplicaReplayWatermark>,
        refuse_record: &impl Fn(&str, &str, Option<u64>, Option<u64>),
    ) -> SyncChunkOutcome<'a> {
        let current_lsn = Some(primary_lsn);
        let mut batch_applied_lsn = None;
        let mut applied_relay_records: Vec<(u64, &'a [u8])> = Vec::new();
        let mut progress_publication = None;
        let mut relay_deferral = RelayDeferral::Synced;
        let mut sync_progress_error = None;
        let mut batch_fast_applied = false;
        let applier = shared_applier.lock();
        let mut replay_count = records.len();
        if !records.is_empty() {
            let changes: Vec<ChangeRecord> = records
                .iter()
                .map_while(|r| ChangeRecord::decode(&r.data).ok())
                .collect();
            if changes.len() == records.len() && changes.iter().all(is_plain_dml_change) {
                let range_authority = self.inner.write_gate.primary_replica_range_authority();
                let mut final_watermark = *replayed_wal;
                let mut last_lsn = since_lsn;
                let mut chunk_relay: Vec<(u64, &[u8])> = Vec::with_capacity(records.len());
                for (record, change) in records.iter().zip(changes.iter()) {
                    final_watermark =
                        Some(ReplicaReplayWatermark::including(final_watermark, change));
                    last_lsn = last_lsn.max(change.lsn);
                    chunk_relay.push((change.lsn, record.data.as_slice()));
                }
                let combine = last_lsn > since_lsn && self.can_combine_publications();
                let mut publish = |actions: DeferredStoreWalActions| {
                    self.publish_sync_relay_progress(
                        replica_id,
                        &chunk_relay,
                        last_lsn,
                        final_watermark,
                        primary_lsn,
                        oldest_available_lsn,
                        actions,
                        &mut progress_publication,
                        &mut relay_deferral,
                    )
                };
                let publisher =
                    combine.then_some(&mut publish as &mut ReplicaProgressPublisher<'_>);
                if applier
                    .apply_replica_batch_with_progress(
                        self.inner.db.snapshot().as_ref(),
                        &changes,
                        range_authority.as_ref(),
                        publisher,
                    )
                    .is_ok()
                {
                    for (record, change) in records.iter().zip(changes.iter()) {
                        sync_replicated_change_aux_state(self, change);
                        *replayed_wal =
                            Some(ReplicaReplayWatermark::including(*replayed_wal, change));
                        batch_applied_lsn = Some(since_lsn.max(change.lsn));
                        applied_relay_records.push((change.lsn, &record.data));
                    }
                    self.drop_own_sketch_rows(&changes);
                    batch_fast_applied = true;
                } else {
                    progress_publication = None;
                    relay_deferral = RelayDeferral::Synced;
                }
            } else {
                replay_count =
                    super::access_rules::metrics_replay_limit(&changes).unwrap_or(records.len());
            }
        }
        if !batch_fast_applied {
            for record in records.iter().take(replay_count) {
                let Ok(change) = ChangeRecord::decode(&record.data) else {
                    self.inner
                        .replica_apply_metrics
                        .record(ApplyErrorKind::Decode);
                    refuse_record(
                        "apply_error",
                        &format!("failed to decode logical WAL record at LSN {}", record.lsn),
                        current_lsn,
                        oldest_available_lsn,
                    );
                    break;
                };
                let range_authority = self.inner.write_gate.primary_replica_range_authority();
                let next_wm = ReplicaReplayWatermark::including(*replayed_wal, &change);
                let combine = records.len() == 1
                    && change.operation == ChangeOperation::Insert
                    && change.lsn > since_lsn
                    && self.can_combine_publications();
                let mut publish = |actions: DeferredStoreWalActions| {
                    self.publish_sync_relay_progress(
                        replica_id,
                        &[(change.lsn, record.data.as_slice())],
                        change.lsn,
                        Some(next_wm),
                        primary_lsn,
                        oldest_available_lsn,
                        actions,
                        &mut progress_publication,
                        &mut relay_deferral,
                    )
                };
                let publisher =
                    combine.then_some(&mut publish as &mut ReplicaProgressPublisher<'_>);
                match applier.apply_fenced_with_progress(
                    self.inner.db.snapshot().as_ref(),
                    &change,
                    ApplyMode::Replica,
                    range_authority.as_ref(),
                    publisher,
                ) {
                    Ok(ApplyOutcome::Applied) => {
                        sync_single_change_aux_state(self, &change);
                        self.drop_own_sketch_rows(std::slice::from_ref(&change));
                        self.invalidate_result_cache_for_table(&change.collection);
                        *replayed_wal = Some(next_wm);
                    }
                    Ok(ApplyOutcome::Idempotent | ApplyOutcome::Skipped) => {}
                    Err(err) if progress_publication == Some(false) => {
                        sync_progress_error = Some(err.to_string());
                        break;
                    }
                    Err(err) => {
                        self.inner.replica_apply_metrics.record(err.kind());
                        let kind = emit_apply_error_event(
                            &err,
                            since_lsn,
                            &change,
                            range_authority.as_ref(),
                        );
                        refuse_record(
                            kind,
                            &format!("replica apply rejected: {err}"),
                            current_lsn,
                            oldest_available_lsn,
                        );
                        break;
                    }
                }
                batch_applied_lsn = Some(since_lsn.max(change.lsn));
                applied_relay_records.push((change.lsn, &record.data));
            }
        }
        SyncChunkOutcome {
            batch_applied_lsn,
            applied_relay_records,
            progress_publication,
            relay_deferral,
            sync_progress_error,
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub(crate) fn run_replica_loop(
        &self,
        primary_addr: String,
        stopped: Arc<AtomicBool>,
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
        let opts = self.inner.db.snapshot().options().replication.clone();
        let (poll_ms, max_count) = (opts.poll_interval_ms, opts.max_batch_size);
        let request_auth = match ReplicaRequestAuth::from_env() {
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
        let (since_lsn, force_reclone) =
            match self.replica_rejoin_startup(self.config_u64("replication.last_applied_lsn", 0)) {
                ReplicaRejoinStartup::Continue {
                    since_lsn,
                    force_reclone,
                } => (since_lsn, force_reclone),
                ReplicaRejoinStartup::Blocked { state, message } => {
                    self.persist_replication_health(state, &message, None, None);
                    return;
                }
            };
        let token = self.config_string("replication.rebootstrap_snapshot_token", "");
        let installed_snapshot_token = (!token.is_empty()).then_some(token);
        let Ok(rt) = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("reddb-replica-io")
            .enable_all()
            .build()
        else {
            return;
        };
        rt.block_on(async move {
            let mut client = loop {
                let Some(res) = connect_cancellable(&endpoint, &stopped, &shutdown_notify).await
                else {
                    return;
                };
                match res {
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
                            Duration::from_millis(poll_ms.max(250)),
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
                let reclone = Some(reddb_file::ReplicaCatchupMode::Reclone);
                match self
                    .stage_primary_replica_rebootstrap_from_snapshot(&mut client, 4 * 1024 * 1024)
                    .await
                {
                    Ok(Some(lsn)) => self.persist_replication_health_with_catchup_mode(
                        "rebootstrap_ready",
                        &rebootstrap_ready_message(reddb_file::ReplicaCatchupMode::Reclone, lsn),
                        None,
                        None,
                        reclone,
                    ),
                    Ok(None) => self.persist_replication_health_with_catchup_mode(
                        "reclone_required",
                        "timeline rejoin requires reclone but no primary snapshot is available",
                        None,
                        None,
                        reclone,
                    ),
                    Err(err) => {
                        let (state, msg, _) = UnusableCopies::default().note(&err, poll_ms);
                        self.persist_replication_health_with_catchup_mode(
                            state, &msg, None, None, reclone,
                        );
                    }
                }
                return;
            }
            let replayed_wal_init = match self.replica_replay_watermark() {
                Ok(applied) => applied.filter(|a| a.last_lsn == since_lsn),
                Err(err) => {
                    self.persist_replication_health("cursor_error", &err.to_string(), None, None);
                    return;
                }
            };
            self.publish_replica_watermark(replayed_wal_init);
            let starting_term = replayed_wal_init
                .map_or(crate::replication::DEFAULT_REPLICATION_TERM, |a| a.term)
                .max(self.current_replication_term());
            let (client_tx, client_rx) = tokio::sync::watch::channel(client.clone());
            tokio::spawn(self.clone().observe_volumes(
                client_rx,
                request_auth.clone(),
                replica_id.clone(),
                endpoint.clone(),
            ));
            let mut loop_state = ReplicaLoop {
                runtime: self.clone(),
                endpoint,
                pipeline: ReplicaPipeline::open(self, &replica_id, since_lsn),
                replica_id,
                request_auth,
                poll_ms,
                max_count,
                stopped,
                shutdown_notify,
                client,
                client_tx,
                since_lsn,
                installed_snapshot_token,
                shared_replayed_wal: Arc::new(parking_lot::Mutex::new(replayed_wal_init)),
                shared_applier: Arc::new(parking_lot::Mutex::new(
                    LogicalChangeApplier::with_watermark_and_term_store(
                        since_lsn,
                        starting_term,
                        self.shared_term_store(),
                        self.inner.replica_apply_metrics.clone(),
                    ),
                )),
                health_writer: ReplicaHealthWriter::start(self.clone()),
                saves: Arc::new(SavesOfReplica::default()),
                stream: WalStreamState::default(),
                unusable_copies: UnusableCopies::default(),
                pending_ack_lsn: (since_lsn > 0).then_some(since_lsn),
                relay_files: tokio::task::JoinSet::new(),
                has_buffered_relay: false,
            };
            loop_state.start_pipeline(false);
            loop_state.run().await;
        });
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
async fn connect_cancellable(
    endpoint: &str,
    stopped: &AtomicBool,
    shutdown_notify: &tokio::sync::Notify,
) -> Option<Result<GrpcClient, String>> {
    if stopped.load(AtomicOrdering::Acquire) {
        return None;
    }
    let notified = shutdown_notify.notified();
    if stopped.load(AtomicOrdering::Acquire) {
        return None;
    }
    tokio::select! {
        _ = notified => None,
        res = connect_replica_client(endpoint) => Some(res),
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
enum LoopStep {
    Proceed,
    Continue,
    Break,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct ReplicaLoop {
    runtime: RedDBRuntime,
    endpoint: String,
    replica_id: String,
    request_auth: ReplicaRequestAuth,
    poll_ms: u64,
    max_count: usize,
    stopped: Arc<AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    client: GrpcClient,
    client_tx: tokio::sync::watch::Sender<GrpcClient>,
    since_lsn: u64,
    installed_snapshot_token: Option<String>,
    shared_replayed_wal: Arc<parking_lot::Mutex<Option<ReplicaReplayWatermark>>>,
    shared_applier: Arc<parking_lot::Mutex<LogicalChangeApplier>>,
    health_writer: ReplicaHealthWriter,
    saves: Arc<SavesOfReplica>,
    pipeline: ReplicaPipeline,
    stream: WalStreamState,
    unusable_copies: UnusableCopies,
    pending_ack_lsn: Option<u64>,
    relay_files: tokio::task::JoinSet<()>,
    has_buffered_relay: bool,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl ReplicaLoop {
    fn poll_wait(&self) -> Duration {
        Duration::from_millis(self.poll_ms)
    }
    fn backoff_wait(&self) -> Duration {
        Duration::from_millis(self.poll_ms.max(250))
    }
    fn start_pipeline(&mut self, truncate: bool) {
        self.pipeline.start_workers(
            &self.runtime,
            &self.replica_id,
            &self.shared_applier,
            &self.shared_replayed_wal,
            &self.saves,
            &self.health_writer,
            self.since_lsn,
            truncate,
        );
    }
    fn persist_health_catchup(
        &self,
        state: &str,
        message: &str,
        primary_lsn: Option<u64>,
        oldest_lsn: Option<u64>,
        catchup: Option<reddb_file::ReplicaCatchupMode>,
    ) {
        self.health_writer.discard_pending();
        self.runtime.persist_replication_health_with_catchup_mode(
            state,
            message,
            primary_lsn,
            oldest_lsn,
            catchup,
        );
    }
    fn persist_health(
        &self,
        state: &str,
        message: &str,
        primary_lsn: Option<u64>,
        oldest_lsn: Option<u64>,
    ) {
        self.persist_health_catchup(state, message, primary_lsn, oldest_lsn, None);
    }
    fn refuse_record(
        &self,
        state: &str,
        message: &str,
        primary_lsn: Option<u64>,
        oldest_lsn: Option<u64>,
    ) {
        if self.runtime.config_string("replication.last_error", "") != message {
            tracing::error!(
                target: "reddb::replication::replica",
                state,
                error = message,
                "this replica cannot apply a record and has stopped following the primary"
            );
        }
        self.persist_health(state, message, primary_lsn, oldest_lsn);
    }
    async fn sleep(&self, dur: Duration) -> bool {
        cancellable_sleep(dur, &self.stopped, &self.shutdown_notify).await
    }
    async fn handle_rebootstrap(
        &mut self,
        chunk: &WalStreamChunk,
        current_lsn: Option<u64>,
        oldest_lsn: Option<u64>,
    ) -> bool {
        self.pipeline.drain_quiet().await;
        self.stream.reset_stream();
        let catchup = chunk
            .needs_rebootstrap
            .then(|| catchup_mode_from_wire(chunk.catchup.as_ref()));
        let reason = chunk.invalidation_reason.as_deref().unwrap_or("unknown");
        self.runtime.inner.db.begin_rebootstrap();
        let staged_lsn = if self.runtime.config_string("replication.state", "")
            == "rebootstrap_ready"
        {
            Some(
                self.runtime
                    .config_u64("replication.rebootstrap_checkpoint_lsn", 0),
            )
        } else if let Some(message) = self.unusable_copies.needs_update.clone() {
            self.persist_health("update_required", &message, current_lsn, oldest_lsn);
            return self.sleep(WAIT_FOR_AN_UPDATE).await;
        } else {
            let copying_msg = if chunk.needs_rebootstrap {
                format!("{COPYING_AGAIN} (replication slot invalidated: {reason})")
            } else {
                COPYING_AGAIN.to_string()
            };
            self.persist_health_catchup(
                "rebootstrap_required",
                &copying_msg,
                current_lsn,
                oldest_lsn,
                catchup,
            );
            match self
                .runtime
                .stage_primary_replica_rebootstrap_from_snapshot(&mut self.client, 4 * 1024 * 1024)
                .await
            {
                Ok(lsn) => lsn,
                Err(err) => {
                    self.stream.reset_for_reconnect(false);
                    let (state, msg, wait) = self.unusable_copies.note(&err, self.poll_ms);
                    self.persist_health_catchup(state, &msg, current_lsn, oldest_lsn, catchup);
                    return self.sleep(wait).await;
                }
            }
        };
        if let Some(checkpoint_lsn) = staged_lsn {
            self.health_writer.discard_pending();
            let rt_swap = self.runtime.clone();
            let swap = tokio::task::spawn_blocking(move || {
                rt_swap.complete_online_rebootstrap(checkpoint_lsn)
            })
            .await;
            match swap {
                Ok(Ok(outcome)) => {
                    self.unusable_copies = UnusableCopies::default();
                    self.pipeline.stop_workers(false).await;
                    self.since_lsn = outcome.checkpoint_lsn;
                    self.installed_snapshot_token = outcome.snapshot_token;
                    *self.shared_replayed_wal.lock() = None;
                    self.pending_ack_lsn = (self.since_lsn > 0).then_some(self.since_lsn);
                    *self.shared_applier.lock() =
                        LogicalChangeApplier::with_watermark_and_term_store(
                            self.since_lsn,
                            self.runtime.current_replication_term(),
                            self.runtime.shared_term_store(),
                            self.runtime.inner.replica_apply_metrics.clone(),
                        );
                    self.start_pipeline(true);
                    self.persist_health_catchup("healthy", "", current_lsn, oldest_lsn, catchup);
                    return true;
                }
                Ok(Err(err)) => {
                    tracing::warn!(
                        target: "reddb::replication::rebootstrap",
                        error = %err,
                        checkpoint_lsn,
                        "this replica cannot switch to its new copy yet and still shows old data"
                    );
                    let (state, wait) = self
                        .runtime
                        .state_after_failed_switch(&mut self.unusable_copies, self.poll_ms);
                    let msg = match catchup {
                        Some(cm) => format!(
                            "{} (online swap deferred: {err})",
                            rebootstrap_ready_message(cm, checkpoint_lsn)
                        ),
                        None => format!(
                            "basebackup staged at checkpoint_lsn={checkpoint_lsn}; online swap deferred: {err}"
                        ),
                    };
                    self.persist_health_catchup(state, &msg, current_lsn, oldest_lsn, catchup);
                    return self.sleep(wait).await;
                }
                Err(err) => {
                    let (state, wait) = self
                        .runtime
                        .state_after_failed_switch(&mut self.unusable_copies, self.poll_ms);
                    self.persist_health_catchup(
                        state,
                        &format!("online swap task failed: {err}"),
                        current_lsn,
                        oldest_lsn,
                        catchup,
                    );
                    return self.sleep(wait).await;
                }
            }
        }
        let fallback_msg = if chunk.needs_rebootstrap {
            format!("replication slot invalidated ({reason}); re-bootstrap required")
        } else {
            "replica is behind the oldest logical WAL available on primary; re-bootstrap required"
                .to_string()
        };
        self.persist_health_catchup(
            "rebootstrap_required",
            &fallback_msg,
            current_lsn,
            oldest_lsn,
            catchup,
        );
        self.sleep(self.backoff_wait()).await
    }
    async fn try_enqueue_wal_first(
        &mut self,
        records: &mut Vec<WalStreamRecord>,
        primary_lsn: u64,
        oldest_lsn: Option<u64>,
    ) -> LoopStep {
        let Some(ack_tx) = self
            .stream
            .active
            .as_ref()
            .and_then(|s| s.bidi_ack_tx.clone())
        else {
            return LoopStep::Proceed;
        };
        let (Some(sw), Some(pipelined)) = (
            self.pipeline.stage_worker.as_ref(),
            self.pipeline.applier.as_ref(),
        ) else {
            return LoopStep::Proceed;
        };
        if sw.has_error() {
            let drain_res = sw.drain().await;
            let _ = pipelined.drain().await;
            self.since_lsn = sw
                .shared_staged_lsn
                .load(AtomicOrdering::Acquire)
                .max(self.runtime.config_u64("replication.last_applied_lsn", 0));
            self.pipeline.inflight = false;
            self.stream.reset_stream();
            let err = drain_res
                .err()
                .unwrap_or_else(|| "replica stage WAL error".to_string());
            self.persist_health("relay_error", &err, Some(primary_lsn), oldest_lsn);
            return if self.sleep(self.poll_wait()).await {
                LoopStep::Continue
            } else {
                LoopStep::Break
            };
        }
        if pipelined.last_error.lock().is_some() {
            return LoopStep::Proceed;
        }
        let Some((decoded_changes, stage_terms, batch_max_lsn)) =
            validate_wal_first_batch(&self.runtime, records, self.since_lsn)
        else {
            return LoopStep::Proceed;
        };
        if let Some(res) = self.relay_files.join_next().await {
            res.expect("invariant: replica relay worker must complete");
        }
        let msg = StageWalMsg::Append(StageWalBatch {
            decoded_changes,
            raw_records: std::mem::take(records)
                .into_iter()
                .map(|r| (r.lsn, r.data))
                .collect(),
            stage_terms,
            batch_max_lsn,
            primary_lsn,
            oldest_available_lsn: oldest_lsn,
            ack_tx,
        });
        let enqueued = match sw.tx.try_send(msg) {
            Ok(()) => true,
            Err(TrySendError::Full(msg)) => {
                let tx_bg = sw.tx.clone();
                tokio::task::spawn_blocking(move || tx_bg.send(msg).is_ok())
                    .await
                    .unwrap_or(false)
            }
            Err(TrySendError::Disconnected(_)) => false,
        };
        if enqueued {
            self.since_lsn = batch_max_lsn;
            self.pipeline.inflight = true;
            return LoopStep::Continue;
        }
        self.stream.reset_stream();
        if self.sleep(self.poll_wait()).await {
            LoopStep::Continue
        } else {
            LoopStep::Break
        }
    }
    async fn drain_pipeline_before_sync(
        &mut self,
        current_lsn: Option<u64>,
        oldest_lsn: Option<u64>,
    ) -> LoopStep {
        let mut stage_err = None;
        if let Some(ref sw) = self.pipeline.stage_worker {
            match sw.drain().await {
                Ok(staged) => self.since_lsn = staged,
                Err(err) => {
                    stage_err = Some(err);
                    self.since_lsn = sw.shared_staged_lsn.load(AtomicOrdering::Acquire);
                }
            }
        }
        if let Some(ref pipelined) = self.pipeline.applier {
            match pipelined.drain().await {
                Ok(applied) => self.since_lsn = self.since_lsn.max(applied),
                Err(_) => {
                    self.since_lsn = self.runtime.config_u64("replication.last_applied_lsn", 0);
                    self.stream.reset_stream();
                    self.pipeline.inflight = false;
                    return LoopStep::Continue;
                }
            }
        }
        self.pipeline.inflight = false;
        if let Some(err) = stage_err {
            self.stream.reset_stream();
            self.persist_health("relay_error", &err, current_lsn, oldest_lsn);
            return if self.sleep(self.poll_wait()).await {
                LoopStep::Continue
            } else {
                LoopStep::Break
            };
        }
        LoopStep::Proceed
    }
    #[allow(clippy::too_many_arguments)]
    async fn acknowledge_and_prefetch(
        &mut self,
        applied_lsn: u64,
        advanced: bool,
        hold_relay_for_crash: bool,
        next_open: WalStreamOpen,
        routing_endpoints: &reddb_wire::routing::RoutingEndpoints,
        current_lsn: Option<u64>,
        oldest_lsn: Option<u64>,
    ) -> bool {
        let bidi_ack_tx = (!hold_relay_for_crash)
            .then(|| {
                self.stream
                    .active
                    .as_ref()
                    .and_then(|s| s.bidi_ack_tx.clone())
            })
            .flatten();
        let mut receive_client = self.client.clone();
        let buffered = self.stream.prefetched.take();
        let receive = async {
            if let Some(next) = buffered {
                return Ok(next);
            }
            Ok(pull_wal_chunk(
                &mut receive_client,
                &self.request_auth,
                &next_open,
                routing_endpoints,
                &mut self.stream,
            )
            .await)
        };
        let acknowledge = async {
            acknowledge_replica_cursor(
                &mut self.client,
                &self.request_auth,
                &self.runtime,
                &self.replica_id,
                applied_lsn,
                applied_lsn,
                bidi_ack_tx.as_ref(),
            )
            .await?;
            if hold_relay_for_crash {
                maybe_crash_replica_loop(REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY, applied_lsn);
            }
            if advanced {
                self.health_writer.publish();
            } else {
                self.health_writer.discard_pending();
                self.runtime
                    .persist_replication_health("healthy", "", current_lsn, oldest_lsn);
            }
            Ok::<(), tonic::Status>(())
        };
        let notified = self.shutdown_notify.notified();
        if self.stopped.load(AtomicOrdering::Acquire) {
            return false;
        }
        let joined = tokio::select! {
            _ = notified => return false,
            res = async { tokio::try_join!(biased; receive, acknowledge) } => res,
        };
        match joined {
            Ok((next, ())) => {
                self.pending_ack_lsn = None;
                self.stream.prefetched = Some(next);
                true
            }
            Err(_) => {
                self.stream.reset_for_reconnect(false);
                self.pending_ack_lsn = (self.since_lsn > 0).then_some(self.since_lsn);
                self.persist_health(
                    "ack_error",
                    "primary ack_replica_lsn request failed",
                    current_lsn,
                    oldest_lsn,
                );
                self.sleep(self.poll_wait()).await
            }
        }
    }
    async fn run(mut self) {
        macro_rules! sleep_or_break {
            ($label:lifetime, $dur:expr) => {
                if !self.sleep($dur).await {
                    break $label;
                }
            };
        }
        'replay: loop {
            if self.stopped.load(AtomicOrdering::Acquire) {
                break 'replay;
            }
            if self.runtime.lacks_room_for_copy() {
                let rt = self.runtime.clone();
                if !matches!(
                    tokio::task::spawn_blocking(move || rt.check_room_for_copy()).await,
                    Ok(Ok(()))
                ) {
                    self.persist_health(
                        "disk_full",
                        "the disk is almost full; this replica goes on by itself when there is room",
                        None,
                        None,
                    );
                    sleep_or_break!('replay, self.backoff_wait());
                    continue 'replay;
                }
            }
            if self.stream.needs_reconnect {
                self.stream.reset_for_reconnect(true);
                let Some(res) =
                    connect_cancellable(&self.endpoint, &self.stopped, &self.shutdown_notify).await
                else {
                    break 'replay;
                };
                match res {
                    Ok(fresh_client) => {
                        self.client = fresh_client;
                        let _ = self.client_tx.send(self.client.clone());
                        self.stream.needs_reconnect = false;
                        self.pending_ack_lsn = (self.since_lsn > 0).then_some(self.since_lsn);
                        tracing::info!(
                            target: "reddb::replication::replica",
                            endpoint = %self.endpoint,
                            since_lsn = self.since_lsn,
                            "reconnected replica gRPC client with fresh endpoint resolution"
                        );
                    }
                    Err(err) => {
                        self.persist_health(
                            "connecting",
                            &format!("waiting for primary reconnect: {err}"),
                            None,
                            None,
                        );
                        sleep_or_break!('replay, self.backoff_wait());
                        continue 'replay;
                    }
                }
            }
            let open = WalStreamOpen {
                since_lsn: self.since_lsn,
                max_count: self.max_count,
                replica_id: Some(self.replica_id.clone()),
                installed_snapshot_token: self.installed_snapshot_token.clone(),
                term: self.runtime.current_replication_term(),
                await_data: self.stream.await_data && self.pending_ack_lsn.is_none(),
                await_timeout_ms: 30_000,
            };
            let routing_endpoints = self.runtime.routing_endpoints();
            let pull_result = match self.stream.prefetched.take() {
                Some(result) => result,
                None => {
                    let notified = self.shutdown_notify.notified();
                    if self.stopped.load(AtomicOrdering::Acquire) {
                        break 'replay;
                    }
                    tokio::select! {
                        _ = notified => break 'replay,
                        res = pull_wal_chunk(
                            &mut self.client,
                            &self.request_auth,
                            &open,
                            &routing_endpoints,
                            &mut self.stream,
                        ) => res,
                    }
                }
            };
            let (mut chunk, mut endpoints) = match pull_result {
                Ok(v) => v,
                Err(error) => {
                    self.pipeline
                        .drain_for_error(&self.runtime, &mut self.since_lsn)
                        .await;
                    self.stream.reset_for_reconnect(true);
                    self.pending_ack_lsn = (self.since_lsn > 0).then_some(self.since_lsn);
                    tracing::warn!(
                        target: "reddb::replication::replica",
                        endpoint = %self.endpoint,
                        since_lsn = self.since_lsn,
                        error = %error,
                        "primary WAL stream request failed"
                    );
                    self.persist_health(
                        "connecting",
                        &format!("primary WAL stream request failed: {error}"),
                        None,
                        None,
                    );
                    sleep_or_break!('replay, self.backoff_wait());
                    continue 'replay;
                }
            };
            self.stream.await_data = true;
            if !chunk.needs_rebootstrap && !chunk.records.is_empty() {
                #[cfg(test)]
                wait_if_held(&self.endpoint).await;
                coalesce_buffered_stream_chunks(
                    &mut chunk,
                    &mut endpoints,
                    &mut self.stream,
                    self.max_count,
                )
                .await;
            }
            self.runtime.cache_routing_primary_endpoints(endpoints);
            let primary_lsn = chunk
                .records
                .last()
                .map_or(chunk.current_lsn, |r| chunk.current_lsn.max(r.lsn));
            let current_lsn = Some(primary_lsn);
            let oldest_lsn = chunk.oldest_available_lsn;
            if !chunk.needs_rebootstrap && self.installed_snapshot_token.is_some() {
                if let Err(error) = self
                    .runtime
                    .inner
                    .db
                    .snapshot()
                    .store()
                    .try_set_config_tree(
                        "replication",
                        &crate::json!({ "rebootstrap_snapshot_token": "" }),
                    )
                {
                    self.stream.reset_stream();
                    self.persist_health(
                        "cursor_error",
                        &format!("failed to retire installed snapshot proof: {error}"),
                        current_lsn,
                        oldest_lsn,
                    );
                    sleep_or_break!('replay, self.poll_wait());
                    continue;
                }
                self.installed_snapshot_token = None;
            }
            let behind_oldest = self.since_lsn > 0
                && oldest_lsn.is_some_and(|oldest| oldest > self.since_lsn.saturating_add(1));
            if chunk.needs_rebootstrap || behind_oldest {
                if !self
                    .handle_rebootstrap(&chunk, current_lsn, oldest_lsn)
                    .await
                {
                    break 'replay;
                }
                continue;
            }
            if let Some(applied_lsn) = self.pending_ack_lsn {
                if applied_lsn > primary_lsn {
                    self.stream.active = None;
                    self.persist_health(
                        "rejoin_primary_behind",
                        &format!(
                            "local durable cursor {applied_lsn} is ahead of primary head {primary_lsn}"
                        ),
                        current_lsn,
                        oldest_lsn,
                    );
                    sleep_or_break!('replay, self.backoff_wait());
                    continue;
                }
                if acknowledge_replica_cursor(
                    &mut self.client,
                    &self.request_auth,
                    &self.runtime,
                    &self.replica_id,
                    applied_lsn,
                    applied_lsn,
                    None,
                )
                .await
                .is_err()
                {
                    self.stream.reset_for_reconnect(false);
                    self.persist_health(
                        "ack_error",
                        "primary ack_replica_lsn request failed",
                        current_lsn,
                        oldest_lsn,
                    );
                    sleep_or_break!('replay, self.poll_wait());
                    continue;
                }
                self.pending_ack_lsn = None;
            }
            if !chunk.records.is_empty() {
                match self
                    .try_enqueue_wal_first(&mut chunk.records, primary_lsn, oldest_lsn)
                    .await
                {
                    LoopStep::Proceed => {}
                    LoopStep::Continue => continue 'replay,
                    LoopStep::Break => break 'replay,
                }
            }
            if self.pipeline.inflight {
                match self
                    .drain_pipeline_before_sync(current_lsn, oldest_lsn)
                    .await
                {
                    LoopStep::Proceed => {}
                    LoopStep::Continue => continue 'replay,
                    LoopStep::Break => break 'replay,
                }
            }
            if !chunk.records.is_empty() {
                if let Some(res) = self.relay_files.join_next().await {
                    res.expect("invariant: replica relay worker must complete");
                }
                let (runtime, saves) = (self.runtime.clone(), Arc::clone(&self.saves));
                let _ = tokio::task::spawn_blocking(move || saves.before_changes(&runtime)).await;
            }
            let mut replayed_wal = *self.shared_replayed_wal.lock();
            let outcome = self.runtime.apply_chunk_sync(
                &self.replica_id,
                &chunk.records,
                self.since_lsn,
                primary_lsn,
                oldest_lsn,
                &self.shared_applier,
                &mut replayed_wal,
                &|s, m, p, o| self.refuse_record(s, m, p, o),
            );
            *self.shared_replayed_wal.lock() = replayed_wal;
            if let Some(err) = outcome.sync_progress_error {
                self.stream.reset_stream();
                self.persist_health(
                    "relay_error",
                    &format!("failed to persist replica replay progress: {err}"),
                    current_lsn,
                    oldest_lsn,
                );
                sleep_or_break!('replay, self.poll_wait());
                continue 'replay;
            }
            let rejected = outcome.applied_relay_records.len() != chunk.records.len();
            if rejected {
                self.stream.reset_stream();
                if outcome.batch_applied_lsn.is_none() {
                    sleep_or_break!('replay, self.backoff_wait());
                    continue 'replay;
                }
            }
            if let Some(applied_lsn) = outcome.batch_applied_lsn {
                let advanced = applied_lsn > self.since_lsn;
                let persisted = if outcome.progress_publication == Some(true) {
                    Ok(())
                } else {
                    let cursor = advanced
                        .then(|| {
                            RedDBRuntime::replica_cursor_config(
                                applied_lsn,
                                replayed_wal.filter(|a| a.last_lsn == applied_lsn),
                                primary_lsn,
                                oldest_lsn,
                            )
                        })
                        .transpose();
                    cursor
                        .and_then(|cursor| {
                            self.runtime.record_replica_relay_batch_with_cursor(
                                &self.replica_id,
                                &outcome.applied_relay_records,
                                applied_lsn,
                                cursor.as_ref(),
                                DeferredStoreWalActions::default(),
                                false,
                            )
                        })
                        .map(|_| ())
                };
                if let Err(err) = persisted {
                    self.stream.reset_stream();
                    self.persist_health(
                        "relay_error",
                        &format!("failed to persist replica replay progress: {err}"),
                        current_lsn,
                        oldest_lsn,
                    );
                    sleep_or_break!('replay, self.poll_wait());
                } else {
                    self.since_lsn = applied_lsn;
                    if let Some(ref pipelined) = self.pipeline.applier {
                        pipelined
                            .shared_applied_lsn
                            .fetch_max(applied_lsn, AtomicOrdering::AcqRel);
                    }
                    if advanced {
                        self.runtime.publish_replica_watermark(
                            replayed_wal.filter(|a| a.last_lsn == applied_lsn),
                        );
                    }
                    self.pending_ack_lsn = Some(applied_lsn);
                    maybe_crash_replica_loop(REPLICA_LOOP_AFTER_CURSOR_BEFORE_ACK, applied_lsn);
                    if rejected {
                        continue 'replay;
                    }
                    let deferred_relay = matches!(outcome.relay_deferral, RelayDeferral::SealReady);
                    self.has_buffered_relay =
                        matches!(outcome.relay_deferral, RelayDeferral::Buffered);
                    let hold_relay_for_crash = deferred_relay
                        && replica_loop_crash_matches(
                            REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY,
                            applied_lsn,
                        );
                    if deferred_relay && !hold_relay_for_crash {
                        assert!(self.relay_files.is_empty());
                        self.runtime.spawn_relay_materializer(
                            &mut self.relay_files,
                            &self.replica_id,
                            applied_lsn,
                            Some(self.poll_ms.max(250)),
                        );
                    }
                    let next_open = WalStreamOpen {
                        since_lsn: self.since_lsn,
                        installed_snapshot_token: self.installed_snapshot_token.clone(),
                        term: self.runtime.current_replication_term(),
                        await_data: true,
                        ..open
                    };
                    if !self
                        .acknowledge_and_prefetch(
                            applied_lsn,
                            advanced,
                            hold_relay_for_crash,
                            next_open,
                            &routing_endpoints,
                            current_lsn,
                            oldest_lsn,
                        )
                        .await
                    {
                        break 'replay;
                    }
                }
                continue;
            }
            if self.has_buffered_relay && self.relay_files.is_empty() {
                self.has_buffered_relay = false;
                self.runtime.spawn_relay_materializer(
                    &mut self.relay_files,
                    &self.replica_id,
                    0,
                    None,
                );
            }
            self.persist_health("healthy", "", current_lsn, oldest_lsn);
        }
        self.pipeline.stop_workers(true).await;
        while self.relay_files.join_next().await.is_some() {}
        if self.has_buffered_relay {
            let (runtime, id) = (self.runtime.clone(), self.replica_id.clone());
            let _ =
                tokio::task::spawn_blocking(move || runtime.materialize_pending_replica_relay(&id))
                    .await;
        }
        self.health_writer.shutdown().await;
    }
}
