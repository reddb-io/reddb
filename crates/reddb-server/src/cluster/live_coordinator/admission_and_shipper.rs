#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Fail-fast admission fencing after lost lease and bounded mirror shipper
//! backpressure with RAII inflight byte budgets.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc::error::TrySendError;

use super::{LiveClusterCoordinator, MergedFrame, MirrorShipItem, CLUSTER_RPC_TIMEOUT_MS};
use crate::api::RedDBResult;
use crate::replication::mirror_shipper::{InflightByteBudget, InflightPermit, MirrorShipperConfig};

/// Default admission wait cap (in milliseconds) after an already-admitted node
/// loses its quorum lease so fenced ex-owners fail fast instead of stalling
/// client requests for the full `CLUSTER_RPC_TIMEOUT_MS` boot grace window.
pub(super) const LOST_LEASE_FAIL_FAST_MS: u64 = 150;
pub(super) const LOST_LEASE_FAIL_FAST_MIN_MS: u64 = 25;
pub(super) const LOST_LEASE_FAIL_FAST_MAX_MS: u64 = 2_000;
pub(super) const ENV_LOST_LEASE_FAIL_FAST_MS: &str = "REDDB_CLUSTER_LOST_LEASE_FAIL_FAST_MS";

const DRAIN_PASS_RECORD_BUDGET_MULTIPLIER: u32 = 4;
const BUDGET_FRAME_MULTIPLIER: usize = 16;
const MIN_BUDGET_FRAMES: usize = 64;
const MAX_RESPAWN_ATTEMPTS: usize = 2;

const _: () = assert!(LOST_LEASE_FAIL_FAST_MIN_MS > 0);
const _: () = assert!(LOST_LEASE_FAIL_FAST_MS >= LOST_LEASE_FAIL_FAST_MIN_MS);
const _: () = assert!(LOST_LEASE_FAIL_FAST_MS <= LOST_LEASE_FAIL_FAST_MAX_MS);
const _: () = assert!(DRAIN_PASS_RECORD_BUDGET_MULTIPLIER >= 1);
const _: () = assert!(BUDGET_FRAME_MULTIPLIER >= 1);
const _: () = assert!(MIN_BUDGET_FRAMES >= 1);
const _: () = assert!(MAX_RESPAWN_ATTEMPTS >= 1);

pub(super) fn lost_lease_fail_fast_ms_from_lookup(lookup: impl Fn(&str) -> Option<String>) -> u64 {
    lookup(ENV_LOST_LEASE_FAIL_FAST_MS)
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map_or(LOST_LEASE_FAIL_FAST_MS, |parsed| {
            parsed.clamp(LOST_LEASE_FAIL_FAST_MIN_MS, LOST_LEASE_FAIL_FAST_MAX_MS)
        })
}

pub(super) fn lost_lease_fail_fast_ms() -> u64 {
    lost_lease_fail_fast_ms_from_lookup(|key| std::env::var(key).ok())
}

/// Computes the effective admission deadline for a client operation.
///
/// - Before first admission (`ever_admitted == false`): preserves `requested_deadline`
///   unchanged so boot-time elections keep the full `CLUSTER_RPC_TIMEOUT_MS` grace window.
/// - After first admission (`ever_admitted == true`): caps `requested_deadline` to
///   `now + clamped(fail_fast_ms)` so nodes that lost their lease fail fast with
///   `CLUSTER_NOT_READY` (HTTP 503).
pub(super) fn effective_admission_deadline(
    requested_deadline: Option<Instant>,
    ever_admitted: bool,
    now: Instant,
    fail_fast_ms: u64,
) -> Option<Instant> {
    let requested = requested_deadline?;
    if !ever_admitted {
        return Some(requested);
    }
    let clamped_ms = fail_fast_ms.clamp(LOST_LEASE_FAIL_FAST_MIN_MS, LOST_LEASE_FAIL_FAST_MAX_MS);
    let fail_fast_deadline = now
        .checked_add(Duration::from_millis(clamped_ms))
        .unwrap_or(requested);
    let effective = requested.min(fail_fast_deadline);
    assert!(
        effective <= requested,
        "invariant: effective admission deadline must never exceed requested deadline"
    );
    Some(effective)
}

/// Point-in-time backpressure telemetry for the bounded mirror shipper.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MirrorShipperBackpressureSnapshot {
    pub inflight_bytes: usize,
    pub max_inflight_bytes: usize,
    pub backpressure_waits_total: u64,
    pub queue_capacity: usize,
}

/// Coordinator-wide bounded queue capacity and RAII inflight byte-budget tracker.
///
/// Performance sketch: per-peer bounded `mpsc::channel(queue_capacity)` (default 16,384
/// items) paired with a shared `InflightByteBudget` (default 32 MiB) caps worst-case
/// buffered mirror payloads in O(1) memory while adding one uncontended `try_acquire` +
/// `try_send` fast path per replicated write batch.
pub(super) struct MirrorShipperBackpressure {
    budget: InflightByteBudget,
    queue_capacity: usize,
    backpressure_waits_total: AtomicU64,
}

impl MirrorShipperBackpressure {
    pub(super) fn from_config(config: &MirrorShipperConfig) -> Self {
        let clamped = config.clamped();
        Self::new(clamped.queue_max_items, clamped.max_inflight_bytes)
    }

    pub(super) fn new(queue_capacity: usize, max_inflight_bytes: usize) -> Self {
        let queue_capacity = queue_capacity.max(1);
        let max_inflight_bytes = max_inflight_bytes.max(1);
        let max_frames = queue_capacity
            .saturating_mul(BUDGET_FRAME_MULTIPLIER)
            .max(MIN_BUDGET_FRAMES);
        assert!(
            queue_capacity >= 1,
            "invariant: mirror shipper queue capacity must be non-zero"
        );
        assert!(
            max_inflight_bytes >= 1,
            "invariant: mirror shipper inflight byte cap must be non-zero"
        );
        Self {
            budget: InflightByteBudget::new(max_frames, max_inflight_bytes),
            queue_capacity,
            backpressure_waits_total: AtomicU64::new(0),
        }
    }

    pub(super) fn queue_capacity(&self) -> usize {
        self.queue_capacity
    }

    pub(super) fn snapshot(&self) -> MirrorShipperBackpressureSnapshot {
        let metrics = self.budget.metrics();
        MirrorShipperBackpressureSnapshot {
            inflight_bytes: metrics.inflight_bytes,
            max_inflight_bytes: metrics.max_bytes,
            backpressure_waits_total: self.backpressure_waits_total.load(Ordering::Relaxed),
            queue_capacity: self.queue_capacity,
        }
    }

    pub(super) fn record_backpressure_wait(&self) {
        self.backpressure_waits_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn try_acquire_permit(&self, payload_bytes: usize) -> Option<InflightPermit> {
        self.budget.try_acquire(payload_bytes)
    }

    pub(super) async fn acquire_permit_async(
        &self,
        payload_bytes: usize,
        timeout: Duration,
    ) -> Result<InflightPermit, MirrorBackpressureError> {
        if let Some(permit) = self.budget.try_acquire(payload_bytes) {
            return Ok(permit);
        }
        self.record_backpressure_wait();
        self.acquire_permit_wait_async(payload_bytes, timeout).await
    }

    async fn acquire_permit_wait_async(
        &self,
        payload_bytes: usize,
        timeout: Duration,
    ) -> Result<InflightPermit, MirrorBackpressureError> {
        match tokio::time::timeout(timeout, self.budget.acquire(payload_bytes)).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(MirrorBackpressureError::BudgetClosed),
            Err(_) => Err(MirrorBackpressureError::BackpressureTimeout),
        }
    }
}

/// Envelope pairing a `MirrorShipItem` with its RAII inflight byte-budget permit.
///
/// Dropping this item — whether normally after delivery, on stream reset, on channel
/// close, or on shutdown — deterministically releases its charged bytes.
pub(super) struct BoundedMirrorShipItem {
    pub(super) item: MirrorShipItem,
    pub(super) permit: InflightPermit,
}

/// Coalesced mirror frame retaining the RAII byte-budget permits of all merged items.
pub(super) struct BoundedMergedFrame {
    pub(super) frame: MergedFrame,
    pub(super) permits: Vec<InflightPermit>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MirrorBackpressureError {
    BudgetClosed,
    BackpressureTimeout,
}

pub(super) enum MirrorEnqueueError {
    ChannelClosed(BoundedMirrorShipItem),
    BackpressureTimeout,
}

impl std::fmt::Debug for MirrorEnqueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChannelClosed(_) => f.write_str("MirrorEnqueueError::ChannelClosed(..)"),
            Self::BackpressureTimeout => f.write_str("MirrorEnqueueError::BackpressureTimeout"),
        }
    }
}

fn run_blocking_with_handle<F, T>(handle: &tokio::runtime::Handle, fut: F) -> Option<T>
where
    F: Future<Output = T>,
{
    match tokio::runtime::Handle::try_current() {
        Err(_) => Some(handle.block_on(fut)),
        Ok(current)
            if matches!(
                current.runtime_flavor(),
                tokio::runtime::RuntimeFlavor::MultiThread
            ) =>
        {
            Some(tokio::task::block_in_place(|| handle.block_on(fut)))
        }
        Ok(current) if current.id() != handle.id() => Some(handle.block_on(fut)),
        Ok(_) => None,
    }
}

pub(super) fn acquire_permit_blocking(
    handle: &tokio::runtime::Handle,
    backpressure: &MirrorShipperBackpressure,
    payload_bytes: usize,
    timeout: Duration,
) -> Result<InflightPermit, MirrorBackpressureError> {
    if let Some(permit) = backpressure.try_acquire_permit(payload_bytes) {
        return Ok(permit);
    }
    backpressure.record_backpressure_wait();
    run_blocking_with_handle(
        handle,
        backpressure.acquire_permit_wait_async(payload_bytes, timeout),
    )
    .unwrap_or(Err(MirrorBackpressureError::BackpressureTimeout))
}

pub(super) async fn send_bounded_item_async(
    tx: &tokio::sync::mpsc::Sender<BoundedMirrorShipItem>,
    item: BoundedMirrorShipItem,
    backpressure: &MirrorShipperBackpressure,
    timeout: Duration,
) -> Result<(), MirrorEnqueueError> {
    match tx.try_send(item) {
        Ok(()) => Ok(()),
        Err(TrySendError::Closed(recovered)) => Err(MirrorEnqueueError::ChannelClosed(recovered)),
        Err(TrySendError::Full(pending)) => {
            backpressure.record_backpressure_wait();
            match tokio::time::timeout(timeout, tx.send(pending)).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(send_err)) => Err(MirrorEnqueueError::ChannelClosed(send_err.0)),
                Err(_) => Err(MirrorEnqueueError::BackpressureTimeout),
            }
        }
    }
}

pub(super) fn send_bounded_item_blocking(
    tx: &tokio::sync::mpsc::Sender<BoundedMirrorShipItem>,
    item: BoundedMirrorShipItem,
    handle: &tokio::runtime::Handle,
    backpressure: &MirrorShipperBackpressure,
    timeout: Duration,
) -> Result<(), MirrorEnqueueError> {
    match tx.try_send(item) {
        Ok(()) => Ok(()),
        Err(TrySendError::Closed(recovered)) => Err(MirrorEnqueueError::ChannelClosed(recovered)),
        Err(TrySendError::Full(pending)) => {
            backpressure.record_backpressure_wait();
            run_blocking_with_handle(handle, async {
                match tokio::time::timeout(timeout, tx.send(pending)).await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(send_err)) => Err(MirrorEnqueueError::ChannelClosed(send_err.0)),
                    Err(_) => Err(MirrorEnqueueError::BackpressureTimeout),
                }
            })
            .unwrap_or(Err(MirrorEnqueueError::BackpressureTimeout))
        }
    }
}

/// Coalesces non-adjacent `BoundedMirrorShipItem`s sharing `(collection, range_id, term, epoch)`
/// in strict per-range FIFO order while preserving every item's RAII byte-budget permit.
pub(super) fn drain_and_merge_bounded_mirror_items(
    first: BoundedMirrorShipItem,
    rx: &mut tokio::sync::mpsc::Receiver<BoundedMirrorShipItem>,
) -> Vec<BoundedMergedFrame> {
    let config = MirrorShipperConfig::default();
    let max_records_per_frame = u32::try_from(config.coalesce_max_records)
        .unwrap_or(u32::MAX)
        .max(1);
    drain_and_merge_bounded_mirror_items_with_limits(
        first,
        rx,
        config.coalesce_max_items.max(1),
        max_records_per_frame,
    )
}

pub(super) fn drain_and_merge_bounded_mirror_items_with_limits(
    first: BoundedMirrorShipItem,
    rx: &mut tokio::sync::mpsc::Receiver<BoundedMirrorShipItem>,
    max_items: usize,
    max_records_per_frame: u32,
) -> Vec<BoundedMergedFrame> {
    let item_limit = max_items.max(1);
    let record_cap = max_records_per_frame.max(1);
    let pass_record_budget = record_cap.saturating_mul(DRAIN_PASS_RECORD_BUDGET_MULTIPLIER);
    let mut merged: Vec<BoundedMergedFrame> = Vec::with_capacity(4);
    let mut active_by_range: HashMap<(String, u64), usize> = HashMap::with_capacity(4);

    let mut push_item = |wrapped: BoundedMirrorShipItem| {
        let BoundedMirrorShipItem { item, permit } = wrapped;
        let range_key = (item.collection.clone(), item.range_id);
        if let Some(&idx) = active_by_range.get(&range_key) {
            let entry = &mut merged[idx];
            let batch = &mut entry.frame;
            let same_generation =
                batch.term == item.term && batch.ownership_epoch == item.ownership_epoch;
            if let Some(next_records) = batch
                .total_records
                .checked_add(item.record_count)
                .filter(|&next| same_generation && next <= record_cap)
            {
                batch.total_records = next_records;
                batch.expected_peers = batch.expected_peers.min(item.expected_peers);
                batch.known_committed_lsn = batch.known_committed_lsn.max(item.known_committed_lsn);
                batch.fragments.push(item.encoded_fragments);
                if let Some(tx) = item.ack_tx {
                    batch.waiters.push(tx);
                }
                entry.permits.push(permit);
                return;
            }
        }
        let new_idx = merged.len();
        active_by_range.insert(range_key, new_idx);
        let mut waiters = Vec::with_capacity(4);
        if let Some(tx) = item.ack_tx {
            waiters.push(tx);
        }
        merged.push(BoundedMergedFrame {
            frame: MergedFrame {
                collection: item.collection,
                range_id: item.range_id,
                term: item.term,
                ownership_epoch: item.ownership_epoch,
                epoch_start: item.epoch_start,
                known_committed_lsn: item.known_committed_lsn,
                total_records: item.record_count,
                expected_peers: item.expected_peers,
                fragments: vec![item.encoded_fragments],
                waiters,
            },
            permits: vec![permit],
        });
    };

    let mut total_items = 1usize;
    let mut total_records = first.item.record_count;
    push_item(first);
    while total_items < item_limit && total_records < pass_record_budget {
        match rx.try_recv() {
            Ok(next) => {
                total_items = total_items.saturating_add(1);
                total_records = total_records.saturating_add(next.item.record_count);
                push_item(next);
            }
            Err(_) => break,
        }
    }

    assert!(
        !merged.is_empty(),
        "invariant: bounded drain_and_merge must emit at least one frame"
    );
    assert_eq!(
        merged
            .iter()
            .map(|entry| entry.frame.fragments.len())
            .sum::<usize>(),
        total_items,
        "invariant: every drained MirrorShipItem must appear in exactly one merged frame"
    );
    assert_eq!(
        merged
            .iter()
            .map(|entry| entry.permits.len())
            .sum::<usize>(),
        total_items,
        "invariant: every drained MirrorShipItem must retain its RAII byte-budget permit"
    );
    merged
}

impl LiveClusterCoordinator {
    /// Returns `true` when this node is running, holds a valid cluster quorum lease,
    /// and is admitted in the membership catalog. Once observed, marks `ever_admitted`.
    pub(crate) fn is_admitted_and_leased(&self) -> bool {
        let active = !self.supervisor.is_stopped()
            && self.supervisor.has_valid_cluster_lease()
            && self.peers.read().contains_key(&self.config.node_id);
        if active {
            self.ever_admitted.store(true, Ordering::Release);
        }
        active
    }

    /// Returns whether this coordinator has ever been admitted with a valid quorum lease.
    pub fn ever_admitted(&self) -> bool {
        self.ever_admitted.load(Ordering::Acquire)
    }

    /// Waits for cluster admission, capping the deadline to `LOST_LEASE_FAIL_FAST_MS`
    /// once the node has previously been admitted and leased.
    pub(super) fn wait_for_admission_bounded(
        &self,
        requested_deadline: Option<Instant>,
    ) -> RedDBResult<()> {
        if self.is_admitted_and_leased() {
            return Ok(());
        }
        let effective = effective_admission_deadline(
            requested_deadline,
            self.ever_admitted.load(Ordering::Acquire),
            Instant::now(),
            lost_lease_fail_fast_ms(),
        );
        let result = self.wait_for_admission(effective);
        if result.is_ok() {
            let _ = self.is_admitted_and_leased();
        }
        result
    }

    /// Point-in-time snapshot of bounded mirror shipper backpressure counters.
    pub fn mirror_shipper_backpressure_snapshot(&self) -> MirrorShipperBackpressureSnapshot {
        self.mirror_shipper_backpressure.snapshot()
    }

    pub(super) fn enqueue_mirror_batch_bounded(
        &self,
        peer_addr: &str,
        item: MirrorShipItem,
    ) -> bool {
        let Some(handle) = self.tokio_handle.get() else {
            return false;
        };
        let payload_bytes = item.encoded_fragments.len();
        let send_timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let Ok(permit) = acquire_permit_blocking(
            handle,
            &self.mirror_shipper_backpressure,
            payload_bytes,
            send_timeout,
        ) else {
            return false;
        };
        let wrapped = BoundedMirrorShipItem { item, permit };
        let existing_tx = self.mirror_shippers.read().get(peer_addr).cloned();
        let recovered = if let Some(tx) = existing_tx {
            match send_bounded_item_blocking(
                &tx,
                wrapped,
                handle,
                &self.mirror_shipper_backpressure,
                send_timeout,
            ) {
                Ok(()) => return true,
                Err(MirrorEnqueueError::BackpressureTimeout) => return false,
                Err(MirrorEnqueueError::ChannelClosed(pending)) => pending,
            }
        } else {
            wrapped
        };
        self.respawn_and_enqueue_mirror_item(handle, peer_addr, recovered, send_timeout)
    }

    fn respawn_and_enqueue_mirror_item(
        &self,
        handle: &tokio::runtime::Handle,
        peer_addr: &str,
        mut pending: BoundedMirrorShipItem,
        send_timeout: Duration,
    ) -> bool {
        let key = peer_addr.to_string();
        let peer_node_id = self
            .node_id_for_grpc_addr(&key)
            .unwrap_or_else(|| key.clone());
        let queue_capacity = self.mirror_shipper_backpressure.queue_capacity();
        for _ in 0..MAX_RESPAWN_ATTEMPTS {
            let contended_tx = {
                let mut shippers = self.mirror_shippers.write();
                if let Some(tx) = shippers.get(&key) {
                    match tx.try_send(pending) {
                        Ok(()) => return true,
                        Err(TrySendError::Full(item)) => {
                            pending = item;
                            Some(tx.clone())
                        }
                        Err(TrySendError::Closed(item)) => {
                            shippers.remove(&key);
                            return self.spawn_fresh_shipper_channel(
                                &mut shippers,
                                handle,
                                key,
                                peer_node_id,
                                queue_capacity,
                                item,
                            );
                        }
                    }
                } else {
                    return self.spawn_fresh_shipper_channel(
                        &mut shippers,
                        handle,
                        key,
                        peer_node_id,
                        queue_capacity,
                        pending,
                    );
                }
            };
            if let Some(tx) = contended_tx {
                match send_bounded_item_blocking(
                    &tx,
                    pending,
                    handle,
                    &self.mirror_shipper_backpressure,
                    send_timeout,
                ) {
                    Ok(()) => return true,
                    Err(MirrorEnqueueError::BackpressureTimeout) => return false,
                    Err(MirrorEnqueueError::ChannelClosed(item)) => {
                        pending = item;
                    }
                }
            }
        }
        false
    }

    fn spawn_fresh_shipper_channel(
        &self,
        shippers: &mut HashMap<String, tokio::sync::mpsc::Sender<BoundedMirrorShipItem>>,
        handle: &tokio::runtime::Handle,
        key: String,
        peer_node_id: String,
        queue_capacity: usize,
        item: BoundedMirrorShipItem,
    ) -> bool {
        let (tx, rx) = tokio::sync::mpsc::channel(queue_capacity);
        if tx.try_send(item).is_err() {
            return false;
        }
        shippers.insert(key.clone(), tx);
        Self::spawn_peer_mirror_stream_task(
            handle,
            Arc::clone(&self.supervisor),
            Arc::clone(&self.mirror_frame_share_cache),
            Arc::clone(&self.range_watermarks),
            Arc::clone(&self.range_lsn_counters),
            Arc::clone(&self.owner_issued_lsns),
            key,
            peer_node_id,
            self.config.node_id.clone(),
            rx,
        );
        true
    }
}

#[cfg(test)]
mod tests {
    use reddb_grpc_proto::supervisor::SupervisorHeartbeatRequest;

    use super::*;
    use crate::api::RedDBError;
    use crate::cluster::live_coordinator::{
        ClusterConfig, ClusterPeerInfo, EpochStart, MirrorAckSender, MirrorShipOutcome,
        CLUSTER_NOT_READY,
    };
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
    use crate::replication::FailoverProfile;
    use crate::runtime::RedDBRuntime;

    fn make_test_ship_item(
        range_id: u64,
        payload_len: usize,
    ) -> (
        MirrorShipItem,
        tokio::sync::oneshot::Receiver<MirrorShipOutcome>,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let item = MirrorShipItem {
            collection: "orders".to_owned(),
            range_id,
            term: 1,
            ownership_epoch: 1,
            epoch_start: EpochStart {
                epoch: 1,
                first_lsn: 1,
                previous: 0,
            },
            known_committed_lsn: 1,
            record_count: 1,
            encoded_fragments: Arc::new(vec![0x42u8; payload_len]),
            expected_peers: 1,
            ack_tx: Some(MirrorAckSender::Simple(tx)),
        };
        (item, rx)
    }

    fn make_managed_node() -> (Arc<SupervisorNode>, Arc<LiveClusterCoordinator>) {
        let peers = vec![
            ClusterPeerInfo::data("a", "http://a:55055", "http://a:8080", ""),
            ClusterPeerInfo::data("b", "http://b:55055", "http://b:8080", ""),
            ClusterPeerInfo::data("c", "http://c:55055", "http://c:8080", ""),
        ];
        let sup_peers: Vec<_> = peers
            .iter()
            .map(ClusterPeerInfo::to_supervisor_peer)
            .collect();
        let runtime = RedDBRuntime::in_memory().expect("invariant: in-memory runtime");
        let mut sup_cfg = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:55055",
            sup_peers,
            FailoverProfile::AGGRESSIVE,
        );
        sup_cfg.mode = SupervisorMode::ShardedCluster;
        sup_cfg.self_fence_on_quorum_loss = true;
        let sup = SupervisorNode::new_data_with_inventory(
            runtime,
            sup_cfg,
            Some("inv-failfast-test".into()),
        );
        let cfg = ClusterConfig::new("cluster", "a", "http://a:55055", "http://a:8080", "", peers);
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        (sup, coord)
    }

    #[test]
    fn effective_admission_deadline_preserves_boot_grace_and_clamps_after_admission() {
        assert_eq!(
            lost_lease_fail_fast_ms_from_lookup(|_| None),
            LOST_LEASE_FAIL_FAST_MS
        );
        let low = HashMap::from([(ENV_LOST_LEASE_FAIL_FAST_MS, "5".to_owned())]);
        assert_eq!(
            lost_lease_fail_fast_ms_from_lookup(|k| low.get(k).cloned()),
            LOST_LEASE_FAIL_FAST_MIN_MS
        );
        let high = HashMap::from([(ENV_LOST_LEASE_FAIL_FAST_MS, "99999".to_owned())]);
        assert_eq!(
            lost_lease_fail_fast_ms_from_lookup(|k| high.get(k).cloned()),
            LOST_LEASE_FAIL_FAST_MAX_MS
        );
        let custom = HashMap::from([(ENV_LOST_LEASE_FAIL_FAST_MS, "320".to_owned())]);
        assert_eq!(
            lost_lease_fail_fast_ms_from_lookup(|k| custom.get(k).cloned()),
            320
        );
        let invalid = HashMap::from([(ENV_LOST_LEASE_FAIL_FAST_MS, "not-a-number".to_owned())]);
        assert_eq!(
            lost_lease_fail_fast_ms_from_lookup(|k| invalid.get(k).cloned()),
            LOST_LEASE_FAIL_FAST_MS
        );

        let now = Instant::now();
        let boot_deadline = now + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);

        // Before first admission, full 5000ms boot grace deadline is preserved.
        assert_eq!(
            effective_admission_deadline(Some(boot_deadline), false, now, LOST_LEASE_FAIL_FAST_MS),
            Some(boot_deadline)
        );
        // Once previously admitted, deadline clamps to LOST_LEASE_FAIL_FAST_MS (150ms).
        assert_eq!(
            effective_admission_deadline(Some(boot_deadline), true, now, LOST_LEASE_FAIL_FAST_MS),
            Some(now + Duration::from_millis(LOST_LEASE_FAIL_FAST_MS))
        );
        // Already-shorter deadlines are never extended.
        let short_deadline = now + Duration::from_millis(40);
        assert_eq!(
            effective_admission_deadline(Some(short_deadline), true, now, LOST_LEASE_FAIL_FAST_MS),
            Some(short_deadline)
        );
        // Absent deadline stays None (immediate rejection when not ready).
        assert_eq!(
            effective_admission_deadline(None, false, now, LOST_LEASE_FAIL_FAST_MS),
            None
        );
        assert_eq!(
            effective_admission_deadline(None, true, now, LOST_LEASE_FAIL_FAST_MS),
            None
        );
    }

    #[test]
    fn fail_fast_after_lost_lease_kill_rejects_fenced_node_within_budget() {
        let (sup, coord) = make_managed_node();
        assert!(!coord.ever_admitted());
        assert!(!coord.is_admitted_and_leased());
        assert!(!coord.ready_to_route());

        // Grant a short quorum lease from peer "b" so the node becomes admitted and leased.
        let hb_reply = sup.handle_heartbeat(SupervisorHeartbeatRequest {
            leader_id: "b".into(),
            term: 1,
            lease_duration_ms: 80,
            ..Default::default()
        });
        assert!(hb_reply.accepted);
        assert!(sup.has_valid_cluster_lease());

        let boot_deadline = Instant::now() + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        coord
            .wait_for_admission_bounded(Some(boot_deadline))
            .expect("admitted node with valid lease must pass admission");
        assert!(coord.ever_admitted());

        // Wait for the lease to expire (simulating lost quorum / SIGSTOP wake-up).
        std::thread::sleep(Duration::from_millis(110));
        assert!(!sup.has_valid_cluster_lease());
        assert!(!coord.ready_to_route());

        let started = Instant::now();
        let full_deadline = started + Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let err = coord
            .wait_for_admission_bounded(Some(full_deadline))
            .expect_err("lost lease after admission must fail fast");
        let elapsed = started.elapsed();

        assert!(
            matches!(err, RedDBError::ReadOnly(ref msg) if msg == CLUSTER_NOT_READY),
            "expected CLUSTER_NOT_READY ReadOnly error, got: {err:?}"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "expected fail-fast rejection in < 500ms, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn bounded_mirror_shipper_backpressure_drains_and_releases_bytes_on_drop() {
        let backpressure = Arc::new(MirrorShipperBackpressure::new(2, 1_024));
        let (tx, mut rx) = tokio::sync::mpsc::channel(backpressure.queue_capacity());

        let (item1, _w1) = make_test_ship_item(1, 128);
        let permit1 = backpressure
            .acquire_permit_async(128, Duration::from_secs(1))
            .await
            .expect("permit 1");
        send_bounded_item_async(
            &tx,
            BoundedMirrorShipItem {
                item: item1,
                permit: permit1,
            },
            &backpressure,
            Duration::from_secs(1),
        )
        .await
        .expect("enqueue 1");

        let (item2, _w2) = make_test_ship_item(1, 128);
        let permit2 = backpressure
            .acquire_permit_async(128, Duration::from_secs(1))
            .await
            .expect("permit 2");
        send_bounded_item_async(
            &tx,
            BoundedMirrorShipItem {
                item: item2,
                permit: permit2,
            },
            &backpressure,
            Duration::from_secs(1),
        )
        .await
        .expect("enqueue 2");

        let snap = backpressure.snapshot();
        assert_eq!(snap.inflight_bytes, 256);
        assert_eq!(snap.max_inflight_bytes, 1_024);
        assert_eq!(snap.backpressure_waits_total, 0);
        assert_eq!(snap.queue_capacity, 2);

        // Channel of capacity 2 is now full: 3rd send must wait and increment backpressure counter.
        let tx_clone = tx.clone();
        let bp_clone = Arc::clone(&backpressure);
        let producer = tokio::spawn(async move {
            let (item3, _w3) = make_test_ship_item(2, 128);
            let permit3 = bp_clone
                .acquire_permit_async(128, Duration::from_secs(2))
                .await
                .expect("permit 3");
            send_bounded_item_async(
                &tx_clone,
                BoundedMirrorShipItem {
                    item: item3,
                    permit: permit3,
                },
                &bp_clone,
                Duration::from_secs(2),
            )
            .await
        });

        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while backpressure.snapshot().backpressure_waits_total == 0
            && Instant::now() < wait_deadline
        {
            tokio::task::yield_now().await;
        }
        assert_eq!(backpressure.snapshot().backpressure_waits_total, 1);

        // Consumer drains 1st item, unblocking the 3rd send.
        let first = rx.recv().await.expect("receive item 1");
        drop(first);
        let send_res = tokio::time::timeout(Duration::from_secs(2), producer)
            .await
            .expect("producer must wake once consumer drains")
            .expect("producer task joined");
        assert!(send_res.is_ok());

        // Drain remaining 2 items through bounded coalescer and verify RAII drop restores 0 bytes.
        let head = rx.recv().await.expect("receive item 2");
        let frames = drain_and_merge_bounded_mirror_items(head, &mut rx);
        assert_eq!(frames.len(), 2);
        assert_eq!(backpressure.snapshot().inflight_bytes, 256);
        drop(frames);
        assert_eq!(backpressure.snapshot().inflight_bytes, 0);
    }

    #[tokio::test]
    async fn bounded_mirror_shipper_kill_byte_budget_timeout_and_closed_receiver_release_bytes() {
        let backpressure = MirrorShipperBackpressure::new(8, 200);

        // 1. Byte budget saturation blocks and times out cleanly without leaking bytes.
        let held = backpressure
            .acquire_permit_async(200, Duration::from_secs(1))
            .await
            .expect("acquire full 200B budget");
        assert_eq!(backpressure.snapshot().inflight_bytes, 200);

        let err = backpressure
            .acquire_permit_async(50, Duration::from_millis(40))
            .await
            .expect_err("saturated byte budget must time out");
        assert_eq!(err, MirrorBackpressureError::BackpressureTimeout);
        assert_eq!(backpressure.snapshot().backpressure_waits_total, 1);
        assert_eq!(backpressure.snapshot().inflight_bytes, 200);
        drop(held);
        assert_eq!(backpressure.snapshot().inflight_bytes, 0);

        // 2. Full channel send timeout drops the pending item's permit immediately.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (item1, _w1) = make_test_ship_item(1, 64);
        let permit1 = backpressure
            .acquire_permit_async(64, Duration::from_secs(1))
            .await
            .expect("permit 1");
        send_bounded_item_async(
            &tx,
            BoundedMirrorShipItem {
                item: item1,
                permit: permit1,
            },
            &backpressure,
            Duration::from_secs(1),
        )
        .await
        .expect("fill 1-slot channel");
        assert_eq!(backpressure.snapshot().inflight_bytes, 64);

        let (item2, _w2) = make_test_ship_item(1, 64);
        let permit2 = backpressure
            .acquire_permit_async(64, Duration::from_secs(1))
            .await
            .expect("permit 2");
        let timeout_res = send_bounded_item_async(
            &tx,
            BoundedMirrorShipItem {
                item: item2,
                permit: permit2,
            },
            &backpressure,
            Duration::from_millis(40),
        )
        .await;
        assert!(matches!(
            timeout_res,
            Err(MirrorEnqueueError::BackpressureTimeout)
        ));
        assert_eq!(backpressure.snapshot().backpressure_waits_total, 2);
        assert_eq!(backpressure.snapshot().inflight_bytes, 64);

        drop(rx.recv().await.expect("drain item 1"));
        assert_eq!(backpressure.snapshot().inflight_bytes, 0);

        // 3. Closed receiver returns ChannelClosed and dropping it restores inflight_bytes to 0.
        drop(rx);
        let (item3, _w3) = make_test_ship_item(1, 64);
        let permit3 = backpressure
            .acquire_permit_async(64, Duration::from_secs(1))
            .await
            .expect("permit 3");
        let closed_res = send_bounded_item_async(
            &tx,
            BoundedMirrorShipItem {
                item: item3,
                permit: permit3,
            },
            &backpressure,
            Duration::from_millis(50),
        )
        .await;
        let recovered = match closed_res {
            Err(MirrorEnqueueError::ChannelClosed(item)) => item,
            _ => panic!("expected ChannelClosed error after receiver drop"),
        };
        assert_eq!(backpressure.snapshot().inflight_bytes, 64);
        drop(recovered);
        assert_eq!(backpressure.snapshot().inflight_bytes, 0);
    }

    #[test]
    fn bounded_mirror_shipper_blocking_send_from_sync_thread_wakes_and_drains() {
        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .expect("invariant: multi-thread test runtime");
        let handle = tokio_rt.handle().clone();
        let backpressure = Arc::new(MirrorShipperBackpressure::new(1, 512));
        let (tx, mut rx) = tokio::sync::mpsc::channel(backpressure.queue_capacity());

        let (item1, _w1) = make_test_ship_item(1, 100);
        let permit1 = acquire_permit_blocking(&handle, &backpressure, 100, Duration::from_secs(1))
            .expect("sync permit 1");
        send_bounded_item_blocking(
            &tx,
            BoundedMirrorShipItem {
                item: item1,
                permit: permit1,
            },
            &handle,
            &backpressure,
            Duration::from_secs(1),
        )
        .expect("sync send 1 fills channel");

        let tx_bg = tx.clone();
        let bp_bg = Arc::clone(&backpressure);
        let handle_bg = handle.clone();
        let sender_thread = std::thread::spawn(move || {
            let (item2, _w2) = make_test_ship_item(1, 100);
            let permit2 = acquire_permit_blocking(&handle_bg, &bp_bg, 100, Duration::from_secs(2))
                .expect("sync permit 2");
            send_bounded_item_blocking(
                &tx_bg,
                BoundedMirrorShipItem {
                    item: item2,
                    permit: permit2,
                },
                &handle_bg,
                &bp_bg,
                Duration::from_secs(2),
            )
            .is_ok()
        });

        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while backpressure.snapshot().backpressure_waits_total == 0
            && Instant::now() < wait_deadline
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(backpressure.snapshot().backpressure_waits_total, 1);

        tokio_rt.block_on(async {
            let first = rx.recv().await.expect("receive item 1");
            drop(first);
            let second = rx.recv().await.expect("receive item 2");
            drop(second);
        });
        assert!(sender_thread.join().expect("sender thread joined"));
        assert_eq!(backpressure.snapshot().inflight_bytes, 0);
    }
}
