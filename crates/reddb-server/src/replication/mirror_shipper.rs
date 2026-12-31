//! Bounded byte-budgeted multi-range mirror shipper primitives.
//!
//! Replaces unbounded per-peer mirror queues and adjacent-only batch merging with
//! OOM-proof backpressure, non-adjacent per-range coalescing, deterministic
//! multi-stream striping, and dual frame+byte inflight flow control.
//!
//! Performance sketch: coalescing 64 interleaved writes across 4 ranges in O(N)
//! hash-indexed buckets reduces 64 gRPC frames to 4 frames (~16x fewer stream
//! frames and compression invocations), while a 64 MiB queue cap plus a 32 MiB
//! inflight window bounds worst-case mirror memory to <=96 MiB/peer even when a
//! remote region stalls indefinitely.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::Notify;

/// Default maximum buffered mirror payload bytes per peer (64 MiB).
pub const DEFAULT_MIRROR_QUEUE_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Minimum allowed per-peer mirror queue byte cap (1 MiB).
pub const MIN_MIRROR_QUEUE_MAX_BYTES: usize = 1024 * 1024;
/// Maximum allowed per-peer mirror queue byte cap (1 GiB).
pub const MAX_MIRROR_QUEUE_MAX_BYTES: usize = 1024 * 1024 * 1024;

/// Default maximum buffered mirror items per peer.
pub const DEFAULT_MIRROR_QUEUE_MAX_ITEMS: usize = 16_384;
/// Minimum allowed per-peer mirror queue item cap.
pub const MIN_MIRROR_QUEUE_MAX_ITEMS: usize = 64;
/// Maximum allowed per-peer mirror queue item cap.
pub const MAX_MIRROR_QUEUE_MAX_ITEMS: usize = 1_048_576;

/// Default maximum inflight stream frames per peer.
pub const DEFAULT_MIRROR_MAX_INFLIGHT_FRAMES: usize = 64;
/// Minimum allowed inflight stream frames per peer.
pub const MIN_MIRROR_MAX_INFLIGHT_FRAMES: usize = 4;
/// Maximum allowed inflight stream frames per peer.
pub const MAX_MIRROR_MAX_INFLIGHT_FRAMES: usize = 512;

/// Default maximum inflight stream bytes per peer (32 MiB).
pub const DEFAULT_MIRROR_MAX_INFLIGHT_BYTES: usize = 32 * 1024 * 1024;
/// Minimum allowed inflight stream bytes per peer (1 MiB).
pub const MIN_MIRROR_MAX_INFLIGHT_BYTES: usize = 1024 * 1024;
/// Maximum allowed inflight stream bytes per peer (512 MiB).
pub const MAX_MIRROR_MAX_INFLIGHT_BYTES: usize = 512 * 1024 * 1024;

/// Default number of striped mirror streams per peer.
pub const DEFAULT_MIRROR_STREAMS_PER_PEER: usize = 4;
/// Minimum allowed striped mirror streams per peer.
pub const MIN_MIRROR_STREAMS_PER_PEER: usize = 1;
/// Maximum allowed striped mirror streams per peer.
pub const MAX_MIRROR_STREAMS_PER_PEER: usize = 16;

/// Default maximum queued items coalesced into a single frame.
pub const DEFAULT_MIRROR_COALESCE_MAX_ITEMS: usize = 64;
/// Minimum allowed items per coalesced frame.
pub const MIN_MIRROR_COALESCE_MAX_ITEMS: usize = 1;
/// Maximum allowed items per coalesced frame.
pub const MAX_MIRROR_COALESCE_MAX_ITEMS: usize = 1024;

/// Default maximum change records coalesced into a single frame.
pub const DEFAULT_MIRROR_COALESCE_MAX_RECORDS: usize = 4096;
/// Minimum allowed change records per coalesced frame.
pub const MIN_MIRROR_COALESCE_MAX_RECORDS: usize = 1;
/// Maximum allowed change records per coalesced frame.
pub const MAX_MIRROR_COALESCE_MAX_RECORDS: usize = 65_536;

/// Default maximum payload bytes coalesced into a single frame (4 MiB).
pub const DEFAULT_MIRROR_COALESCE_MAX_BYTES: usize = 4 * 1024 * 1024;
/// Minimum allowed payload bytes per coalesced frame (64 KiB).
pub const MIN_MIRROR_COALESCE_MAX_BYTES: usize = 64 * 1024;
/// Maximum allowed payload bytes per coalesced frame (64 MiB).
pub const MAX_MIRROR_COALESCE_MAX_BYTES: usize = 64 * 1024 * 1024;

pub const ENV_MIRROR_QUEUE_MAX_BYTES: &str = "REDDB_CLUSTER_MIRROR_QUEUE_MAX_BYTES";
pub const ENV_MIRROR_QUEUE_MAX_ITEMS: &str = "REDDB_CLUSTER_MIRROR_QUEUE_MAX_ITEMS";
pub const ENV_MIRROR_MAX_INFLIGHT_FRAMES: &str = "REDDB_CLUSTER_MIRROR_MAX_INFLIGHT_FRAMES";
pub const ENV_MIRROR_MAX_INFLIGHT_BYTES: &str = "REDDB_CLUSTER_MIRROR_MAX_INFLIGHT_BYTES";
pub const ENV_MIRROR_STREAMS_PER_PEER: &str = "REDDB_CLUSTER_MIRROR_STREAMS_PER_PEER";
pub const ENV_MIRROR_COALESCE_MAX_ITEMS: &str = "REDDB_CLUSTER_MIRROR_COALESCE_MAX_ITEMS";
pub const ENV_MIRROR_COALESCE_MAX_RECORDS: &str = "REDDB_CLUSTER_MIRROR_COALESCE_MAX_RECORDS";
pub const ENV_MIRROR_COALESCE_MAX_BYTES: &str = "REDDB_CLUSTER_MIRROR_COALESCE_MAX_BYTES";

const FNV1A_OFFSET_BASIS_64: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME_64: u64 = 0x0000_0100_0000_01B3;
const RANGE_HASH_SEPARATOR: u8 = 0xff;

const _: () = assert!(MIN_MIRROR_QUEUE_MAX_BYTES > 0);
const _: () = assert!(DEFAULT_MIRROR_QUEUE_MAX_BYTES >= MIN_MIRROR_QUEUE_MAX_BYTES);
const _: () = assert!(DEFAULT_MIRROR_QUEUE_MAX_BYTES <= MAX_MIRROR_QUEUE_MAX_BYTES);
const _: () = assert!(MIN_MIRROR_QUEUE_MAX_ITEMS > 0);
const _: () = assert!(DEFAULT_MIRROR_QUEUE_MAX_ITEMS >= MIN_MIRROR_QUEUE_MAX_ITEMS);
const _: () = assert!(DEFAULT_MIRROR_QUEUE_MAX_ITEMS <= MAX_MIRROR_QUEUE_MAX_ITEMS);
const _: () = assert!(MIN_MIRROR_MAX_INFLIGHT_FRAMES >= 1);
const _: () = assert!(DEFAULT_MIRROR_MAX_INFLIGHT_FRAMES >= MIN_MIRROR_MAX_INFLIGHT_FRAMES);
const _: () = assert!(DEFAULT_MIRROR_MAX_INFLIGHT_FRAMES <= MAX_MIRROR_MAX_INFLIGHT_FRAMES);
const _: () = assert!(MIN_MIRROR_MAX_INFLIGHT_BYTES > 0);
const _: () = assert!(DEFAULT_MIRROR_MAX_INFLIGHT_BYTES >= MIN_MIRROR_MAX_INFLIGHT_BYTES);
const _: () = assert!(DEFAULT_MIRROR_MAX_INFLIGHT_BYTES <= MAX_MIRROR_MAX_INFLIGHT_BYTES);
const _: () = assert!(MIN_MIRROR_STREAMS_PER_PEER >= 1);
const _: () = assert!(DEFAULT_MIRROR_STREAMS_PER_PEER >= MIN_MIRROR_STREAMS_PER_PEER);
const _: () = assert!(DEFAULT_MIRROR_STREAMS_PER_PEER <= MAX_MIRROR_STREAMS_PER_PEER);
const _: () = assert!(DEFAULT_MIRROR_COALESCE_MAX_ITEMS >= MIN_MIRROR_COALESCE_MAX_ITEMS);
const _: () = assert!(DEFAULT_MIRROR_COALESCE_MAX_ITEMS <= MAX_MIRROR_COALESCE_MAX_ITEMS);
const _: () = assert!(DEFAULT_MIRROR_COALESCE_MAX_RECORDS >= MIN_MIRROR_COALESCE_MAX_RECORDS);
const _: () = assert!(DEFAULT_MIRROR_COALESCE_MAX_RECORDS <= MAX_MIRROR_COALESCE_MAX_RECORDS);
const _: () = assert!(DEFAULT_MIRROR_COALESCE_MAX_BYTES >= MIN_MIRROR_COALESCE_MAX_BYTES);
const _: () = assert!(DEFAULT_MIRROR_COALESCE_MAX_BYTES <= MAX_MIRROR_COALESCE_MAX_BYTES);

fn parse_env_usize(
    lookup: &impl Fn(&str) -> Option<String>,
    key: &str,
    min: usize,
    max: usize,
    default: usize,
) -> usize {
    let min_u64 = u64::try_from(min).unwrap_or(u64::MAX);
    let max_u64 = u64::try_from(max).unwrap_or(u64::MAX);
    lookup(key)
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map_or(default, |parsed| {
            let clamped = parsed.clamp(min_u64, max_u64);
            usize::try_from(clamped).unwrap_or(max)
        })
}

/// Configuration for per-peer mirror queues, coalescing, stream striping, and inflight budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MirrorShipperConfig {
    pub queue_max_bytes: usize,
    pub queue_max_items: usize,
    pub max_inflight_frames: usize,
    pub max_inflight_bytes: usize,
    pub streams_per_peer: usize,
    pub coalesce_max_items: usize,
    pub coalesce_max_records: usize,
    pub coalesce_max_bytes: usize,
}

impl Default for MirrorShipperConfig {
    fn default() -> Self {
        Self {
            queue_max_bytes: DEFAULT_MIRROR_QUEUE_MAX_BYTES,
            queue_max_items: DEFAULT_MIRROR_QUEUE_MAX_ITEMS,
            max_inflight_frames: DEFAULT_MIRROR_MAX_INFLIGHT_FRAMES,
            max_inflight_bytes: DEFAULT_MIRROR_MAX_INFLIGHT_BYTES,
            streams_per_peer: DEFAULT_MIRROR_STREAMS_PER_PEER,
            coalesce_max_items: DEFAULT_MIRROR_COALESCE_MAX_ITEMS,
            coalesce_max_records: DEFAULT_MIRROR_COALESCE_MAX_RECORDS,
            coalesce_max_bytes: DEFAULT_MIRROR_COALESCE_MAX_BYTES,
        }
    }
}

impl MirrorShipperConfig {
    pub fn from_env() -> Self {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        Self {
            queue_max_bytes: parse_env_usize(
                &lookup,
                ENV_MIRROR_QUEUE_MAX_BYTES,
                MIN_MIRROR_QUEUE_MAX_BYTES,
                MAX_MIRROR_QUEUE_MAX_BYTES,
                DEFAULT_MIRROR_QUEUE_MAX_BYTES,
            ),
            queue_max_items: parse_env_usize(
                &lookup,
                ENV_MIRROR_QUEUE_MAX_ITEMS,
                MIN_MIRROR_QUEUE_MAX_ITEMS,
                MAX_MIRROR_QUEUE_MAX_ITEMS,
                DEFAULT_MIRROR_QUEUE_MAX_ITEMS,
            ),
            max_inflight_frames: parse_env_usize(
                &lookup,
                ENV_MIRROR_MAX_INFLIGHT_FRAMES,
                MIN_MIRROR_MAX_INFLIGHT_FRAMES,
                MAX_MIRROR_MAX_INFLIGHT_FRAMES,
                DEFAULT_MIRROR_MAX_INFLIGHT_FRAMES,
            ),
            max_inflight_bytes: parse_env_usize(
                &lookup,
                ENV_MIRROR_MAX_INFLIGHT_BYTES,
                MIN_MIRROR_MAX_INFLIGHT_BYTES,
                MAX_MIRROR_MAX_INFLIGHT_BYTES,
                DEFAULT_MIRROR_MAX_INFLIGHT_BYTES,
            ),
            streams_per_peer: parse_env_usize(
                &lookup,
                ENV_MIRROR_STREAMS_PER_PEER,
                MIN_MIRROR_STREAMS_PER_PEER,
                MAX_MIRROR_STREAMS_PER_PEER,
                DEFAULT_MIRROR_STREAMS_PER_PEER,
            ),
            coalesce_max_items: parse_env_usize(
                &lookup,
                ENV_MIRROR_COALESCE_MAX_ITEMS,
                MIN_MIRROR_COALESCE_MAX_ITEMS,
                MAX_MIRROR_COALESCE_MAX_ITEMS,
                DEFAULT_MIRROR_COALESCE_MAX_ITEMS,
            ),
            coalesce_max_records: parse_env_usize(
                &lookup,
                ENV_MIRROR_COALESCE_MAX_RECORDS,
                MIN_MIRROR_COALESCE_MAX_RECORDS,
                MAX_MIRROR_COALESCE_MAX_RECORDS,
                DEFAULT_MIRROR_COALESCE_MAX_RECORDS,
            ),
            coalesce_max_bytes: parse_env_usize(
                &lookup,
                ENV_MIRROR_COALESCE_MAX_BYTES,
                MIN_MIRROR_COALESCE_MAX_BYTES,
                MAX_MIRROR_COALESCE_MAX_BYTES,
                DEFAULT_MIRROR_COALESCE_MAX_BYTES,
            ),
        }
    }

    pub fn clamped(self) -> Self {
        Self {
            queue_max_bytes: self
                .queue_max_bytes
                .clamp(MIN_MIRROR_QUEUE_MAX_BYTES, MAX_MIRROR_QUEUE_MAX_BYTES),
            queue_max_items: self
                .queue_max_items
                .clamp(MIN_MIRROR_QUEUE_MAX_ITEMS, MAX_MIRROR_QUEUE_MAX_ITEMS),
            max_inflight_frames: self.max_inflight_frames.clamp(
                MIN_MIRROR_MAX_INFLIGHT_FRAMES,
                MAX_MIRROR_MAX_INFLIGHT_FRAMES,
            ),
            max_inflight_bytes: self
                .max_inflight_bytes
                .clamp(MIN_MIRROR_MAX_INFLIGHT_BYTES, MAX_MIRROR_MAX_INFLIGHT_BYTES),
            streams_per_peer: self
                .streams_per_peer
                .clamp(MIN_MIRROR_STREAMS_PER_PEER, MAX_MIRROR_STREAMS_PER_PEER),
            coalesce_max_items: self
                .coalesce_max_items
                .clamp(MIN_MIRROR_COALESCE_MAX_ITEMS, MAX_MIRROR_COALESCE_MAX_ITEMS),
            coalesce_max_records: self.coalesce_max_records.clamp(
                MIN_MIRROR_COALESCE_MAX_RECORDS,
                MAX_MIRROR_COALESCE_MAX_RECORDS,
            ),
            coalesce_max_bytes: self
                .coalesce_max_bytes
                .clamp(MIN_MIRROR_COALESCE_MAX_BYTES, MAX_MIRROR_COALESCE_MAX_BYTES),
        }
    }

    pub fn coalesce_limits(&self) -> CoalesceLimits {
        CoalesceLimits {
            max_items: self.coalesce_max_items.max(1),
            max_records: self.coalesce_max_records.max(1),
            max_bytes: self.coalesce_max_bytes.max(1),
        }
    }

    pub fn per_stream_queue_max_bytes(&self) -> usize {
        let streams = self.streams_per_peer.max(1);
        self.queue_max_bytes
            .checked_div(streams)
            .unwrap_or(self.queue_max_bytes)
            .max(1)
    }

    pub fn per_stream_max_inflight_bytes(&self) -> usize {
        let streams = self.streams_per_peer.max(1);
        self.max_inflight_bytes
            .checked_div(streams)
            .unwrap_or(self.max_inflight_bytes)
            .max(1)
    }

    pub fn per_stream_max_inflight_frames(&self) -> usize {
        let streams = self.streams_per_peer.max(1);
        self.max_inflight_frames
            .checked_div(streams)
            .unwrap_or(self.max_inflight_frames)
            .max(1)
    }
}

/// Coalescing identity for a mirror frame.
///
/// Only items with identical `(collection, range_id, term, epoch)` may share a
/// single RPC frame, ensuring term and ownership-epoch boundaries remain crisp.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MirrorBatchKey {
    pub collection: String,
    pub range_id: u64,
    pub term: u64,
    pub epoch: u64,
}

pub type CoalesceKey = MirrorBatchKey;

impl MirrorBatchKey {
    pub fn new(collection: impl Into<String>, range_id: u64, term: u64, epoch: u64) -> Self {
        Self {
            collection: collection.into(),
            range_id,
            term,
            epoch,
        }
    }
}

/// Hard caps on a single coalesced frame so merged batches respect gRPC frame limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoalesceLimits {
    pub max_items: usize,
    pub max_records: usize,
    pub max_bytes: usize,
}

impl Default for CoalesceLimits {
    fn default() -> Self {
        Self {
            max_items: DEFAULT_MIRROR_COALESCE_MAX_ITEMS,
            max_records: DEFAULT_MIRROR_COALESCE_MAX_RECORDS,
            max_bytes: DEFAULT_MIRROR_COALESCE_MAX_BYTES,
        }
    }
}

/// Input item supplied to [`coalesce_range_items`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoalesceItem<T> {
    pub key: MirrorBatchKey,
    pub record_count: usize,
    pub payload_bytes: usize,
    pub payload: T,
}

impl<T> CoalesceItem<T> {
    pub fn new(key: MirrorBatchKey, record_count: usize, payload_bytes: usize, payload: T) -> Self {
        Self {
            key,
            record_count,
            payload_bytes,
            payload,
        }
    }
}

/// Coalesced per-range frame ready to encode and ship over a peer stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShippableFrame<T> {
    pub key: MirrorBatchKey,
    pub total_records: usize,
    pub total_bytes: usize,
    pub items: Vec<T>,
}

/// Telemetry emitted by a coalescing pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CoalesceStats {
    pub items_in: usize,
    pub frames_out: usize,
    pub items_merged: usize,
}

/// Output of [`coalesce_range_items`] and [`coalesce_mirror_batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoalescedBatch<T> {
    pub frames: Vec<ShippableFrame<T>>,
    pub stats: CoalesceStats,
}

/// Coalesces non-adjacent items belonging to the same `(collection, range_id, term, epoch)`.
///
/// Guarantees:
/// - O(N) single-pass grouping with zero sorting.
/// - Distinct ranges keep first-seen arrival order in the returned `Vec`.
/// - Within any `(collection, range_id)`, items stay in strict FIFO arrival order;
///   whenever a term/epoch changes or a record/byte/item cap splits a frame, the
///   active slot advances so later items never leapfrog ahead of earlier ones.
/// - Single items larger than `max_records` or `max_bytes` are emitted as solo frames.
pub fn coalesce_range_items<T>(
    items: impl IntoIterator<Item = CoalesceItem<T>>,
    limits: CoalesceLimits,
) -> CoalescedBatch<T> {
    let max_items = limits.max_items.max(1);
    let max_records = limits.max_records.max(1);
    let max_bytes = limits.max_bytes.max(1);

    let iter = items.into_iter();
    let (lower_hint, _) = iter.size_hint();
    let mut frames: Vec<ShippableFrame<T>> = Vec::with_capacity(lower_hint.min(16));
    let mut active_by_range: HashMap<String, HashMap<u64, usize>> = HashMap::new();
    let mut items_in = 0usize;
    let mut items_merged = 0usize;

    for item in iter {
        items_in = items_in.saturating_add(1);
        let existing_idx = active_by_range
            .get(item.key.collection.as_str())
            .and_then(|ranges| ranges.get(&item.key.range_id).copied());

        if let Some(idx) = existing_idx {
            let frame = &mut frames[idx];
            let same_generation =
                frame.key.term == item.key.term && frame.key.epoch == item.key.epoch;
            let within_caps = frame.items.len() < max_items
                && frame.total_records.saturating_add(item.record_count) <= max_records
                && frame.total_bytes.saturating_add(item.payload_bytes) <= max_bytes;
            if same_generation && within_caps {
                frame.total_records = frame.total_records.saturating_add(item.record_count);
                frame.total_bytes = frame.total_bytes.saturating_add(item.payload_bytes);
                frame.items.push(item.payload);
                items_merged = items_merged.saturating_add(1);
                continue;
            }
        }

        let new_idx = frames.len();
        if let Some(ranges) = active_by_range.get_mut(item.key.collection.as_str()) {
            ranges.insert(item.key.range_id, new_idx);
        } else {
            let mut ranges = HashMap::new();
            ranges.insert(item.key.range_id, new_idx);
            active_by_range.insert(item.key.collection.clone(), ranges);
        }
        frames.push(ShippableFrame {
            key: item.key,
            total_records: item.record_count,
            total_bytes: item.payload_bytes,
            items: vec![item.payload],
        });
    }

    let frames_out = frames.len();
    assert_eq!(
        items_in,
        frames_out.saturating_add(items_merged),
        "invariant: every input item either opened a frame or merged into one"
    );

    CoalescedBatch {
        frames,
        stats: CoalesceStats {
            items_in,
            frames_out,
            items_merged,
        },
    }
}

/// Convenience wrapper around [`coalesce_range_items`] that extracts each item's
/// `(MirrorBatchKey, record_count, payload_bytes)` using `describe`.
pub fn coalesce_mirror_batch<T>(
    items: impl IntoIterator<Item = T>,
    limits: CoalesceLimits,
    mut describe: impl FnMut(&T) -> (MirrorBatchKey, usize, usize),
) -> CoalescedBatch<T> {
    let wrapped = items.into_iter().map(|payload| {
        let (key, record_count, payload_bytes) = describe(&payload);
        CoalesceItem {
            key,
            record_count,
            payload_bytes,
            payload,
        }
    });
    coalesce_range_items(wrapped, limits)
}

/// Returned by [`BoundedMirrorQueue::try_enqueue`] when the peer's memory budget is exhausted
/// or the queue has been closed, signalling the caller to shed to WAL/snapshot catch-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MirrorQueueFull {
    pub queued_bytes: usize,
    pub max_bytes: usize,
    pub item_bytes: usize,
}

impl fmt::Display for MirrorQueueFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "mirror queue full: queued_bytes={} max_bytes={} item_bytes={}",
            self.queued_bytes, self.max_bytes, self.item_bytes
        )
    }
}

impl std::error::Error for MirrorQueueFull {}

/// Point-in-time metrics snapshot for a [`BoundedMirrorQueue`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MirrorQueueMetrics {
    pub queued_bytes: usize,
    pub queued_items: usize,
    pub peak_queued_bytes: usize,
    pub enqueued_total: u64,
    pub drained_total: u64,
    pub shed_to_wal_catchup_total: u64,
}

struct QueuedMirrorItem<T> {
    item: T,
    approx_bytes: usize,
}

struct BoundedMirrorQueueState<T> {
    items: VecDeque<QueuedMirrorItem<T>>,
    queued_bytes: usize,
    peak_queued_bytes: usize,
    enqueued_total: u64,
    drained_total: u64,
    shed_to_wal_catchup_total: u64,
    closed: bool,
}

struct BoundedMirrorQueueInner<T> {
    max_bytes: usize,
    max_items: usize,
    state: Mutex<BoundedMirrorQueueState<T>>,
    notify: Notify,
}

/// Byte- and item-bounded per-peer backpressure queue replacing unbounded mirror channels.
///
/// Cloning the handle shares the underlying queue without requiring `T: Clone`.
pub struct BoundedMirrorQueue<T> {
    inner: Arc<BoundedMirrorQueueInner<T>>,
}

impl<T> Clone for BoundedMirrorQueue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> fmt::Debug for BoundedMirrorQueue<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedMirrorQueue")
            .field("max_bytes", &self.inner.max_bytes)
            .field("max_items", &self.inner.max_items)
            .finish()
    }
}

impl<T> BoundedMirrorQueue<T> {
    pub fn new(max_bytes: usize, max_items: usize) -> Self {
        let max_bytes = max_bytes.max(1);
        let max_items = max_items.max(1);
        Self {
            inner: Arc::new(BoundedMirrorQueueInner {
                max_bytes,
                max_items,
                state: Mutex::new(BoundedMirrorQueueState {
                    items: VecDeque::new(),
                    queued_bytes: 0,
                    peak_queued_bytes: 0,
                    enqueued_total: 0,
                    drained_total: 0,
                    shed_to_wal_catchup_total: 0,
                    closed: false,
                }),
                notify: Notify::new(),
            }),
        }
    }

    pub fn from_config(config: &MirrorShipperConfig) -> Self {
        Self::new(config.queue_max_bytes, config.queue_max_items)
    }

    pub fn max_bytes(&self) -> usize {
        self.inner.max_bytes
    }

    pub fn max_items(&self) -> usize {
        self.inner.max_items
    }

    pub fn len(&self) -> usize {
        self.inner.state.lock().items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.state.lock().items.is_empty()
    }

    pub fn queued_bytes(&self) -> usize {
        self.inner.state.lock().queued_bytes
    }

    pub fn is_closed(&self) -> bool {
        self.inner.state.lock().closed
    }

    /// Enqueues `item` with estimated payload footprint `approx_bytes`.
    ///
    /// Always admits a single item into an empty queue even if `approx_bytes > max_bytes`
    /// so valid large batches never permanently starve; rejects subsequent items with
    /// [`MirrorQueueFull`] and increments `shed_to_wal_catchup_total` until drained.
    pub fn try_enqueue(&self, item: T, approx_bytes: usize) -> Result<(), MirrorQueueFull> {
        {
            let mut state = self.inner.state.lock();
            if state.closed {
                state.shed_to_wal_catchup_total = state.shed_to_wal_catchup_total.saturating_add(1);
                return Err(MirrorQueueFull {
                    queued_bytes: state.queued_bytes,
                    max_bytes: self.inner.max_bytes,
                    item_bytes: approx_bytes,
                });
            }
            let queue_empty = state.items.is_empty();
            if queue_empty {
                assert_eq!(
                    state.queued_bytes, 0,
                    "invariant: empty mirror queue must have zero queued bytes"
                );
            }
            let fits_items = state.items.len() < self.inner.max_items;
            let fits_bytes =
                state.queued_bytes.saturating_add(approx_bytes) <= self.inner.max_bytes;
            if !queue_empty && (!fits_items || !fits_bytes) {
                state.shed_to_wal_catchup_total = state.shed_to_wal_catchup_total.saturating_add(1);
                return Err(MirrorQueueFull {
                    queued_bytes: state.queued_bytes,
                    max_bytes: self.inner.max_bytes,
                    item_bytes: approx_bytes,
                });
            }
            state.queued_bytes = state.queued_bytes.saturating_add(approx_bytes);
            state.peak_queued_bytes = state.peak_queued_bytes.max(state.queued_bytes);
            state.enqueued_total = state.enqueued_total.saturating_add(1);
            state
                .items
                .push_back(QueuedMirrorItem { item, approx_bytes });
        }
        self.inner.notify.notify_one();
        Ok(())
    }

    /// Synchronously drains up to `max_items` and `max_bytes`, always popping at least
    /// one item when the queue is non-empty so oversized head items make forward progress.
    pub fn drain_batch(&self, max_items: usize, max_bytes: usize) -> Vec<T> {
        let mut state = self.inner.state.lock();
        Self::drain_locked(&mut state, max_items, max_bytes)
    }

    /// Asynchronously waits until items arrive and drains a batch, returning `None` once
    /// the queue is both closed and completely drained. Never holds the mutex across `.await`.
    pub async fn recv_batch(&self, max_items: usize, max_bytes: usize) -> Option<Vec<T>> {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.inner.state.lock();
                if !state.items.is_empty() {
                    return Some(Self::drain_locked(&mut state, max_items, max_bytes));
                }
                if state.closed {
                    return None;
                }
            }
            notified.await;
        }
    }

    /// Closes the queue and wakes all waiting consumers.
    pub fn close(&self) {
        {
            let mut state = self.inner.state.lock();
            state.closed = true;
        }
        self.inner.notify.notify_waiters();
    }

    pub fn metrics(&self) -> MirrorQueueMetrics {
        let state = self.inner.state.lock();
        MirrorQueueMetrics {
            queued_bytes: state.queued_bytes,
            queued_items: state.items.len(),
            peak_queued_bytes: state.peak_queued_bytes,
            enqueued_total: state.enqueued_total,
            drained_total: state.drained_total,
            shed_to_wal_catchup_total: state.shed_to_wal_catchup_total,
        }
    }

    fn drain_locked(
        state: &mut BoundedMirrorQueueState<T>,
        max_items: usize,
        max_bytes: usize,
    ) -> Vec<T> {
        if state.items.is_empty() {
            return Vec::new();
        }
        let limit_items = max_items.max(1);
        let capacity = state.items.len().min(limit_items);
        let mut batch = Vec::with_capacity(capacity);
        let mut batch_bytes = 0usize;
        while batch.len() < limit_items {
            let Some(front) = state.items.front() else {
                break;
            };
            if !batch.is_empty() && batch_bytes.saturating_add(front.approx_bytes) > max_bytes {
                break;
            }
            let entry = state
                .items
                .pop_front()
                .expect("invariant: checked front item exists");
            state.queued_bytes = state
                .queued_bytes
                .checked_sub(entry.approx_bytes)
                .expect("invariant: queued_bytes must cover every queued item");
            state.drained_total = state.drained_total.saturating_add(1);
            batch_bytes = batch_bytes.saturating_add(entry.approx_bytes);
            batch.push(entry.item);
        }
        if state.items.is_empty() {
            assert_eq!(
                state.queued_bytes, 0,
                "invariant: empty mirror queue must have zero queued bytes"
            );
        }
        batch
    }
}

#[inline]
fn fnv1a_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV1A_PRIME_64);
    }
    hash
}

#[inline]
fn splitmix64_avalanche(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// Deterministic fast shard router mapping `(collection, range_id)` to a fixed peer stream
/// stripe so per-range ordering is strictly preserved while hot ranges avoid HoL-blocking others.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MirrorStreamRouter {
    streams_per_peer: usize,
}

impl MirrorStreamRouter {
    pub fn new(streams_per_peer: usize) -> Self {
        Self {
            streams_per_peer: streams_per_peer
                .clamp(MIN_MIRROR_STREAMS_PER_PEER, MAX_MIRROR_STREAMS_PER_PEER),
        }
    }

    pub fn from_config(config: &MirrorShipperConfig) -> Self {
        Self::new(config.streams_per_peer)
    }

    pub const fn streams_per_peer(&self) -> usize {
        self.streams_per_peer
    }

    pub fn route(&self, collection: &str, range_id: u64) -> usize {
        Self::stream_index(collection, range_id, self.streams_per_peer)
    }

    pub fn route_key(&self, key: &MirrorBatchKey) -> usize {
        Self::stream_index(&key.collection, key.range_id, self.streams_per_peer)
    }

    /// Deterministically maps `(collection, range_id)` onto `[0, streams_per_peer)` using
    /// FNV-1a with a SplitMix64 avalanche finalizer (no BLAKE3/crypto overhead).
    pub fn stream_index(collection: &str, range_id: u64, streams_per_peer: usize) -> usize {
        if streams_per_peer <= 1 {
            return 0;
        }
        let mut hash = fnv1a_bytes(FNV1A_OFFSET_BASIS_64, collection.as_bytes());
        hash = fnv1a_bytes(hash, &[RANGE_HASH_SEPARATOR]);
        hash = fnv1a_bytes(hash, &range_id.to_le_bytes());
        let mixed = splitmix64_avalanche(hash);
        let modulus = u64::try_from(streams_per_peer).unwrap_or(u64::MAX);
        let slot = mixed % modulus;
        let idx = usize::try_from(slot).expect("invariant: remainder modulo streams fits usize");
        assert!(
            idx < streams_per_peer,
            "invariant: stream index must fall inside [0, streams_per_peer)"
        );
        idx
    }
}

/// Returned by [`InflightByteBudget::acquire`] when the budget has been closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InflightBudgetClosed;

impl fmt::Display for InflightBudgetClosed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mirror inflight byte budget closed")
    }
}

impl std::error::Error for InflightBudgetClosed {}

/// Point-in-time metrics snapshot for [`InflightByteBudget`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InflightBudgetMetrics {
    pub inflight_frames: usize,
    pub inflight_bytes: usize,
    pub max_frames: usize,
    pub max_bytes: usize,
    pub peak_inflight_frames: usize,
    pub peak_inflight_bytes: usize,
    pub acquired_total: u64,
    pub waited_total: u64,
    pub waiting_count: usize,
}

struct InflightBudgetState {
    inflight_frames: usize,
    inflight_bytes: usize,
    peak_inflight_frames: usize,
    peak_inflight_bytes: usize,
    acquired_total: u64,
    waited_total: u64,
    next_waiter_id: u64,
    wait_queue: VecDeque<u64>,
    closed: bool,
}

struct InflightBudgetInner {
    max_frames: usize,
    max_bytes: usize,
    state: Mutex<InflightBudgetState>,
    notify: Notify,
}

impl InflightBudgetInner {
    fn can_admit(&self, state: &InflightBudgetState, charged_bytes: usize) -> bool {
        state.inflight_frames < self.max_frames
            && state.inflight_bytes.saturating_add(charged_bytes) <= self.max_bytes
    }
}

struct BudgetWaiterGuard<'a> {
    inner: &'a InflightBudgetInner,
    ticket: Option<u64>,
}

impl BudgetWaiterGuard<'_> {
    fn disarm(&mut self) {
        self.ticket = None;
    }
}

impl Drop for BudgetWaiterGuard<'_> {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            let wake_others = {
                let mut state = self.inner.state.lock();
                let was_front = state.wait_queue.front().copied() == Some(ticket);
                if let Some(pos) = state.wait_queue.iter().position(|&id| id == ticket) {
                    state.wait_queue.remove(pos);
                }
                was_front
            };
            if wake_others {
                self.inner.notify.notify_waiters();
            }
        }
    }
}

/// Owned RAII permit representing one inflight mirror frame and its charged byte window.
///
/// Dropping this permit (normally, on cancellation, or during unwind) releases both the
/// frame permit and byte budget and wakes waiting shippers.
pub struct InflightPermit {
    inner: Arc<InflightBudgetInner>,
    charged_bytes: usize,
    frame_bytes: usize,
}

impl InflightPermit {
    pub fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }

    pub fn frame_bytes(&self) -> usize {
        self.frame_bytes
    }
}

impl fmt::Debug for InflightPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InflightPermit")
            .field("charged_bytes", &self.charged_bytes)
            .field("frame_bytes", &self.frame_bytes)
            .finish()
    }
}

impl Drop for InflightPermit {
    fn drop(&mut self) {
        {
            let mut state = self.inner.state.lock();
            state.inflight_frames = state
                .inflight_frames
                .checked_sub(1)
                .expect("invariant: inflight_frames underflow on permit drop");
            state.inflight_bytes = state
                .inflight_bytes
                .checked_sub(self.charged_bytes)
                .expect("invariant: inflight_bytes underflow on permit drop");
        }
        self.inner.notify.notify_waiters();
    }
}

/// Async dual frame-count and byte-budget inflight limiter with FIFO waiter fairness.
///
/// An oversized frame (`frame_bytes > max_bytes`) charges `max_bytes` so it waits for
/// existing bytes to drain and then proceeds without deadlocking.
#[derive(Clone)]
pub struct InflightByteBudget {
    inner: Arc<InflightBudgetInner>,
}

impl fmt::Debug for InflightByteBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InflightByteBudget")
            .field("max_frames", &self.inner.max_frames)
            .field("max_bytes", &self.inner.max_bytes)
            .finish()
    }
}

impl InflightByteBudget {
    pub fn new(max_frames: usize, max_bytes: usize) -> Self {
        let max_frames = max_frames.max(1);
        let max_bytes = max_bytes.max(1);
        Self {
            inner: Arc::new(InflightBudgetInner {
                max_frames,
                max_bytes,
                state: Mutex::new(InflightBudgetState {
                    inflight_frames: 0,
                    inflight_bytes: 0,
                    peak_inflight_frames: 0,
                    peak_inflight_bytes: 0,
                    acquired_total: 0,
                    waited_total: 0,
                    next_waiter_id: 0,
                    wait_queue: VecDeque::new(),
                    closed: false,
                }),
                notify: Notify::new(),
            }),
        }
    }

    pub fn from_config(config: &MirrorShipperConfig) -> Self {
        Self::new(config.max_inflight_frames, config.max_inflight_bytes)
    }

    pub fn max_frames(&self) -> usize {
        self.inner.max_frames
    }

    pub fn max_bytes(&self) -> usize {
        self.inner.max_bytes
    }

    pub fn is_closed(&self) -> bool {
        self.inner.state.lock().closed
    }

    pub fn close(&self) {
        {
            let mut state = self.inner.state.lock();
            state.closed = true;
        }
        self.inner.notify.notify_waiters();
    }

    /// Attempts to acquire frame + byte budget without waiting.
    pub fn try_acquire(&self, frame_bytes: usize) -> Option<InflightPermit> {
        let charged_bytes = frame_bytes.min(self.inner.max_bytes);
        let mut state = self.inner.state.lock();
        if state.closed
            || !state.wait_queue.is_empty()
            || !self.inner.can_admit(&state, charged_bytes)
        {
            return None;
        }
        Some(self.admit_locked(&mut state, charged_bytes, frame_bytes))
    }

    /// Asynchronously acquires both one frame permit and `frame_bytes.min(max_bytes)` of
    /// inflight byte capacity in FIFO waiter order. Cancellation-safe.
    pub async fn acquire(
        &self,
        frame_bytes: usize,
    ) -> Result<InflightPermit, InflightBudgetClosed> {
        let charged_bytes = frame_bytes.min(self.inner.max_bytes);
        let ticket = {
            let mut state = self.inner.state.lock();
            if state.closed {
                return Err(InflightBudgetClosed);
            }
            if state.wait_queue.is_empty() && self.inner.can_admit(&state, charged_bytes) {
                return Ok(self.admit_locked(&mut state, charged_bytes, frame_bytes));
            }
            let ticket = state.next_waiter_id;
            state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
            state.wait_queue.push_back(ticket);
            state.waited_total = state.waited_total.saturating_add(1);
            ticket
        };

        let mut guard = BudgetWaiterGuard {
            inner: &self.inner,
            ticket: Some(ticket),
        };

        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let step = {
                let mut state = self.inner.state.lock();
                if state.closed {
                    if let Some(pos) = state.wait_queue.iter().position(|&id| id == ticket) {
                        state.wait_queue.remove(pos);
                    }
                    guard.disarm();
                    Err(InflightBudgetClosed)
                } else if state.wait_queue.front().copied() == Some(ticket)
                    && self.inner.can_admit(&state, charged_bytes)
                {
                    state.wait_queue.pop_front();
                    guard.disarm();
                    Ok(Some(self.admit_locked(
                        &mut state,
                        charged_bytes,
                        frame_bytes,
                    )))
                } else {
                    Ok(None)
                }
            };
            match step {
                Err(closed) => return Err(closed),
                Ok(Some(permit)) => {
                    self.inner.notify.notify_waiters();
                    return Ok(permit);
                }
                Ok(None) => notified.await,
            }
        }
    }

    pub fn metrics(&self) -> InflightBudgetMetrics {
        let state = self.inner.state.lock();
        InflightBudgetMetrics {
            inflight_frames: state.inflight_frames,
            inflight_bytes: state.inflight_bytes,
            max_frames: self.inner.max_frames,
            max_bytes: self.inner.max_bytes,
            peak_inflight_frames: state.peak_inflight_frames,
            peak_inflight_bytes: state.peak_inflight_bytes,
            acquired_total: state.acquired_total,
            waited_total: state.waited_total,
            waiting_count: state.wait_queue.len(),
        }
    }

    fn admit_locked(
        &self,
        state: &mut InflightBudgetState,
        charged_bytes: usize,
        frame_bytes: usize,
    ) -> InflightPermit {
        state.inflight_frames = state
            .inflight_frames
            .checked_add(1)
            .expect("invariant: inflight_frames overflow");
        state.inflight_bytes = state
            .inflight_bytes
            .checked_add(charged_bytes)
            .expect("invariant: inflight_bytes overflow");
        state.peak_inflight_frames = state.peak_inflight_frames.max(state.inflight_frames);
        state.peak_inflight_bytes = state.peak_inflight_bytes.max(state.inflight_bytes);
        state.acquired_total = state.acquired_total.saturating_add(1);
        assert!(
            state.inflight_frames <= self.inner.max_frames,
            "invariant: inflight_frames must not exceed max_frames"
        );
        assert!(
            state.inflight_bytes <= self.inner.max_bytes,
            "invariant: inflight_bytes must not exceed max_bytes"
        );
        InflightPermit {
            inner: Arc::clone(&self.inner),
            charged_bytes,
            frame_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn test_key(collection: &str, range_id: u64, term: u64, epoch: u64) -> MirrorBatchKey {
        MirrorBatchKey::new(collection, range_id, term, epoch)
    }

    #[test]
    fn config_defaults_and_env_parsing_with_clamping() {
        let defaults = MirrorShipperConfig::from_lookup(|_| None);
        assert_eq!(defaults, MirrorShipperConfig::default());
        assert_eq!(defaults.queue_max_bytes, 64 * 1024 * 1024);
        assert_eq!(defaults.max_inflight_frames, 64);
        assert_eq!(defaults.max_inflight_bytes, 32 * 1024 * 1024);
        assert_eq!(defaults.streams_per_peer, 4);
        assert_eq!(defaults.coalesce_max_items, 64);
        assert_eq!(defaults.coalesce_max_records, 4096);
        assert_eq!(defaults.coalesce_max_bytes, 4 * 1024 * 1024);
        assert_eq!(defaults.per_stream_queue_max_bytes(), 16 * 1024 * 1024);
        assert_eq!(defaults.per_stream_max_inflight_bytes(), 8 * 1024 * 1024);
        assert_eq!(defaults.per_stream_max_inflight_frames(), 16);

        let low_map = HashMap::from([
            (ENV_MIRROR_QUEUE_MAX_BYTES, "1".to_string()),
            (ENV_MIRROR_QUEUE_MAX_ITEMS, "0".to_string()),
            (ENV_MIRROR_MAX_INFLIGHT_FRAMES, "0".to_string()),
            (ENV_MIRROR_MAX_INFLIGHT_BYTES, "128".to_string()),
            (ENV_MIRROR_STREAMS_PER_PEER, "0".to_string()),
            (ENV_MIRROR_COALESCE_MAX_ITEMS, "0".to_string()),
            (ENV_MIRROR_COALESCE_MAX_RECORDS, "0".to_string()),
            (ENV_MIRROR_COALESCE_MAX_BYTES, "16".to_string()),
        ]);
        let low = MirrorShipperConfig::from_lookup(|k| low_map.get(k).cloned());
        assert_eq!(low.queue_max_bytes, MIN_MIRROR_QUEUE_MAX_BYTES);
        assert_eq!(low.queue_max_items, MIN_MIRROR_QUEUE_MAX_ITEMS);
        assert_eq!(low.max_inflight_frames, MIN_MIRROR_MAX_INFLIGHT_FRAMES);
        assert_eq!(low.max_inflight_bytes, MIN_MIRROR_MAX_INFLIGHT_BYTES);
        assert_eq!(low.streams_per_peer, MIN_MIRROR_STREAMS_PER_PEER);
        assert_eq!(low.coalesce_max_items, MIN_MIRROR_COALESCE_MAX_ITEMS);
        assert_eq!(low.coalesce_max_records, MIN_MIRROR_COALESCE_MAX_RECORDS);
        assert_eq!(low.coalesce_max_bytes, MIN_MIRROR_COALESCE_MAX_BYTES);

        let high_map = HashMap::from([
            (ENV_MIRROR_QUEUE_MAX_BYTES, "999999999999".to_string()),
            (ENV_MIRROR_MAX_INFLIGHT_FRAMES, "99999".to_string()),
            (ENV_MIRROR_MAX_INFLIGHT_BYTES, "999999999999".to_string()),
            (ENV_MIRROR_STREAMS_PER_PEER, "256".to_string()),
        ]);
        let high = MirrorShipperConfig::from_lookup(|k| high_map.get(k).cloned());
        assert_eq!(high.queue_max_bytes, MAX_MIRROR_QUEUE_MAX_BYTES);
        assert_eq!(high.max_inflight_frames, MAX_MIRROR_MAX_INFLIGHT_FRAMES);
        assert_eq!(high.max_inflight_bytes, MAX_MIRROR_MAX_INFLIGHT_BYTES);
        assert_eq!(high.streams_per_peer, MAX_MIRROR_STREAMS_PER_PEER);

        let invalid_map = HashMap::from([
            (ENV_MIRROR_QUEUE_MAX_BYTES, "not-a-size".to_string()),
            (ENV_MIRROR_STREAMS_PER_PEER, "-4".to_string()),
        ]);
        let invalid = MirrorShipperConfig::from_lookup(|k| invalid_map.get(k).cloned());
        assert_eq!(invalid, MirrorShipperConfig::default());

        let valid_map = HashMap::from([
            (ENV_MIRROR_QUEUE_MAX_BYTES, "134217728".to_string()),
            (ENV_MIRROR_MAX_INFLIGHT_FRAMES, "128".to_string()),
            (ENV_MIRROR_MAX_INFLIGHT_BYTES, "67108864".to_string()),
            (ENV_MIRROR_STREAMS_PER_PEER, "8".to_string()),
        ]);
        let valid = MirrorShipperConfig::from_lookup(|k| valid_map.get(k).cloned());
        assert_eq!(valid.queue_max_bytes, 128 * 1024 * 1024);
        assert_eq!(valid.max_inflight_frames, 128);
        assert_eq!(valid.max_inflight_bytes, 64 * 1024 * 1024);
        assert_eq!(valid.streams_per_peer, 8);

        let zero_clamped = MirrorShipperConfig {
            queue_max_bytes: 0,
            queue_max_items: 0,
            max_inflight_frames: 0,
            max_inflight_bytes: 0,
            streams_per_peer: 0,
            coalesce_max_items: 0,
            coalesce_max_records: 0,
            coalesce_max_bytes: 0,
        }
        .clamped();
        assert_eq!(zero_clamped.queue_max_bytes, MIN_MIRROR_QUEUE_MAX_BYTES);
        assert_eq!(zero_clamped.streams_per_peer, MIN_MIRROR_STREAMS_PER_PEER);
    }

    #[test]
    fn coalesce_non_adjacent_interleaved_ranges_preserves_order_and_stats() {
        let r1 = test_key("orders", 1, 5, 2);
        let r2 = test_key("orders", 2, 5, 2);
        let batch = coalesce_range_items(
            [
                CoalesceItem::new(r1.clone(), 2, 100, "r1-lsn1"),
                CoalesceItem::new(r2.clone(), 1, 80, "r2-lsn1"),
                CoalesceItem::new(r1.clone(), 3, 150, "r1-lsn2"),
                CoalesceItem::new(r2.clone(), 4, 220, "r2-lsn2"),
                CoalesceItem::new(r1.clone(), 1, 50, "r1-lsn3"),
            ],
            CoalesceLimits::default(),
        );

        assert_eq!(
            batch.stats,
            CoalesceStats {
                items_in: 5,
                frames_out: 2,
                items_merged: 3,
            }
        );
        assert_eq!(batch.frames.len(), 2);

        assert_eq!(batch.frames[0].key, r1);
        assert_eq!(batch.frames[0].total_records, 6);
        assert_eq!(batch.frames[0].total_bytes, 300);
        assert_eq!(batch.frames[0].items, vec!["r1-lsn1", "r1-lsn2", "r1-lsn3"]);

        assert_eq!(batch.frames[1].key, r2);
        assert_eq!(batch.frames[1].total_records, 5);
        assert_eq!(batch.frames[1].total_bytes, 300);
        assert_eq!(batch.frames[1].items, vec!["r2-lsn1", "r2-lsn2"]);

        let mapped = coalesce_mirror_batch(
            [(1u64, 10u64), (2, 11), (1, 12)],
            CoalesceLimits::default(),
            |&(range_id, _)| (test_key("users", range_id, 1, 1), 1, 64),
        );
        assert_eq!(mapped.frames.len(), 2);
        assert_eq!(mapped.frames[0].items, vec![(1, 10), (1, 12)]);
        assert_eq!(mapped.frames[1].items, vec![(2, 11)]);
    }

    #[test]
    fn coalesce_splits_on_term_and_epoch_boundaries_without_reordering() {
        let batch = coalesce_range_items(
            [
                CoalesceItem::new(test_key("orders", 1, 1, 1), 1, 50, "r1-t1-e1-a"),
                CoalesceItem::new(test_key("orders", 2, 1, 1), 1, 50, "r2-t1-e1-a"),
                CoalesceItem::new(test_key("orders", 1, 1, 2), 1, 50, "r1-t1-e2-a"),
                CoalesceItem::new(test_key("orders", 2, 1, 1), 1, 50, "r2-t1-e1-b"),
                CoalesceItem::new(test_key("orders", 1, 1, 2), 1, 50, "r1-t1-e2-b"),
                CoalesceItem::new(test_key("orders", 1, 2, 2), 1, 50, "r1-t2-e2-a"),
                // Late item carrying an older epoch must NOT merge backwards into frame 0.
                CoalesceItem::new(test_key("orders", 1, 1, 1), 1, 50, "r1-t1-e1-late"),
            ],
            CoalesceLimits::default(),
        );

        assert_eq!(batch.frames.len(), 5);
        assert_eq!(batch.frames[0].items, vec!["r1-t1-e1-a"]);
        assert_eq!(batch.frames[1].items, vec!["r2-t1-e1-a", "r2-t1-e1-b"]);
        assert_eq!(batch.frames[2].items, vec!["r1-t1-e2-a", "r1-t1-e2-b"]);
        assert_eq!(batch.frames[3].items, vec!["r1-t2-e2-a"]);
        assert_eq!(batch.frames[4].items, vec!["r1-t1-e1-late"]);
        assert_eq!(batch.stats.items_in, 7);
        assert_eq!(batch.stats.frames_out, 5);
        assert_eq!(batch.stats.items_merged, 2);
    }

    #[test]
    fn coalesce_splits_on_record_byte_and_item_limits_preserving_fifo() {
        let key = test_key("events", 7, 1, 1);

        // Record limit split: item 3 (1 rec) must attach to the newly opened frame with
        // item 2 (3 recs), NOT leapfrog backwards into frame 0 (2 recs).
        let by_records = coalesce_range_items(
            [
                CoalesceItem::new(key.clone(), 2, 10, 1u32),
                CoalesceItem::new(key.clone(), 3, 10, 2u32),
                CoalesceItem::new(key.clone(), 1, 10, 3u32),
            ],
            CoalesceLimits {
                max_items: 64,
                max_records: 4,
                max_bytes: 1024,
            },
        );
        assert_eq!(by_records.frames.len(), 2);
        assert_eq!(by_records.frames[0].items, vec![1]);
        assert_eq!(by_records.frames[1].items, vec![2, 3]);

        // Byte limit split + oversized single item emitted solo without dropping.
        let by_bytes = coalesce_range_items(
            [
                CoalesceItem::new(key.clone(), 1, 60, 1u32),
                CoalesceItem::new(key.clone(), 1, 50, 2u32),
                CoalesceItem::new(key.clone(), 1, 250, 3u32),
                CoalesceItem::new(key.clone(), 1, 20, 4u32),
            ],
            CoalesceLimits {
                max_items: 64,
                max_records: 100,
                max_bytes: 100,
            },
        );
        assert_eq!(by_bytes.frames.len(), 4);
        assert_eq!(by_bytes.frames[0].items, vec![1]);
        assert_eq!(by_bytes.frames[1].items, vec![2]);
        assert_eq!(by_bytes.frames[2].items, vec![3]);
        assert_eq!(by_bytes.frames[2].total_bytes, 250);
        assert_eq!(by_bytes.frames[3].items, vec![4]);

        // Item count limit split.
        let by_items = coalesce_range_items(
            [
                CoalesceItem::new(key.clone(), 1, 10, 1u32),
                CoalesceItem::new(key.clone(), 1, 10, 2u32),
                CoalesceItem::new(key, 1, 10, 3u32),
            ],
            CoalesceLimits {
                max_items: 2,
                max_records: 100,
                max_bytes: 1000,
            },
        );
        assert_eq!(by_items.frames.len(), 2);
        assert_eq!(by_items.frames[0].items, vec![1, 2]);
        assert_eq!(by_items.frames[1].items, vec![3]);
    }

    #[test]
    fn bounded_queue_enforces_caps_and_allows_single_oversized_when_empty() {
        let queue = BoundedMirrorQueue::new(100, 4);

        // Single oversized item succeeds when queue is empty so it never starves.
        queue
            .try_enqueue("oversized", 250)
            .expect("empty queue must admit single oversized item");
        assert_eq!(queue.queued_bytes(), 250);
        assert_eq!(queue.len(), 1);

        // While oversized item sits queued, even a 1-byte item sheds immediately.
        let err = queue
            .try_enqueue("tiny", 1)
            .expect_err("non-empty over-budget queue must reject");
        assert_eq!(
            err,
            MirrorQueueFull {
                queued_bytes: 250,
                max_bytes: 100,
                item_bytes: 1,
            }
        );
        assert!(err.to_string().contains("mirror queue full"));

        // Drain pops the oversized head item and restores exact zero byte accounting.
        let drained = queue.drain_batch(4, 100);
        assert_eq!(drained, vec!["oversized"]);
        assert!(queue.is_empty());
        assert_eq!(queue.queued_bytes(), 0);

        // Normal byte cap enforcement and partial drain.
        queue.try_enqueue("a", 40).expect("40 <= 100");
        queue.try_enqueue("b", 40).expect("80 <= 100");
        queue.try_enqueue("c", 20).expect("100 <= 100");
        let full_err = queue.try_enqueue("d", 1).expect_err("101 > 100 must shed");
        assert_eq!(
            full_err,
            MirrorQueueFull {
                queued_bytes: 100,
                max_bytes: 100,
                item_bytes: 1,
            }
        );

        // Drain bounded by 60 bytes takes only "a" (40B), leaving "b" + "c" (60B).
        let first = queue.drain_batch(10, 60);
        assert_eq!(first, vec!["a"]);
        assert_eq!(queue.queued_bytes(), 60);

        let rest = queue.drain_batch(10, 100);
        assert_eq!(rest, vec!["b", "c"]);
        assert_eq!(queue.queued_bytes(), 0);

        // Item cap prevents unbounded zero-byte queuing.
        for idx in 0..4 {
            queue
                .try_enqueue(if idx == 0 { "z0" } else { "z" }, 0)
                .expect("within max_items");
        }
        assert!(queue.try_enqueue("z-overflow", 0).is_err());
        let _ = queue.drain_batch(10, 100);

        let metrics = queue.metrics();
        assert_eq!(metrics.queued_bytes, 0);
        assert_eq!(metrics.queued_items, 0);
        assert_eq!(metrics.peak_queued_bytes, 250);
        assert_eq!(metrics.enqueued_total, 8);
        assert_eq!(metrics.drained_total, 8);
        assert_eq!(metrics.shed_to_wal_catchup_total, 3);
    }

    #[tokio::test]
    async fn bounded_queue_async_recv_batch_wakes_and_closes_cleanly() {
        let queue: BoundedMirrorQueue<u64> = BoundedMirrorQueue::new(1024, 16);
        let consumer_queue = queue.clone();
        let handle = tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(2), consumer_queue.recv_batch(8, 512))
                .await
                .expect("recv_batch must wake promptly")
        });

        tokio::task::yield_now().await;
        queue.try_enqueue(42, 64).expect("enqueue wakes consumer");

        let received = handle.await.expect("consumer task joined");
        assert_eq!(received, Some(vec![42]));

        // Closing after enqueue drains remaining items first, then yields None.
        queue.try_enqueue(100, 64).expect("enqueue before close");
        queue.try_enqueue(101, 64).expect("enqueue before close");
        queue.close();
        assert!(queue.is_closed());
        assert!(queue.try_enqueue(102, 64).is_err());

        let trailing = queue.recv_batch(8, 512).await;
        assert_eq!(trailing, Some(vec![100, 101]));
        let closed = queue.recv_batch(8, 512).await;
        assert_eq!(closed, None);
        assert_eq!(queue.metrics().shed_to_wal_catchup_total, 1);
    }

    #[test]
    fn stream_router_deterministic_affinity_and_distribution() {
        assert_eq!(MirrorStreamRouter::stream_index("orders", 7, 0), 0);
        assert_eq!(MirrorStreamRouter::stream_index("orders", 7, 1), 0);

        let router = MirrorStreamRouter::new(4);
        let pinned = router.route("orders", 42);
        assert!(pinned < 4);
        for _ in 0..16 {
            assert_eq!(router.route("orders", 42), pinned);
            assert_eq!(router.route_key(&test_key("orders", 42, 9, 3)), pinned);
        }

        let mut counts_4 = [0usize; 4];
        for range_id in 0..128u64 {
            let slot = MirrorStreamRouter::stream_index("orders", range_id, 4);
            counts_4[slot] += 1;
        }
        for (slot, count) in counts_4.iter().enumerate() {
            assert!(
                *count >= 16,
                "expected balanced distribution across 4 streams, got slot {slot}={count}"
            );
        }

        let mut counts_16 = [0usize; 16];
        for range_id in 0..128u64 {
            let slot = MirrorStreamRouter::stream_index("orders", range_id, 16);
            counts_16[slot] += 1;
        }
        assert!(
            counts_16.iter().all(|&c| c > 0),
            "all 16 streams should receive ranges: {counts_16:?}"
        );
    }

    #[tokio::test]
    async fn inflight_byte_budget_enforces_dual_caps_and_raii_drop() {
        // 1. Frame cap enforcement and RAII restoration.
        let frame_budget = InflightByteBudget::new(2, 10_000);
        let f1 = frame_budget.try_acquire(100).expect("frame 1");
        let f2 = frame_budget.try_acquire(100).expect("frame 2");
        assert!(frame_budget.try_acquire(100).is_none());
        assert_eq!(frame_budget.metrics().inflight_frames, 2);
        assert_eq!(frame_budget.metrics().inflight_bytes, 200);
        drop(f1);
        let f3 = frame_budget.try_acquire(100).expect("frame 3 after drop");
        drop(f2);
        drop(f3);
        assert_eq!(frame_budget.metrics().inflight_frames, 0);
        assert_eq!(frame_budget.metrics().inflight_bytes, 0);

        // 2. Byte cap + oversized frame acquisition without deadlocking.
        let byte_budget = InflightByteBudget::new(8, 100);
        let p1 = byte_budget.try_acquire(60).expect("60 <= 100");
        assert!(byte_budget.try_acquire(50).is_none());
        let p2 = byte_budget.try_acquire(40).expect("60+40 <= 100");
        assert!(byte_budget.try_acquire(1).is_none());

        let oversized_budget = byte_budget.clone();
        let oversized_task = tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(2), oversized_budget.acquire(500))
                .await
                .expect("oversized frame must acquire once inflight drains")
                .expect("budget open")
        });

        tokio::task::yield_now().await;
        drop(p1);
        drop(p2);

        let oversized_permit = oversized_task.await.expect("oversized task joined");
        assert_eq!(oversized_permit.frame_bytes(), 500);
        assert_eq!(oversized_permit.charged_bytes(), 100);
        assert_eq!(byte_budget.metrics().inflight_bytes, 100);
        assert!(byte_budget.try_acquire(1).is_none());
        drop(oversized_permit);
        assert_eq!(byte_budget.metrics().inflight_bytes, 0);
        assert_eq!(byte_budget.metrics().inflight_frames, 0);

        // 3. Cancelled head waiter unblocks queued follower waiting behind it.
        let holder = byte_budget.try_acquire(80).expect("hold 80B");
        let head_budget = byte_budget.clone();
        let head_task = tokio::spawn(async move { head_budget.acquire(80).await });
        while byte_budget.metrics().waiting_count < 1 {
            tokio::task::yield_now().await;
        }
        let follower_budget = byte_budget.clone();
        let follower_task = tokio::spawn(async move { follower_budget.acquire(20).await });
        while byte_budget.metrics().waiting_count < 2 {
            tokio::task::yield_now().await;
        }
        head_task.abort();
        let _ = head_task.await;
        let small = tokio::time::timeout(Duration::from_secs(2), follower_task)
            .await
            .expect("follower must wake when head waiter is cancelled")
            .expect("follower task joined")
            .expect("budget open");
        assert_eq!(small.charged_bytes(), 20);
        assert_eq!(byte_budget.metrics().waiting_count, 0);
        drop(small);
        drop(holder);

        // 4. Panic while holding permit restores both frame and byte permits cleanly.
        let panic_budget = byte_budget.clone();
        let join_err = tokio::spawn(async move {
            let _held = panic_budget
                .acquire(75)
                .await
                .expect("acquired before panic");
            panic!("simulated shipper crash");
        })
        .await
        .expect_err("task should panic");
        assert!(join_err.is_panic());
        assert_eq!(byte_budget.metrics().inflight_frames, 0);
        assert_eq!(byte_budget.metrics().inflight_bytes, 0);

        // 5. Closing wakes blocked acquirers with InflightBudgetClosed.
        let blocker = byte_budget.try_acquire(100).expect("fill budget");
        let wait_budget = byte_budget.clone();
        let waiter = tokio::spawn(async move { wait_budget.acquire(50).await });
        tokio::task::yield_now().await;
        byte_budget.close();
        let res = waiter.await.expect("waiter joined");
        let closed_err = res.expect_err("closed error");
        assert_eq!(closed_err, InflightBudgetClosed);
        assert!(closed_err.to_string().contains("closed"));
        drop(blocker);
    }

    #[tokio::test]
    async fn mirror_shipper_kill_stalled_peer_sheds_without_oom_and_recovers() {
        let config = MirrorShipperConfig {
            queue_max_bytes: 4096,
            queue_max_items: 64,
            max_inflight_frames: 4,
            max_inflight_bytes: 2048,
            streams_per_peer: 4,
            coalesce_max_items: 32,
            coalesce_max_records: 128,
            coalesce_max_bytes: 2048,
        };
        let router = MirrorStreamRouter::from_config(&config);
        let hot_range = 1u64;
        let hot_stripe = router.route("orders", hot_range);
        let healthy_range = (2u64..100)
            .find(|&rid| router.route("orders", rid) != hot_stripe)
            .expect("distinct stripe exists across 4 streams");
        let healthy_stripe = router.route("orders", healthy_range);
        assert_ne!(hot_stripe, healthy_stripe);

        // Stalled remote peer holds its inflight budget full and stops draining its queue.
        let stalled_queue: BoundedMirrorQueue<CoalesceItem<u64>> =
            BoundedMirrorQueue::new(config.queue_max_bytes, config.queue_max_items);
        let stalled_budget = InflightByteBudget::from_config(&config);
        let held_p1 = stalled_budget.try_acquire(1024).expect("half inflight");
        let held_p2 = stalled_budget.try_acquire(1024).expect("full inflight");
        assert!(stalled_budget.try_acquire(1).is_none());

        // Healthy peer on an independent queue continues draining and coalescing without HoL.
        let healthy_queue: BoundedMirrorQueue<CoalesceItem<u64>> =
            BoundedMirrorQueue::new(config.queue_max_bytes, config.queue_max_items);

        let mut shed_count = 0usize;
        for seq in 0..64u64 {
            let item_bytes = 512usize;
            let range_id = if seq.is_multiple_of(2) {
                hot_range
            } else {
                healthy_range
            };
            let item = CoalesceItem::new(test_key("orders", range_id, 1, 1), 1, item_bytes, seq);
            if stalled_queue.try_enqueue(item.clone(), item_bytes).is_err() {
                shed_count += 1;
            }
            healthy_queue
                .try_enqueue(item, item_bytes)
                .expect("healthy queue drains continuously");
            if healthy_queue.len() >= 4 {
                let drained =
                    healthy_queue.drain_batch(config.coalesce_max_items, config.coalesce_max_bytes);
                let coalesced = coalesce_range_items(drained, config.coalesce_limits());
                assert!(coalesced.frames.len() <= 2);
            }
        }

        // Stalled peer memory remained strictly bounded; excess writes shed to WAL catch-up.
        let stalled_metrics = stalled_queue.metrics();
        assert!(stalled_metrics.queued_bytes <= config.queue_max_bytes);
        assert!(stalled_metrics.peak_queued_bytes <= config.queue_max_bytes);
        assert!(shed_count > 0);
        assert_eq!(
            stalled_metrics.shed_to_wal_catchup_total,
            u64::try_from(shed_count).expect("fits u64")
        );

        // Simulate killing the stalled peer stream task: close queue and drop inflight permits.
        stalled_queue.close();
        drop(held_p1);
        drop(held_p2);
        assert_eq!(stalled_budget.metrics().inflight_frames, 0);
        assert_eq!(stalled_budget.metrics().inflight_bytes, 0);

        // Recovery: fresh queue after WAL catch-up accepts, coalesces, and ships cleanly.
        let recovered_queue: BoundedMirrorQueue<CoalesceItem<u64>> =
            BoundedMirrorQueue::new(config.queue_max_bytes, config.queue_max_items);
        for (idx, range_id) in [hot_range, healthy_range, hot_range, healthy_range]
            .into_iter()
            .enumerate()
        {
            let seq = u64::try_from(idx).expect("fits u64");
            recovered_queue
                .try_enqueue(
                    CoalesceItem::new(test_key("orders", range_id, 2, 1), 2, 256, seq),
                    256,
                )
                .expect("recovered queue admits writes");
        }
        let batch = recovered_queue
            .recv_batch(config.coalesce_max_items, config.coalesce_max_bytes)
            .await
            .expect("recovered batch available");
        let coalesced = coalesce_range_items(batch, config.coalesce_limits());
        assert_eq!(coalesced.frames.len(), 2);
        assert_eq!(coalesced.stats.items_merged, 2);

        for frame in &coalesced.frames {
            let permit = stalled_budget
                .acquire(frame.total_bytes)
                .await
                .expect("recovered budget grants permits");
            assert_eq!(permit.charged_bytes(), frame.total_bytes);
        }
        assert_eq!(stalled_budget.metrics().inflight_frames, 0);
        assert_eq!(stalled_budget.metrics().inflight_bytes, 0);
    }
}
