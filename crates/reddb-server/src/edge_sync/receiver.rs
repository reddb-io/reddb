//! Pure atomic edge-sync receiver state machine (ADR 0089).
//!
//! Each batch commit atomically records:
//! 1. New sample payloads (never overwriting an existing `(stream, sequence)`).
//! 2. Per-`(stream, sequence)` BLAKE3 digest deduplication: identical digest
//!    is skipped idempotently with zero double counting; differing digest aborts
//!    the entire batch atomically with [`EdgeReceiverError::ConflictingPayload`].
//! 3. Contiguous checkpoint advancement and bounded out-of-order gap tracking.
//! 4. Updated `last_contact_ms`.
//!
//! # Back-of-the-envelope performance sketch (`STYLE.md` §6)
//! - Steady-state commit of `N` records (`N <= 4096`): `O(N log M)` dedup lookups
//!   plus 1 Ed25519 signature (~40 us CPU) per batch; zero per-record network
//!   round trips; out-of-order tracking bounded to at most 4096 pending
//!   sequences and 1024 gap intervals per stream.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use reddb_wire::edge_sync::{
    CustodyReceipt, EdgeSyncError, GapRange, RelayEnvelope, SampleRecord, StreamIdentity,
    StreamStatus, SyncBatch, EDGE_BATCH_RECORDS_MAX, EDGE_GAPS_MAX,
};

use crate::edge_sync::custody::{CustodyAuthority, EdgeCustodyError};

/// Bounded maximum number of non-contiguous gap intervals tracked per stream.
pub const EDGE_PENDING_GAPS_MAX: usize = 1024;

/// Bounded maximum distance above `contiguous_seq` permitted for out-of-order
/// sample delivery before the receiver rejects the batch (DoS protection).
pub const EDGE_OUT_OF_ORDER_WINDOW_MAX: u64 = 4096;

const _: () = {
    assert!(EDGE_PENDING_GAPS_MAX > 0);
    assert!(EDGE_PENDING_GAPS_MAX <= EDGE_GAPS_MAX);
    assert!(EDGE_OUT_OF_ORDER_WINDOW_MAX >= 1);
};

/// Errors produced by [`EdgeStreamStore`] and [`EdgeReceiver`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeReceiverError {
    Wire(EdgeSyncError),
    Custody(EdgeCustodyError),
    TenantMismatch {
        caller_tenant: String,
        stream_tenant: String,
    },
    ConflictingPayload {
        sequence: u64,
        expected_blake3: [u8; 32],
        received_blake3: [u8; 32],
    },
    OutOfOrderWindowExceeded {
        sequence: u64,
        contiguous_seq: u64,
        max_window: u64,
    },
    TooManyPendingGaps {
        count: usize,
        max_gaps: usize,
    },
    DeviceStreamReadOnly {
        stream: StreamIdentity,
    },
    StoreUnavailable {
        reason: String,
    },
    SequenceOverflow,
}

impl fmt::Display for EdgeReceiverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wire(err) => write!(f, "edge receiver wire validation error: {err}"),
            Self::Custody(err) => write!(f, "edge receiver custody error: {err}"),
            Self::TenantMismatch {
                caller_tenant,
                stream_tenant,
            } => write!(
                f,
                "tenant isolation violation: caller `{caller_tenant}` cannot access stream \
                 owned by `{stream_tenant}`"
            ),
            Self::ConflictingPayload { sequence, .. } => write!(
                f,
                "conflicting payload BLAKE3 digest for already-committed sequence {sequence}"
            ),
            Self::OutOfOrderWindowExceeded {
                sequence,
                contiguous_seq,
                max_window,
            } => write!(
                f,
                "out-of-order sequence {sequence} exceeds window limit {max_window} above \
                 contiguous_seq {contiguous_seq}"
            ),
            Self::TooManyPendingGaps { count, max_gaps } => {
                write!(f, "pending gap count {count} exceeds limit {max_gaps}")
            }
            Self::DeviceStreamReadOnly { stream } => write!(
                f,
                "device stream {}/{}/{} (gen {}) is immutable from cloud writers",
                stream.tenant, stream.device, stream.stream, stream.generation
            ),
            Self::StoreUnavailable { reason } => {
                write!(f, "edge stream store unavailable: {reason}")
            }
            Self::SequenceOverflow => write!(f, "edge stream sequence number overflowed u64"),
        }
    }
}

impl std::error::Error for EdgeReceiverError {}

impl From<EdgeSyncError> for EdgeReceiverError {
    fn from(err: EdgeSyncError) -> Self {
        Self::Wire(err)
    }
}

impl From<EdgeCustodyError> for EdgeReceiverError {
    fn from(err: EdgeCustodyError) -> Self {
        Self::Custody(err)
    }
}

/// Point-in-time snapshot of one stream's committed receiver state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamStoreSnapshot {
    pub stream: StreamIdentity,
    pub contiguous_seq: u64,
    pub last_contact_ms: u64,
    pub known_gaps: Vec<GapRange>,
    pub committed_sample_count: usize,
}

impl StreamStoreSnapshot {
    /// Convert this snapshot into the public read-only [`StreamStatus`].
    pub fn into_stream_status(self) -> StreamStatus {
        StreamStatus {
            stream: self.stream,
            last_contiguous_seq: self.contiguous_seq,
            last_contact_ms: self.last_contact_ms,
            known_gaps: self.known_gaps,
            read_only: true,
        }
    }
}

/// Result of one atomic [`EdgeStreamStore::commit_batch`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitBatchOutcome {
    pub accepted_records: usize,
    pub deduplicated_records: usize,
    pub contiguous_seq: u64,
    pub last_contact_ms: u64,
    pub known_gaps: Vec<GapRange>,
}

/// Result of one [`EdgeReceiver::ingest_batch`] or [`EdgeReceiver::ingest_relayed`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestOutcome {
    pub commit: CommitBatchOutcome,
    pub receipt: CustodyReceipt,
}

/// Persistence contract implemented by both [`InMemoryEdgeStore`] and durable
/// runtime-backed receivers.
pub trait EdgeStreamStore {
    /// Atomically commit `records` for `stream` at timestamp `now_ms`.
    fn commit_batch(
        &self,
        stream: &StreamIdentity,
        records: &[SampleRecord],
        now_ms: u64,
    ) -> Result<CommitBatchOutcome, EdgeReceiverError>;

    /// Return the read-only synchronization status for `stream`.
    fn stream_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeReceiverError>;

    /// Return a detailed store snapshot for `stream`.
    fn stream_snapshot(
        &self,
        stream: &StreamIdentity,
    ) -> Result<StreamStoreSnapshot, EdgeReceiverError>;

    /// Explicit immutable-from-cloud contract error for device-owned streams.
    fn reject_cloud_write_to_device_stream(&self, stream: &StreamIdentity) -> EdgeReceiverError {
        EdgeReceiverError::DeviceStreamReadOnly {
            stream: stream.clone(),
        }
    }

    /// Return all currently retained committed samples for `stream` in
    /// ascending sequence order.
    fn committed_samples(&self, stream: &StreamIdentity) -> Vec<SampleRecord>;
}

#[derive(Debug, Clone, Default)]
struct StreamState {
    samples: BTreeMap<u64, SampleRecord>,
    payload_digests: BTreeMap<u64, [u8; 32]>,
    contiguous_seq: u64,
    out_of_order: BTreeSet<u64>,
    last_contact_ms: u64,
}

#[derive(Debug, Default)]
struct InMemoryStoreInner {
    streams: BTreeMap<StreamIdentity, StreamState>,
    fail_after_commit_before_reply: bool,
    offline: bool,
}

/// Crash-injectable in-memory implementation of [`EdgeStreamStore`] using an
/// atomic clone-validate-swap commit protocol.
#[derive(Debug, Clone, Default)]
pub struct InMemoryEdgeStore {
    inner: Arc<Mutex<InMemoryStoreInner>>,
}

impl InMemoryEdgeStore {
    /// Construct an empty, online [`InMemoryEdgeStore`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Arm a one-shot failpoint so the next `commit_batch` commits atomically
    /// to storage and then returns [`EdgeReceiverError::StoreUnavailable`]
    /// before a custody receipt reply can be returned to the caller.
    pub fn arm_fail_after_commit_before_reply(&self) {
        let mut guard = self
            .inner
            .lock()
            .expect("invariant: in-memory edge store mutex not poisoned");
        guard.fail_after_commit_before_reply = true;
    }

    /// Toggle simulated unavailability for replica-kill and outage tests.
    pub fn set_offline(&self, offline: bool) {
        let mut guard = self
            .inner
            .lock()
            .expect("invariant: in-memory edge store mutex not poisoned");
        guard.offline = offline;
    }

    /// Return whether this store is currently marked offline.
    pub fn is_offline(&self) -> bool {
        let guard = self
            .inner
            .lock()
            .expect("invariant: in-memory edge store mutex not poisoned");
        guard.offline
    }

    /// Reclaim stored sample payloads with `sequence <= through_seq` after an
    /// upstream cloud receipt has been verified (used by redundant gateways).
    ///
    /// Retains `payload_digests` and `contiguous_seq` so late device replays
    /// are still deduplicated and conflicting payloads are still rejected.
    pub(crate) fn reclaim_payloads_through(
        &self,
        stream: &StreamIdentity,
        through_seq: u64,
    ) -> usize {
        let mut guard = self
            .inner
            .lock()
            .expect("invariant: in-memory edge store mutex not poisoned");
        if guard.offline {
            return 0;
        }
        let Some(state) = guard.streams.get_mut(stream) else {
            return 0;
        };
        let to_remove: Vec<u64> = state
            .samples
            .range(..=through_seq)
            .map(|(&seq, _)| seq)
            .collect();
        for seq in &to_remove {
            state.samples.remove(seq);
        }
        to_remove.len()
    }
}

impl EdgeStreamStore for InMemoryEdgeStore {
    fn commit_batch(
        &self,
        stream: &StreamIdentity,
        records: &[SampleRecord],
        now_ms: u64,
    ) -> Result<CommitBatchOutcome, EdgeReceiverError> {
        validate_commit_inputs(stream, records)?;

        let mut guard = self
            .inner
            .lock()
            .map_err(|_| EdgeReceiverError::StoreUnavailable {
                reason: "in-memory edge store mutex poisoned".to_string(),
            })?;
        if guard.offline {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: "edge stream store is offline".to_string(),
            });
        }

        let mut candidate = guard.streams.get(stream).cloned().unwrap_or_default();
        let outcome = apply_records_to_state(&mut candidate, records, now_ms)?;

        // Atomic swap: commit succeeds completely or leaves prior state untouched.
        guard.streams.insert(stream.clone(), candidate);

        if guard.fail_after_commit_before_reply {
            guard.fail_after_commit_before_reply = false;
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: "simulated crash after atomic commit before receipt reply".to_string(),
            });
        }

        Ok(outcome)
    }

    fn stream_status(&self, stream: &StreamIdentity) -> Result<StreamStatus, EdgeReceiverError> {
        Ok(self.stream_snapshot(stream)?.into_stream_status())
    }

    fn stream_snapshot(
        &self,
        stream: &StreamIdentity,
    ) -> Result<StreamStoreSnapshot, EdgeReceiverError> {
        stream.validate()?;
        let guard = self
            .inner
            .lock()
            .map_err(|_| EdgeReceiverError::StoreUnavailable {
                reason: "in-memory edge store mutex poisoned".to_string(),
            })?;
        if guard.offline {
            return Err(EdgeReceiverError::StoreUnavailable {
                reason: "edge stream store is offline".to_string(),
            });
        }
        let Some(state) = guard.streams.get(stream) else {
            return Ok(StreamStoreSnapshot {
                stream: stream.clone(),
                contiguous_seq: 0,
                last_contact_ms: 0,
                known_gaps: Vec::new(),
                committed_sample_count: 0,
            });
        };
        let known_gaps = compute_known_gaps(state.contiguous_seq, &state.out_of_order)?;
        Ok(StreamStoreSnapshot {
            stream: stream.clone(),
            contiguous_seq: state.contiguous_seq,
            last_contact_ms: state.last_contact_ms,
            known_gaps,
            committed_sample_count: state.samples.len(),
        })
    }

    fn committed_samples(&self, stream: &StreamIdentity) -> Vec<SampleRecord> {
        let guard = self
            .inner
            .lock()
            .expect("invariant: in-memory edge store mutex not poisoned");
        guard
            .streams
            .get(stream)
            .map(|state| state.samples.values().cloned().collect())
            .unwrap_or_default()
    }
}

/// Authoritative receiver pairing an [`EdgeStreamStore`] with an Ed25519
/// [`CustodyAuthority`].
#[derive(Debug)]
pub struct EdgeReceiver<S: EdgeStreamStore> {
    store: S,
    authority: CustodyAuthority,
    durable_replica_count: u16,
}

impl<S: EdgeStreamStore> EdgeReceiver<S> {
    /// Construct a validated [`EdgeReceiver`], verifying that
    /// `durable_replica_count` satisfies `authority.custody_tier()` minimums.
    pub fn new(
        store: S,
        authority: CustodyAuthority,
        durable_replica_count: u16,
    ) -> Result<Self, EdgeReceiverError> {
        let min_required = authority.custody_tier().min_durable_replica_count();
        if durable_replica_count < min_required {
            return Err(EdgeReceiverError::Wire(
                EdgeSyncError::InvalidReplicaCount {
                    custody_tier: authority.custody_tier(),
                    durable_replica_count,
                    min_required,
                },
            ));
        }
        Ok(Self {
            store,
            authority,
            durable_replica_count,
        })
    }

    /// Borrow the backing [`EdgeStreamStore`].
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Borrow the receiver's [`CustodyAuthority`].
    pub const fn authority(&self) -> &CustodyAuthority {
        &self.authority
    }

    /// Return the read-only synchronization status for `stream`, enforcing
    /// tenant isolation against `caller_tenant`.
    pub fn stream_status(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
    ) -> Result<StreamStatus, EdgeReceiverError> {
        stream.validate()?;
        ensure_tenant_matches(caller_tenant, stream)?;
        self.store.stream_status(stream)
    }

    /// Reject any attempt by cloud writers to mutate a device-owned stream.
    pub fn reject_cloud_write_to_device_stream(
        &self,
        stream: &StreamIdentity,
    ) -> EdgeReceiverError {
        self.store.reject_cloud_write_to_device_stream(stream)
    }

    /// Validate, isolate by tenant, atomically commit, and issue a signed
    /// [`CustodyReceipt`] for `batch`.
    pub fn ingest_batch(
        &self,
        caller_tenant: &str,
        batch: &SyncBatch,
        now_ms: u64,
    ) -> Result<IngestOutcome, EdgeReceiverError> {
        batch.validate()?;
        ensure_tenant_matches(caller_tenant, &batch.stream)?;

        let commit = self
            .store
            .commit_batch(&batch.stream, &batch.records, now_ms)?;
        let receipt = self.authority.sign_receipt(
            batch.stream.clone(),
            commit.contiguous_seq,
            self.durable_replica_count,
            now_ms,
        )?;
        Ok(IngestOutcome { commit, receipt })
    }

    /// Validate a peer-forwarded [`RelayEnvelope`] and ingest its inner
    /// [`SyncBatch`], minting an authoritative receipt from THIS receiver while
    /// keeping the relay peer structurally non-authorizing.
    pub fn ingest_relayed(
        &self,
        caller_tenant: &str,
        envelope: &RelayEnvelope,
        now_ms: u64,
    ) -> Result<IngestOutcome, EdgeReceiverError> {
        envelope.validate()?;
        assert!(
            !envelope.authorizes_eviction(),
            "invariant: relay envelopes never authorize local eviction"
        );
        self.ingest_batch(caller_tenant, &envelope.batch, now_ms)
    }
}

fn ensure_tenant_matches(
    caller_tenant: &str,
    stream: &StreamIdentity,
) -> Result<(), EdgeReceiverError> {
    if stream.tenant != caller_tenant {
        return Err(EdgeReceiverError::TenantMismatch {
            caller_tenant: caller_tenant.to_string(),
            stream_tenant: stream.tenant.clone(),
        });
    }
    Ok(())
}

fn validate_commit_inputs(
    stream: &StreamIdentity,
    records: &[SampleRecord],
) -> Result<(), EdgeReceiverError> {
    stream.validate()?;
    if records.is_empty() {
        return Err(EdgeReceiverError::Wire(EdgeSyncError::EmptyBatch));
    }
    if records.len() > EDGE_BATCH_RECORDS_MAX {
        return Err(EdgeReceiverError::Wire(EdgeSyncError::BatchTooLarge {
            count: records.len(),
            max_records: EDGE_BATCH_RECORDS_MAX,
        }));
    }
    let mut previous_seq = 0u64;
    for record in records {
        record.validate()?;
        if record.sequence <= previous_seq {
            return Err(EdgeReceiverError::Wire(
                EdgeSyncError::NonMonotonicSequence {
                    previous_seq,
                    current_seq: record.sequence,
                },
            ));
        }
        previous_seq = record.sequence;
    }
    Ok(())
}

fn apply_records_to_state(
    state: &mut StreamState,
    records: &[SampleRecord],
    now_ms: u64,
) -> Result<CommitBatchOutcome, EdgeReceiverError> {
    let mut accepted_records = 0usize;
    let mut deduplicated_records = 0usize;

    for record in records {
        if let Some(&expected_blake3) = state.payload_digests.get(&record.sequence) {
            if expected_blake3 == record.payload_blake3 {
                deduplicated_records += 1;
                continue;
            }
            return Err(EdgeReceiverError::ConflictingPayload {
                sequence: record.sequence,
                expected_blake3,
                received_blake3: record.payload_blake3,
            });
        }

        assert!(
            record.sequence > state.contiguous_seq,
            "invariant: every sequence <= contiguous_seq has a recorded BLAKE3 digest"
        );
        let next_contiguous = state
            .contiguous_seq
            .checked_add(1)
            .ok_or(EdgeReceiverError::SequenceOverflow)?;

        if record.sequence == next_contiguous {
            state.contiguous_seq = record.sequence;
            advance_contiguous_from_out_of_order(state)?;
        } else {
            let distance = record.sequence - state.contiguous_seq;
            if distance > EDGE_OUT_OF_ORDER_WINDOW_MAX {
                return Err(EdgeReceiverError::OutOfOrderWindowExceeded {
                    sequence: record.sequence,
                    contiguous_seq: state.contiguous_seq,
                    max_window: EDGE_OUT_OF_ORDER_WINDOW_MAX,
                });
            }
            let inserted = state.out_of_order.insert(record.sequence);
            assert!(
                inserted,
                "invariant: new sequence cannot already exist in out_of_order"
            );
        }

        state
            .payload_digests
            .insert(record.sequence, record.payload_blake3);
        let previous = state.samples.insert(record.sequence, record.clone());
        assert!(
            previous.is_none(),
            "invariant: receiver never overwrites an existing sample"
        );
        accepted_records += 1;
    }

    let known_gaps = compute_known_gaps(state.contiguous_seq, &state.out_of_order)?;
    state.last_contact_ms = now_ms;

    assert!(
        state
            .out_of_order
            .first()
            .is_none_or(|&seq| seq > state.contiguous_seq),
        "invariant: every out_of_order sequence strictly exceeds contiguous_seq"
    );

    Ok(CommitBatchOutcome {
        accepted_records,
        deduplicated_records,
        contiguous_seq: state.contiguous_seq,
        last_contact_ms: state.last_contact_ms,
        known_gaps,
    })
}

fn advance_contiguous_from_out_of_order(state: &mut StreamState) -> Result<(), EdgeReceiverError> {
    loop {
        let Some(next_seq) = state.contiguous_seq.checked_add(1) else {
            return Err(EdgeReceiverError::SequenceOverflow);
        };
        if !state.out_of_order.remove(&next_seq) {
            return Ok(());
        }
        state.contiguous_seq = next_seq;
    }
}

fn compute_known_gaps(
    contiguous_seq: u64,
    out_of_order: &BTreeSet<u64>,
) -> Result<Vec<GapRange>, EdgeReceiverError> {
    if out_of_order.is_empty() {
        return Ok(Vec::new());
    }
    let mut gaps = Vec::new();
    let mut expected_seq = contiguous_seq
        .checked_add(1)
        .ok_or(EdgeReceiverError::SequenceOverflow)?;

    for &present_seq in out_of_order {
        assert!(
            present_seq >= expected_seq,
            "invariant: out_of_order set is strictly ordered above contiguous_seq"
        );
        if present_seq > expected_seq {
            let end_seq_inclusive = present_seq - 1;
            let gap = GapRange::new(expected_seq, end_seq_inclusive)?;
            gaps.push(gap);
            if gaps.len() > EDGE_PENDING_GAPS_MAX {
                return Err(EdgeReceiverError::TooManyPendingGaps {
                    count: gaps.len(),
                    max_gaps: EDGE_PENDING_GAPS_MAX,
                });
            }
        }
        expected_seq = present_seq
            .checked_add(1)
            .ok_or(EdgeReceiverError::SequenceOverflow)?;
    }

    Ok(gaps)
}
