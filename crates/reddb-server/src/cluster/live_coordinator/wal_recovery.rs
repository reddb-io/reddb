//! Resume a returning hot mirror from the owner's bounded logical WAL.
//! A durable mirror cursor can resume only from a matching retained record.
//! Without that proof a row count only selects a candidate suffix. Both the
//! base and final images must match.
use super::*;
use prost::Message;
use reddb_grpc_proto::supervisor::{ClusterRangeWalReply, ClusterRangeWalRequest};
use reddb_wire::replication::ChangeRecordJsonValue;

#[path = "mirror_digest.rs"]
mod mirror_digest;
pub(super) use mirror_digest::MirrorBase;

const CACHE_BYTES: usize = 64 * 1024 * 1024;
const CACHE_BATCHES: usize = 16_384;
// Protect a bounded tail per active range so hot ranges in a multi-collection
// cluster cannot evict quiet ranges' position anchors during partitions.
const MIN_PROTECTED_BATCHES_PER_RANGE: usize = 8;
const MAX_SUFFIX: usize = 16 * 1024 * 1024;
const MAX_RECORDS: u64 = 16_384;

pub(super) enum WalBase<'a> {
    Rows(&'a [ChangeRecord]),
    Verified(&'a RangeOwnership, BTreeMap<u64, blake3::Hash>),
}

// A concurrent write is not a gap in the retained WAL. The fallback
// snapshot would wait for this same lock. Let the writer finish, then
// check placement and LSN under the lock before choosing either path.
fn position_guard(lock: &Mutex<RangeWriteState>) -> parking_lot::MutexGuard<'_, RangeWriteState> {
    if let Some(guard) = lock.try_lock() {
        return guard;
    }
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|rt| rt.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(|| lock.lock())
    } else {
        lock.lock()
    }
}

struct Batch {
    seq: u64,
    collection: String,
    range: u64,
    epoch: u64,
    term: u64,
    last: u64,
    records: u64,
    inserts: u64,
    has_delete: bool,
    // Payload hash of the record at `last`. A mirror stores the same hash
    // with its position, which ties that position to this retained record.
    tail: [u8; 32],
    fragments: Arc<Vec<u8>>,
    from_replica: bool,
}

#[derive(Default)]
struct Suffix {
    fragments: Vec<Arc<Vec<u8>>>,
    predecessor_lsn: u64,
    reissue: bool,
}

impl Batch {
    fn bytes(&self) -> usize {
        self.fragments.capacity() + self.collection.capacity()
    }
}

#[derive(Default)]
pub(super) struct RecoveryWal {
    ranges: HashMap<(String, u64), VecDeque<Batch>>,
    total_batches: usize,
    bytes: usize,
    next_seq: u64,
}

impl RecoveryWal {
    pub(super) fn forget_range(&mut self, collection: &str, range: u64) {
        if let Some(removed) = self.ranges.remove(&(collection.to_owned(), range)) {
            self.total_batches = self.total_batches.saturating_sub(removed.len());
            for batch in removed {
                self.bytes = self.bytes.saturating_sub(batch.bytes());
            }
        }
    }

    pub(super) fn has_tip(&self, collection: &str, range: u64, lsn: u64) -> bool {
        self.ranges
            .get(&(collection.to_owned(), range))
            .is_some_and(|queue| queue.iter().rev().any(|b| b.last == lsn))
    }

    fn evict_one(&mut self) -> bool {
        // Prefer evicting the globally oldest batch from a range that holds
        // more than `MIN_PROTECTED_BATCHES_PER_RANGE` batches, so quiet ranges
        // retain their position anchors under heavy load on unrelated ranges.
        let victim = self
            .ranges
            .iter()
            .filter_map(|(key, queue)| {
                if queue.len() > MIN_PROTECTED_BATCHES_PER_RANGE {
                    Some((queue.front()?.seq, key.clone()))
                } else {
                    None
                }
            })
            .min_by_key(|(seq, _)| *seq)
            .or_else(|| {
                self.ranges
                    .iter()
                    .filter_map(|(key, queue)| Some((queue.front()?.seq, key.clone())))
                    .min_by_key(|(seq, _)| *seq)
            });
        let Some((_, key)) = victim else {
            return false;
        };
        let mut empty = false;
        if let Some(queue) = self.ranges.get_mut(&key) {
            if let Some(old) = queue.pop_front() {
                self.bytes = self.bytes.saturating_sub(old.bytes());
                self.total_batches = self.total_batches.saturating_sub(1);
            }
            empty = queue.is_empty();
        }
        if empty {
            self.ranges.remove(&key);
        }
        true
    }

    fn retain(&mut self, records: &[ChangeRecord], fragments: Arc<Vec<u8>>, from_replica: bool) {
        let Some(last) = records.last() else { return };
        let Some(range) = last.range_id else { return };
        if fragments.len() > MAX_SUFFIX || records.len() as u64 > MAX_RECORDS {
            return;
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        let batch = Batch {
            seq,
            collection: last.collection.clone(),
            range,
            epoch: last.ownership_epoch.unwrap_or_default(),
            term: last.term,
            last: last.lsn,
            records: records.len() as u64,
            inserts: records
                .iter()
                .filter(|r| r.operation == ChangeOperation::Insert)
                .count() as u64,
            has_delete: records
                .iter()
                .any(|r| r.operation == ChangeOperation::Delete),
            tail: crate::replication::logical::range_position_hash(last),
            fragments,
            from_replica,
        };
        let key = (last.collection.clone(), range);
        self.bytes += batch.bytes();
        self.total_batches += 1;
        self.ranges.entry(key).or_default().push_back(batch);
        while self.bytes > CACHE_BYTES || self.total_batches > CACHE_BATCHES {
            if !self.evict_one() {
                break;
            }
        }
    }

    // Only clone references under the lock. Concurrent writes beyond the
    // captured watermark are handled by the normal live replication queue.
    fn suffix(&self, req: &mut ClusterRangeWalRequest, missing: u64) -> Option<Suffix> {
        let mut suffix = Suffix::default();
        let mut bytes = 0;
        let mut needed = missing;
        req.base_lsn = req.target_lsn;
        if needed == 0 {
            return Some(suffix);
        }
        let queue = self.ranges.get(&(req.collection.clone(), req.range_id))?;
        for b in queue.iter().rev() {
            if needed == 0 {
                break;
            }
            if b.last > req.target_lsn {
                continue;
            }
            if b.has_delete {
                return None;
            }
            bytes += b.fragments.len();
            if bytes > MAX_SUFFIX || b.last != req.base_lsn {
                return None;
            }
            req.base_lsn = b.last.checked_sub(b.records)?;
            if req.target_lsn - req.base_lsn > MAX_RECORDS {
                return None;
            }
            needed = needed.checked_sub(b.inserts)?;
            // The predecessor may only contribute a prefix we applied
            // durably as a mirror. Never splice in an older local owner.
            if b.from_replica {
                suffix.predecessor_lsn = suffix.predecessor_lsn.max(b.last);
            } else if suffix.predecessor_lsn != 0 {
                return None;
            }
            suffix.fragments.push(Arc::clone(&b.fragments));
        }
        (needed == 0).then_some(suffix)
    }

    // The batches of one range after the record at `from`, newest first.
    // `None` unless this owner still retains that exact record and every
    // batch between it and the target.
    fn since(&self, req: &ClusterRangeWalRequest, from: u64, tail: &[u8]) -> Option<Suffix> {
        if req.target_lsn.checked_sub(from)? > MAX_RECORDS {
            return None;
        }
        let queue = self.ranges.get(&(req.collection.clone(), req.range_id))?;
        let mut suffix = Suffix::default();
        let mut bytes = 0;
        let mut next = req.target_lsn;
        for b in queue.iter().rev() {
            if b.last > req.target_lsn {
                continue;
            }
            if b.last != next || b.term == 0 || b.term > req.term || b.epoch == 0 {
                return None;
            }
            // Walk backwards through this owner's local writes, then at
            // most one prefix applied as a mirror of its direct predecessor.
            if b.from_replica {
                if b.epoch.checked_add(1) != Some(req.ownership_epoch) {
                    return None;
                }
                suffix.predecessor_lsn = suffix.predecessor_lsn.max(b.last);
            } else if b.epoch != req.ownership_epoch || suffix.predecessor_lsn != 0 {
                return None;
            }
            suffix.reissue |= b.from_replica || b.term != req.term;
            if next == from {
                return (b.tail.as_slice() == tail).then_some(suffix);
            }
            bytes += b.fragments.len();
            next = b.last.checked_sub(b.records)?;
            if bytes > MAX_SUFFIX || next < from {
                return None;
            }
            suffix.fragments.push(Arc::clone(&b.fragments));
        }
        None
    }

    /// Return the exact contiguous local owner batches `(record_count, fragments)`
    /// for `(collection, range_id)` in `(from_lsn..=target_lsn]` written in the
    /// exact `(epoch, term)` so a newly-snapshotted mirror can catch up live
    /// concurrent writes atomically at cutover without livelocking on busy ranges.
    pub(super) fn delta_after(
        &self,
        collection: &str,
        range_id: u64,
        epoch: u64,
        term: u64,
        from_lsn: u64,
        target_lsn: u64,
    ) -> Option<Vec<(u32, Arc<Vec<u8>>)>> {
        if target_lsn == from_lsn {
            return Some(Vec::new());
        }
        if target_lsn < from_lsn || target_lsn - from_lsn > MAX_RECORDS {
            return None;
        }
        let queue = self.ranges.get(&(collection.to_owned(), range_id))?;
        let mut out = Vec::new();
        let mut bytes = 0usize;
        let mut next = target_lsn;
        for b in queue.iter().rev() {
            if b.last > target_lsn {
                continue;
            }
            if b.last != next || b.from_replica || b.epoch != epoch || b.term != term {
                return None;
            }
            let count = u32::try_from(b.records).ok()?;
            if count == 0 {
                return None;
            }
            bytes = bytes.saturating_add(b.fragments.len());
            if bytes > MAX_SUFFIX {
                return None;
            }
            next = b.last.checked_sub(b.records)?;
            if next < from_lsn {
                return None;
            }
            out.push((count, Arc::clone(&b.fragments)));
            if next == from_lsn {
                out.reverse();
                return Some(out);
            }
        }
        None
    }

    /// Extract the exact contiguous WAL batches `(record_count, fragments)` and
    /// final record BLAKE3 position hash for `(collection, range_id)` in
    /// `(from_lsn..=target_lsn]` for pre-promotion sibling tail-fetch (ADR 0089
    /// Step 5).
    ///
    /// Reuses the bounded contiguous-batch walk of [`Self::delta_after`], while
    /// accepting replica-retained batches (`from_replica == true`) from a
    /// surviving mirror sibling and slicing a coalesced boundary batch that
    /// straddles `from_lsn`. Fails closed on any gap, epoch mismatch, term
    /// regression, missing range, or size/record-count overflow.
    pub(super) fn sibling_delta_after(
        &self,
        donor_node_id: &str,
        candidate_node_id: &str,
        collection: &str,
        range_id: u64,
        epoch: u64,
        min_term: u64,
        max_term: u64,
        from_lsn: u64,
        target_lsn: u64,
    ) -> Result<(Vec<(u32, Arc<Vec<u8>>)>, Option<[u8; 32]>), SiblingTailFetchError> {
        if max_term < min_term || max_term == 0 {
            return Err(SiblingTailFetchError::TermRegression {
                donor_node_id: donor_node_id.to_owned(),
                donor_term: max_term,
                candidate_node_id: candidate_node_id.to_owned(),
                candidate_term: min_term,
            });
        }
        if target_lsn == from_lsn {
            return Ok((Vec::new(), None));
        }
        let unavailable = || SiblingTailFetchError::DonorDeltaUnavailable {
            donor_node_id: donor_node_id.to_owned(),
            collection: collection.to_owned(),
            range_id,
            from_lsn,
            target_lsn,
        };
        let Some(missing) = target_lsn.checked_sub(from_lsn) else {
            return Err(unavailable());
        };
        if missing > MAX_RECORDS {
            return Err(SiblingTailFetchError::TailDeltaExceedsLimit {
                missing_records: missing,
                max_records: MAX_RECORDS,
            });
        }
        let Some(queue) = self.ranges.get(&(collection.to_owned(), range_id)) else {
            return Err(unavailable());
        };

        let mut out: Vec<(u32, Arc<Vec<u8>>)> = Vec::new();
        let mut bytes = 0usize;
        let mut next = target_lsn;
        let mut ceiling_term = max_term;
        let mut final_tail: Option<[u8; 32]> = None;

        for b in queue.iter().rev() {
            if b.last > target_lsn {
                continue;
            }
            if b.last != next {
                return Err(unavailable());
            }
            if b.epoch == 0 || b.epoch != epoch {
                return Err(SiblingTailFetchError::EpochMismatch {
                    candidate_node_id: candidate_node_id.to_owned(),
                    candidate_epoch: epoch,
                    donor_node_id: donor_node_id.to_owned(),
                    donor_epoch: b.epoch,
                });
            }
            let is_tip = final_tail.is_none();
            if b.term == 0
                || b.term < min_term
                || b.term > ceiling_term
                || (is_tip && b.term != max_term)
            {
                return Err(SiblingTailFetchError::TermRegression {
                    donor_node_id: donor_node_id.to_owned(),
                    donor_term: b.term,
                    candidate_node_id: candidate_node_id.to_owned(),
                    candidate_term: if is_tip { max_term } else { min_term },
                });
            }
            if is_tip {
                final_tail = Some(b.tail);
            }
            ceiling_term = b.term;

            let Ok(count) = u32::try_from(b.records) else {
                return Err(unavailable());
            };
            if count == 0 {
                return Err(unavailable());
            }
            let Some(batch_start_prev) = b.last.checked_sub(b.records) else {
                return Err(unavailable());
            };

            if batch_start_prev < from_lsn {
                let (sliced_count, sliced_frags) = slice_straddling_sibling_batch(
                    b,
                    donor_node_id,
                    candidate_node_id,
                    collection,
                    range_id,
                    epoch,
                    min_term,
                    b.term,
                    from_lsn,
                )?;
                bytes = bytes.saturating_add(sliced_frags.len());
                if bytes > MAX_SUFFIX {
                    return Err(unavailable());
                }
                out.push((sliced_count, Arc::new(sliced_frags)));
                out.reverse();
                return Ok((out, final_tail));
            }

            bytes = bytes.saturating_add(b.fragments.len());
            if bytes > MAX_SUFFIX {
                return Err(unavailable());
            }
            out.push((count, Arc::clone(&b.fragments)));
            next = batch_start_prev;
            if next == from_lsn {
                out.reverse();
                return Ok((out, final_tail));
            }
        }
        Err(unavailable())
    }

    /// Frame a [`SiblingTailDelta`] for `plan` using the existing `RDCB`
    /// binary batch framing and BLAKE3 checksum verification.
    pub(super) fn frame_sibling_tail_delta(
        &self,
        plan: &SiblingTailFetchPlan,
    ) -> Result<Option<SiblingTailDelta>, SiblingTailFetchError> {
        let SiblingTailFetchPlan::FetchRequired {
            collection,
            range_id,
            candidate_node_id,
            donor_node_id,
            ownership_epoch,
            candidate_term,
            donor_term,
            from_lsn,
            through_lsn,
            expected_tail_hash_blake3,
        } = plan
        else {
            return Ok(None);
        };

        let (batches, tail_opt) = self.sibling_delta_after(
            donor_node_id,
            candidate_node_id,
            collection,
            *range_id,
            *ownership_epoch,
            *candidate_term,
            *donor_term,
            *from_lsn,
            *through_lsn,
        )?;
        let Some(tail_hash_blake3) = tail_opt else {
            return Err(SiblingTailFetchError::DonorDeltaUnavailable {
                donor_node_id: donor_node_id.clone(),
                collection: collection.clone(),
                range_id: *range_id,
                from_lsn: *from_lsn,
                target_lsn: *through_lsn,
            });
        };
        if let Some(expected) = expected_tail_hash_blake3 {
            if tail_hash_blake3 != *expected {
                return Err(SiblingTailFetchError::ChecksumMismatch {
                    donor_node_id: donor_node_id.clone(),
                    expected: *expected,
                    actual: tail_hash_blake3,
                });
            }
        }
        let total_records: u64 = batches.iter().map(|(c, _)| u64::from(*c)).sum();
        let expected_records = through_lsn.saturating_sub(*from_lsn);
        if total_records == 0 || total_records != expected_records {
            return Err(SiblingTailFetchError::DonorDeltaUnavailable {
                donor_node_id: donor_node_id.clone(),
                collection: collection.clone(),
                range_id: *range_id,
                from_lsn: *from_lsn,
                target_lsn: *through_lsn,
            });
        }
        let record_count = u32::try_from(total_records).map_err(|_| {
            SiblingTailFetchError::TailDeltaExceedsLimit {
                missing_records: total_records,
                max_records: MAX_RECORDS,
            }
        })?;
        let parts: Vec<&[u8]> = batches.iter().map(|(_, frag)| frag.as_slice()).collect();
        let framed_wal = frame_change_record_fragments(
            record_count,
            &parts,
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        );
        let payload_checksum_blake3 = *blake3::hash(&framed_wal).as_bytes();
        Ok(Some(SiblingTailDelta {
            collection: collection.clone(),
            range_id: *range_id,
            donor_node_id: donor_node_id.clone(),
            ownership_epoch: *ownership_epoch,
            from_lsn: *from_lsn,
            through_lsn: *through_lsn,
            record_count,
            framed_wal,
            payload_checksum_blake3,
            tail_hash_blake3,
        }))
    }
}

/// Observed applied cursor state of one reachable surviving replica for a
/// `(collection, range_id)` during pre-promotion sibling tail-fetch planning
/// (ADR 0089 Step 5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SiblingReplicaState {
    pub node_id: String,
    pub ownership_epoch: u64,
    pub applied_term: u64,
    pub applied_lsn: u64,
    pub gap_free: bool,
    pub tail_hash_blake3: Option<[u8; 32]>,
}

/// Pure pre-promotion sibling tail-fetch plan for one `(collection, range_id)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SiblingTailFetchPlan {
    /// Candidate already matches the highest reachable gap-free sibling
    /// `(applied_term, applied_lsn)` — zero-op fast path before promotion.
    UpToDate {
        collection: String,
        range_id: u64,
        candidate_node_id: String,
        ownership_epoch: u64,
        applied_term: u64,
        applied_lsn: u64,
    },
    /// Candidate trails a gap-free surviving sibling and MUST fetch and
    /// atomically apply `(from_lsn + 1)..=through_lsn` from `donor_node_id`
    /// before promotion activates.
    FetchRequired {
        collection: String,
        range_id: u64,
        candidate_node_id: String,
        donor_node_id: String,
        ownership_epoch: u64,
        candidate_term: u64,
        donor_term: u64,
        from_lsn: u64,
        through_lsn: u64,
        expected_tail_hash_blake3: Option<[u8; 32]>,
    },
}

/// Framed, BLAKE3-verified WAL tail transfer bundle extracted from a surviving
/// sibling's [`RecoveryWal`] for `(from_lsn + 1)..=through_lsn`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SiblingTailDelta {
    pub collection: String,
    pub range_id: u64,
    pub donor_node_id: String,
    pub ownership_epoch: u64,
    pub from_lsn: u64,
    pub through_lsn: u64,
    pub record_count: u32,
    pub framed_wal: Vec<u8>,
    pub payload_checksum_blake3: [u8; 32],
    pub tail_hash_blake3: [u8; 32],
}

/// Verified outcome of executing a [`SiblingTailFetchPlan`] against a
/// promotion candidate's storage and logical applier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SiblingTailFetchOutcome {
    pub candidate_node_id: String,
    pub donor_node_id: Option<String>,
    pub records_applied: usize,
    pub converged_term: u64,
    pub converged_lsn: u64,
    pub tail_hash_blake3: Option<[u8; 32]>,
}

/// Fail-closed reason why pre-promotion sibling tail-fetch planning or
/// execution refused to advance the promotion candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SiblingTailFetchError {
    InvalidInput {
        reason: String,
    },
    CandidateNotReachable {
        candidate_node_id: String,
    },
    ReplicaHasGap {
        node_id: String,
        applied_lsn: u64,
    },
    TermRegression {
        donor_node_id: String,
        donor_term: u64,
        candidate_node_id: String,
        candidate_term: u64,
    },
    EpochMismatch {
        candidate_node_id: String,
        candidate_epoch: u64,
        donor_node_id: String,
        donor_epoch: u64,
    },
    ConflictingTailHash {
        term: u64,
        lsn: u64,
        node_a: String,
        node_b: String,
    },
    TailDeltaExceedsLimit {
        missing_records: u64,
        max_records: u64,
    },
    DonorDeltaUnavailable {
        donor_node_id: String,
        collection: String,
        range_id: u64,
        from_lsn: u64,
        target_lsn: u64,
    },
    ChecksumMismatch {
        donor_node_id: String,
        expected: [u8; 32],
        actual: [u8; 32],
    },
    InvalidDeltaPayload {
        reason: String,
    },
    ApplyFailed {
        reason: String,
    },
}

impl std::fmt::Display for SiblingTailFetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInput { reason } => {
                write!(f, "invalid sibling tail-fetch input: {reason}")
            }
            Self::CandidateNotReachable { candidate_node_id } => {
                write!(
                    f,
                    "promotion candidate {candidate_node_id:?} not in reachable replicas"
                )
            }
            Self::ReplicaHasGap {
                node_id,
                applied_lsn,
            } => write!(
                f,
                "surviving replica {node_id:?} reported non-gap-free WAL at LSN {applied_lsn}"
            ),
            Self::TermRegression {
                donor_node_id,
                donor_term,
                candidate_node_id,
                candidate_term,
            } => write!(
                f,
                "term regression between donor {donor_node_id:?} (term {donor_term}) \
                 and candidate {candidate_node_id:?} (term {candidate_term})"
            ),
            Self::EpochMismatch {
                candidate_node_id,
                candidate_epoch,
                donor_node_id,
                donor_epoch,
            } => write!(
                f,
                "ownership epoch mismatch: candidate {candidate_node_id:?} at epoch \
                 {candidate_epoch}, donor {donor_node_id:?} at epoch {donor_epoch}"
            ),
            Self::ConflictingTailHash {
                term,
                lsn,
                node_a,
                node_b,
            } => write!(
                f,
                "conflicting BLAKE3 tail hash at (term {term}, LSN {lsn}) between \
                 {node_a:?} and {node_b:?}"
            ),
            Self::TailDeltaExceedsLimit {
                missing_records,
                max_records,
            } => write!(
                f,
                "missing sibling tail {missing_records} records exceeds limit {max_records}"
            ),
            Self::DonorDeltaUnavailable {
                donor_node_id,
                collection,
                range_id,
                from_lsn,
                target_lsn,
            } => write!(
                f,
                "donor {donor_node_id:?} cannot supply contiguous WAL delta \
                 ({from_lsn}..={target_lsn}] for {collection:?} range {range_id}"
            ),
            Self::ChecksumMismatch { donor_node_id, .. } => write!(
                f,
                "BLAKE3 checksum mismatch on sibling WAL delta from {donor_node_id:?}"
            ),
            Self::InvalidDeltaPayload { reason } => {
                write!(f, "invalid sibling WAL delta payload: {reason}")
            }
            Self::ApplyFailed { reason } => {
                write!(f, "failed to apply sibling WAL tail delta: {reason}")
            }
        }
    }
}

impl std::error::Error for SiblingTailFetchError {}

/// Pure pre-promotion sibling tail-fetch planner (ADR 0089 Step 5).
///
/// Inspects `(node_id, applied_term, applied_lsn, gap_free)` across all
/// reachable surviving replicas for `(collection, range_id)`, selects the
/// highest `(applied_term, applied_lsn)` gap-free donor sibling, and either
/// returns [`SiblingTailFetchPlan::UpToDate`] (zero-op fast path) or emits
/// [`SiblingTailFetchPlan::FetchRequired`] for `(candidate_lsn + 1)..=donor_lsn`.
///
/// Fails closed if any reachable replica reports `!gap_free`, conflicting
/// BLAKE3 tail hashes at the same `(term, lsn)`, epoch mismatch, term
/// regression, or a delta exceeding [`MAX_RECORDS`].
pub(crate) fn plan_sibling_tail_fetch(
    collection: &str,
    range_id: u64,
    candidate_node_id: &str,
    reachable_replicas: &[SiblingReplicaState],
) -> Result<SiblingTailFetchPlan, SiblingTailFetchError> {
    if collection.trim().is_empty() {
        return Err(SiblingTailFetchError::InvalidInput {
            reason: "collection must not be empty".to_owned(),
        });
    }
    if candidate_node_id.trim().is_empty() {
        return Err(SiblingTailFetchError::InvalidInput {
            reason: "candidate_node_id must not be empty".to_owned(),
        });
    }
    if reachable_replicas.is_empty() {
        return Err(SiblingTailFetchError::CandidateNotReachable {
            candidate_node_id: candidate_node_id.to_owned(),
        });
    }

    let mut seen_nodes: BTreeSet<&str> = BTreeSet::new();
    let mut seen_hashes: BTreeMap<(u64, u64), (&str, [u8; 32])> = BTreeMap::new();
    for replica in reachable_replicas {
        if replica.node_id.trim().is_empty() {
            return Err(SiblingTailFetchError::InvalidInput {
                reason: "reachable replica node_id must not be empty".to_owned(),
            });
        }
        if !seen_nodes.insert(replica.node_id.as_str()) {
            return Err(SiblingTailFetchError::InvalidInput {
                reason: format!("duplicate reachable replica {:?}", replica.node_id),
            });
        }
        if replica.ownership_epoch == 0 {
            return Err(SiblingTailFetchError::InvalidInput {
                reason: format!(
                    "replica {:?} reported zero ownership_epoch",
                    replica.node_id
                ),
            });
        }
        if replica.applied_lsn > 0 && replica.applied_term == 0 {
            return Err(SiblingTailFetchError::InvalidInput {
                reason: format!(
                    "replica {:?} reported applied_lsn {} with zero applied_term",
                    replica.node_id, replica.applied_lsn
                ),
            });
        }
        if !replica.gap_free {
            return Err(SiblingTailFetchError::ReplicaHasGap {
                node_id: replica.node_id.clone(),
                applied_lsn: replica.applied_lsn,
            });
        }
        if let Some(hash) = replica.tail_hash_blake3 {
            let key = (replica.applied_term, replica.applied_lsn);
            if let Some(&(first_node, first_hash)) = seen_hashes.get(&key) {
                if first_hash != hash {
                    return Err(SiblingTailFetchError::ConflictingTailHash {
                        term: replica.applied_term,
                        lsn: replica.applied_lsn,
                        node_a: first_node.to_owned(),
                        node_b: replica.node_id.clone(),
                    });
                }
            } else {
                seen_hashes.insert(key, (replica.node_id.as_str(), hash));
            }
        }
    }

    let candidate = reachable_replicas
        .iter()
        .find(|r| r.node_id == candidate_node_id)
        .ok_or_else(|| SiblingTailFetchError::CandidateNotReachable {
            candidate_node_id: candidate_node_id.to_owned(),
        })?;

    let donor = reachable_replicas
        .iter()
        .max_by(|left, right| {
            left.applied_term
                .cmp(&right.applied_term)
                .then_with(|| left.applied_lsn.cmp(&right.applied_lsn))
                .then_with(|| {
                    (left.node_id == candidate_node_id).cmp(&(right.node_id == candidate_node_id))
                })
                .then_with(|| right.node_id.cmp(&left.node_id))
        })
        .expect("invariant: reachable_replicas is non-empty");

    if donor.ownership_epoch != candidate.ownership_epoch {
        return Err(SiblingTailFetchError::EpochMismatch {
            candidate_node_id: candidate.node_id.clone(),
            candidate_epoch: candidate.ownership_epoch,
            donor_node_id: donor.node_id.clone(),
            donor_epoch: donor.ownership_epoch,
        });
    }

    if donor.node_id == candidate.node_id
        || (candidate.applied_term == donor.applied_term
            && candidate.applied_lsn == donor.applied_lsn)
    {
        assert_eq!(
            (candidate.applied_term, candidate.applied_lsn),
            (donor.applied_term, donor.applied_lsn),
            "invariant: UpToDate candidate matches highest surviving sibling"
        );
        return Ok(SiblingTailFetchPlan::UpToDate {
            collection: collection.to_owned(),
            range_id,
            candidate_node_id: candidate.node_id.clone(),
            ownership_epoch: candidate.ownership_epoch,
            applied_term: candidate.applied_term,
            applied_lsn: candidate.applied_lsn,
        });
    }

    if donor.applied_term < candidate.applied_term || candidate.applied_lsn >= donor.applied_lsn {
        return Err(SiblingTailFetchError::TermRegression {
            donor_node_id: donor.node_id.clone(),
            donor_term: donor.applied_term,
            candidate_node_id: candidate.node_id.clone(),
            candidate_term: candidate.applied_term,
        });
    }

    let missing_records = donor.applied_lsn - candidate.applied_lsn;
    if missing_records > MAX_RECORDS {
        return Err(SiblingTailFetchError::TailDeltaExceedsLimit {
            missing_records,
            max_records: MAX_RECORDS,
        });
    }

    Ok(SiblingTailFetchPlan::FetchRequired {
        collection: collection.to_owned(),
        range_id,
        candidate_node_id: candidate.node_id.clone(),
        donor_node_id: donor.node_id.clone(),
        ownership_epoch: candidate.ownership_epoch,
        candidate_term: candidate.applied_term,
        donor_term: donor.applied_term,
        from_lsn: candidate.applied_lsn,
        through_lsn: donor.applied_lsn,
        expected_tail_hash_blake3: donor.tail_hash_blake3,
    })
}

fn record_matches_range_collection(rec: &ChangeRecord, collection: &str, range_id: u64) -> bool {
    if rec.range_id != Some(range_id) {
        return false;
    }
    if rec.collection == collection {
        return true;
    }
    rec.op_dedup_payload()
        .is_some_and(|(target, rid, _)| target == collection && rid == range_id)
}

fn validate_sibling_record_shape(rec: &ChangeRecord) -> Result<(), SiblingTailFetchError> {
    if rec.old_key.is_some() || rec.publication.is_some() || rec.entity_kind == RANGE_METRICS_KIND {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!(
                "unsupported sibling delta record metadata at LSN {}",
                rec.lsn
            ),
        });
    }
    let shape_ok = match rec.operation {
        ChangeOperation::Insert | ChangeOperation::Update => {
            rec.entity_bytes.is_some() && rec.refresh_records.is_none()
        }
        ChangeOperation::Delete => rec.entity_bytes.is_none() && rec.refresh_records.is_none(),
        ChangeOperation::Transaction => rec.refresh_records.is_some(),
        _ => false,
    };
    if !shape_ok {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!(
                "invalid sibling delta operation {:?} payload at LSN {}",
                rec.operation, rec.lsn
            ),
        });
    }
    Ok(())
}

fn slice_straddling_sibling_batch(
    batch: &Batch,
    donor_node_id: &str,
    candidate_node_id: &str,
    collection: &str,
    range_id: u64,
    epoch: u64,
    min_term: u64,
    expected_term: u64,
    from_lsn: u64,
) -> Result<(u32, Vec<u8>), SiblingTailFetchError> {
    let unavailable = || SiblingTailFetchError::DonorDeltaUnavailable {
        donor_node_id: donor_node_id.to_owned(),
        collection: collection.to_owned(),
        range_id,
        from_lsn,
        target_lsn: batch.last,
    };
    if batch.fragments.len() > MAX_SUFFIX {
        return Err(unavailable());
    }
    let Ok(count) = u32::try_from(batch.records) else {
        return Err(unavailable());
    };
    let Some(batch_start_prev) = batch.last.checked_sub(batch.records) else {
        return Err(unavailable());
    };
    let framed = frame_change_record_fragments(count, &[batch.fragments.as_slice()], usize::MAX);
    let records = decode_change_batch_binary(&framed).map_err(|reason| {
        SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!("failed to decode straddling sibling batch: {reason}"),
        }
    })?;
    if u64::try_from(records.len()).ok() != Some(batch.records) {
        return Err(unavailable());
    }
    for (offset, rec) in records.iter().enumerate() {
        let Ok(offset_u64) = u64::try_from(offset) else {
            return Err(unavailable());
        };
        let Some(expected_lsn) = batch_start_prev
            .checked_add(offset_u64)
            .and_then(|v| v.checked_add(1))
        else {
            return Err(unavailable());
        };
        if rec.lsn != expected_lsn || !record_matches_range_collection(rec, collection, range_id) {
            return Err(unavailable());
        }
        if rec.ownership_epoch != Some(epoch) {
            return Err(SiblingTailFetchError::EpochMismatch {
                candidate_node_id: candidate_node_id.to_owned(),
                candidate_epoch: epoch,
                donor_node_id: donor_node_id.to_owned(),
                donor_epoch: rec.ownership_epoch.unwrap_or(0),
            });
        }
        if rec.term == 0 || rec.term < min_term || rec.term > expected_term {
            return Err(SiblingTailFetchError::TermRegression {
                donor_node_id: donor_node_id.to_owned(),
                donor_term: rec.term,
                candidate_node_id: candidate_node_id.to_owned(),
                candidate_term: min_term,
            });
        }
    }
    let Some(skip_u64) = from_lsn.checked_sub(batch_start_prev) else {
        return Err(unavailable());
    };
    let Ok(skip) = usize::try_from(skip_u64) else {
        return Err(unavailable());
    };
    if skip == 0 || skip >= records.len() {
        return Err(unavailable());
    }
    let suffix = &records[skip..];
    let Ok(suffix_count) = u32::try_from(suffix.len()) else {
        return Err(unavailable());
    };
    let suffix_frags = encode_change_record_fragments(suffix);
    Ok((suffix_count, suffix_frags))
}

fn validate_sibling_rdcb_envelope(
    framed_wal: &[u8],
    expected_count: u64,
) -> Result<(), SiblingTailFetchError> {
    if framed_wal.len() > MAX_SUFFIX + 14 {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!(
                "framed sibling delta size {} exceeds limit {}",
                framed_wal.len(),
                MAX_SUFFIX + 14
            ),
        });
    }
    let header_count = framed_wal
        .get(6..10)
        .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
        .map(|bytes| u64::from(u32::from_le_bytes(bytes)))
        .ok_or_else(|| SiblingTailFetchError::InvalidDeltaPayload {
            reason: "framed sibling delta shorter than 10-byte RDCB header".to_owned(),
        })?;
    if header_count != expected_count {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!("RDCB header record count {header_count} != expected {expected_count}"),
        });
    }
    if framed_wal[5] != 0 {
        let uncompressed = framed_wal
            .get(10..14)
            .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
            .map(|bytes| usize::try_from(u32::from_le_bytes(bytes)).unwrap_or(usize::MAX))
            .ok_or_else(|| SiblingTailFetchError::InvalidDeltaPayload {
                reason: "compressed sibling delta missing uncompressed length".to_owned(),
            })?;
        if uncompressed > MAX_SUFFIX {
            return Err(SiblingTailFetchError::InvalidDeltaPayload {
                reason: format!(
                    "compressed sibling delta claims {uncompressed} bytes (> {MAX_SUFFIX})"
                ),
            });
        }
    }
    Ok(())
}

/// Validate framing bounds, BLAKE3 payload checksum, RDCB decode, exact range
/// authority, monotonic terms, contiguous LSNs `(from_lsn + 1)..=through_lsn`,
/// and final-record BLAKE3 position hash before mutating candidate storage.
pub(crate) fn decode_and_verify_sibling_tail_delta(
    plan: &SiblingTailFetchPlan,
    delta: &SiblingTailDelta,
) -> Result<Vec<ChangeRecord>, SiblingTailFetchError> {
    let SiblingTailFetchPlan::FetchRequired {
        collection,
        range_id,
        candidate_node_id,
        donor_node_id,
        ownership_epoch,
        candidate_term,
        donor_term,
        from_lsn,
        through_lsn,
        expected_tail_hash_blake3,
    } = plan
    else {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: "unexpected sibling delta for up-to-date plan".to_owned(),
        });
    };

    if *donor_term < *candidate_term || *donor_term == 0 {
        return Err(SiblingTailFetchError::TermRegression {
            donor_node_id: donor_node_id.clone(),
            donor_term: *donor_term,
            candidate_node_id: candidate_node_id.clone(),
            candidate_term: *candidate_term,
        });
    }
    if delta.donor_node_id != *donor_node_id
        || delta.collection != *collection
        || delta.range_id != *range_id
        || delta.from_lsn != *from_lsn
        || delta.through_lsn != *through_lsn
    {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: "sibling delta envelope does not match planned range or LSN window".to_owned(),
        });
    }
    if delta.ownership_epoch != *ownership_epoch {
        return Err(SiblingTailFetchError::EpochMismatch {
            candidate_node_id: candidate_node_id.clone(),
            candidate_epoch: *ownership_epoch,
            donor_node_id: donor_node_id.clone(),
            donor_epoch: delta.ownership_epoch,
        });
    }
    let expected_count = through_lsn
        .checked_sub(*from_lsn)
        .filter(|&n| n > 0)
        .ok_or_else(|| SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!("invalid sibling delta LSN span ({from_lsn}..={through_lsn}]"),
        })?;
    if expected_count > MAX_RECORDS {
        return Err(SiblingTailFetchError::TailDeltaExceedsLimit {
            missing_records: expected_count,
            max_records: MAX_RECORDS,
        });
    }
    if u64::from(delta.record_count) != expected_count {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!(
                "sibling delta record_count {} != expected {expected_count}",
                delta.record_count
            ),
        });
    }

    let actual_payload_checksum = *blake3::hash(&delta.framed_wal).as_bytes();
    if actual_payload_checksum != delta.payload_checksum_blake3 {
        return Err(SiblingTailFetchError::ChecksumMismatch {
            donor_node_id: donor_node_id.clone(),
            expected: delta.payload_checksum_blake3,
            actual: actual_payload_checksum,
        });
    }
    validate_sibling_rdcb_envelope(&delta.framed_wal, expected_count)?;

    let records = decode_change_batch_binary(&delta.framed_wal).map_err(|reason| {
        SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!("RDCB decode failed: {reason}"),
        }
    })?;
    if u64::try_from(records.len()).ok() != Some(expected_count) {
        return Err(SiblingTailFetchError::InvalidDeltaPayload {
            reason: format!(
                "decoded {} sibling delta records, expected {expected_count}",
                records.len()
            ),
        });
    }

    let mut prev_term = *candidate_term;
    for (offset, rec) in records.iter().enumerate() {
        let offset_u64 =
            u64::try_from(offset).map_err(|_| SiblingTailFetchError::InvalidDeltaPayload {
                reason: "record offset overflow".to_owned(),
            })?;
        let expected_lsn = from_lsn
            .checked_add(offset_u64)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| SiblingTailFetchError::InvalidDeltaPayload {
                reason: "expected LSN overflow".to_owned(),
            })?;
        if rec.lsn != expected_lsn {
            return Err(SiblingTailFetchError::InvalidDeltaPayload {
                reason: format!(
                    "non-contiguous sibling delta LSN: expected {expected_lsn}, got {}",
                    rec.lsn
                ),
            });
        }
        if !record_matches_range_collection(rec, collection, *range_id) {
            return Err(SiblingTailFetchError::InvalidDeltaPayload {
                reason: format!(
                    "sibling delta record at LSN {} targeted collection {:?} range {:?}",
                    rec.lsn, rec.collection, rec.range_id
                ),
            });
        }
        if rec.ownership_epoch != Some(*ownership_epoch) {
            return Err(SiblingTailFetchError::EpochMismatch {
                candidate_node_id: candidate_node_id.clone(),
                candidate_epoch: *ownership_epoch,
                donor_node_id: donor_node_id.clone(),
                donor_epoch: rec.ownership_epoch.unwrap_or(0),
            });
        }
        if rec.term == 0 || rec.term < prev_term || rec.term > *donor_term {
            return Err(SiblingTailFetchError::TermRegression {
                donor_node_id: donor_node_id.clone(),
                donor_term: rec.term,
                candidate_node_id: candidate_node_id.clone(),
                candidate_term: prev_term,
            });
        }
        prev_term = rec.term;
        validate_sibling_record_shape(rec)?;
    }

    let last_rec = records
        .last()
        .expect("invariant: expected_count > 0 guarantees non-empty records");
    if last_rec.term != *donor_term {
        return Err(SiblingTailFetchError::TermRegression {
            donor_node_id: donor_node_id.clone(),
            donor_term: last_rec.term,
            candidate_node_id: candidate_node_id.clone(),
            candidate_term: *donor_term,
        });
    }
    let actual_tail = crate::replication::logical::range_position_hash(last_rec);
    if actual_tail != delta.tail_hash_blake3 {
        return Err(SiblingTailFetchError::ChecksumMismatch {
            donor_node_id: donor_node_id.clone(),
            expected: delta.tail_hash_blake3,
            actual: actual_tail,
        });
    }
    if let Some(expected_tail) = expected_tail_hash_blake3 {
        if actual_tail != *expected_tail {
            return Err(SiblingTailFetchError::ChecksumMismatch {
                donor_node_id: donor_node_id.clone(),
                expected: *expected_tail,
                actual: actual_tail,
            });
        }
    }
    Ok(records)
}

fn apply_sibling_tail_delta_with_records(
    plan: &SiblingTailFetchPlan,
    delta: Option<&SiblingTailDelta>,
    candidate_db: &crate::storage::RedDB,
    candidate_applier: &LogicalChangeApplier,
) -> Result<(SiblingTailFetchOutcome, Vec<ChangeRecord>), SiblingTailFetchError> {
    match plan {
        SiblingTailFetchPlan::UpToDate {
            candidate_node_id,
            applied_term,
            applied_lsn,
            ..
        } => {
            if delta.is_some() {
                return Err(SiblingTailFetchError::InvalidDeltaPayload {
                    reason: "up-to-date sibling tail plan does not accept a delta".to_owned(),
                });
            }
            let current_lsn = candidate_applier.last_applied_lsn();
            if current_lsn != *applied_lsn {
                return Err(SiblingTailFetchError::InvalidInput {
                    reason: format!(
                        "candidate applier LSN {current_lsn} != planned LSN {applied_lsn}"
                    ),
                });
            }
            Ok((
                SiblingTailFetchOutcome {
                    candidate_node_id: candidate_node_id.clone(),
                    donor_node_id: None,
                    records_applied: 0,
                    converged_term: *applied_term,
                    converged_lsn: *applied_lsn,
                    tail_hash_blake3: None,
                },
                Vec::new(),
            ))
        }
        SiblingTailFetchPlan::FetchRequired {
            collection,
            range_id,
            candidate_node_id,
            donor_node_id,
            ownership_epoch,
            candidate_term,
            donor_term,
            from_lsn,
            through_lsn,
            ..
        } => {
            let Some(delta) = delta else {
                return Err(SiblingTailFetchError::DonorDeltaUnavailable {
                    donor_node_id: donor_node_id.clone(),
                    collection: collection.clone(),
                    range_id: *range_id,
                    from_lsn: *from_lsn,
                    target_lsn: *through_lsn,
                });
            };
            let current_lsn = candidate_applier.last_applied_lsn();
            if current_lsn != *from_lsn {
                return Err(SiblingTailFetchError::InvalidInput {
                    reason: format!(
                        "candidate applier LSN {current_lsn} != planned from_lsn {from_lsn}"
                    ),
                });
            }
            let current_term = candidate_applier.last_applied_term();
            if current_term > *donor_term {
                return Err(SiblingTailFetchError::TermRegression {
                    donor_node_id: donor_node_id.clone(),
                    donor_term: *donor_term,
                    candidate_node_id: candidate_node_id.clone(),
                    candidate_term: current_term,
                });
            }

            let records = decode_and_verify_sibling_tail_delta(plan, delta)?;
            let authority = RangeAuthority {
                range_id: *range_id,
                min_term: (*candidate_term).max(current_term),
                min_ownership_epoch: *ownership_epoch,
            };
            let applied = candidate_applier
                .apply_range_batch(candidate_db, &records, &authority)
                .map_err(|err| SiblingTailFetchError::ApplyFailed {
                    reason: err.to_string(),
                })?;

            assert_eq!(
                candidate_applier.last_applied_lsn(),
                *through_lsn,
                "invariant: candidate applier must reach donor LSN before promotion"
            );
            assert_eq!(
                candidate_applier.last_applied_term(),
                *donor_term,
                "invariant: candidate applier must reach donor term before promotion"
            );

            Ok((
                SiblingTailFetchOutcome {
                    candidate_node_id: candidate_node_id.clone(),
                    donor_node_id: Some(donor_node_id.clone()),
                    records_applied: applied,
                    converged_term: *donor_term,
                    converged_lsn: *through_lsn,
                    tail_hash_blake3: Some(delta.tail_hash_blake3),
                },
                records,
            ))
        }
    }
}

/// Atomically verify and apply a pre-framed [`SiblingTailDelta`] onto a
/// promotion candidate's storage and logical applier before promotion activates.
pub(crate) fn apply_sibling_tail_delta(
    plan: &SiblingTailFetchPlan,
    delta: Option<&SiblingTailDelta>,
    candidate_db: &crate::storage::RedDB,
    candidate_applier: &LogicalChangeApplier,
) -> Result<SiblingTailFetchOutcome, SiblingTailFetchError> {
    let (outcome, _) =
        apply_sibling_tail_delta_with_records(plan, delta, candidate_db, candidate_applier)?;
    Ok(outcome)
}

/// Bounded end-to-end pre-promotion sibling tail-fetch (ADR 0089 Step 5):
/// extracts the contiguous missing tail `(from_lsn + 1)..=through_lsn` from
/// `donor_wal` via the `RecoveryWal::delta_after` framing & BLAKE3 checksum
/// path and applies it atomically to `candidate_db` / `candidate_applier`.
pub(super) fn fetch_and_apply_sibling_tail(
    plan: &SiblingTailFetchPlan,
    donor_wal: &RecoveryWal,
    candidate_db: &crate::storage::RedDB,
    candidate_applier: &LogicalChangeApplier,
) -> Result<SiblingTailFetchOutcome, SiblingTailFetchError> {
    let delta = donor_wal.frame_sibling_tail_delta(plan)?;
    apply_sibling_tail_delta(plan, delta.as_ref(), candidate_db, candidate_applier)
}

fn entity_kind_matches_data(entity: &crate::storage::UnifiedEntity) -> bool {
    matches!(
        (&entity.kind, &entity.data),
        (
            crate::storage::EntityKind::TableRow { .. },
            crate::storage::EntityData::Row(_)
        ) | (
            crate::storage::EntityKind::TimeSeriesPoint(_),
            crate::storage::EntityData::TimeSeries(_)
        ) | (
            crate::storage::EntityKind::Vector { .. },
            crate::storage::EntityData::Vector(_)
        ) | (
            crate::storage::EntityKind::GraphNode(_),
            crate::storage::EntityData::Node(_)
        ) | (
            crate::storage::EntityKind::GraphEdge(_),
            crate::storage::EntityData::Edge(_)
        ) | (
            crate::storage::EntityKind::QueueMessage { .. },
            crate::storage::EntityData::QueueMessage(_)
        )
    )
}

/// Admissible live, unbranched entities for WAL-delta recovery and digest
/// verification across all 6 `EntityKind` variants (backing all 11 RedDB data
/// models: SQL Table, Hypertable, Document, KV, Config, Probabilistic,
/// TimeSeries, Vector, Graph Node/Edge, and Queue).
///
/// Soundness invariants enforced for every allowed kind:
/// - `entity.kind.collection() == collection` pins the entity to this collection.
/// - `entity_kind_matches_data` ensures kind/data variant consistency.
/// - `entity.logical_id() == entity.id` excludes MVCC versioned successors whose
///   supersession could touch a different physical ID (admitted separately on
///   exact-authority position-anchored WAL resume).
/// - `entity.xmax == 0` excludes tombstones and deleted versions.
/// - `entity.branch_version().is_none()` excludes branched V14 provenance rows.
/// - Prometheus remote-write metrics (`__reddb_kind`) use the legacy V10 codec
///   and remain excluded from V11..V14 digest recovery.
fn plain_entity(entity: &crate::storage::UnifiedEntity, collection: &str) -> bool {
    if entity.kind.collection() != collection
        || !entity_kind_matches_data(entity)
        || entity.logical_id() != entity.id
        || entity.xmax != 0
        || entity.branch_version().is_some()
    {
        return false;
    }
    if let crate::storage::EntityData::TimeSeries(point) = &entity.data {
        if point.tags.contains_key("__reddb_kind") {
            return false;
        }
    }
    true
}

fn plain_row(row: &ChangeRecord, version: u32) -> Option<crate::storage::UnifiedEntity> {
    let entity = UnifiedStore::deserialize_entity(row.entity_bytes.as_deref()?, version).ok()?;
    if entity.id.raw() != row.entity_id || !plain_entity(&entity, &row.collection) {
        return None;
    }
    // Cross-node TimeSeries WAL payloads must carry inline tags (series_id == None)
    // because series IDs are node-local dictionary indices.
    if let crate::storage::EntityData::TimeSeries(point) = &entity.data {
        if point.series_id.is_some() {
            return None;
        }
    }
    Some(entity)
}

fn meaningful_metadata(value: &Option<ChangeRecordJsonValue>) -> Option<&ChangeRecordJsonValue> {
    value.as_ref().filter(
        |value| !matches!(value, ChangeRecordJsonValue::Object(fields) if fields.is_empty()),
    )
}

fn digests(
    runtime: &RedDBRuntime,
    rows: &[ChangeRecord],
    inserted: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    // Decode rows using the local store format version they were serialized
    // with (e.g. V11 vs V14 differ in TimeSeries fields layout), then normalize
    // and hash every entity in canonical `STORE_VERSION_CURRENT` inside `row_hash`.
    let version = runtime.db().store().format_version();
    let entities = rows
        .iter()
        .map(|row| Some((plain_row(row, version)?, &row.metadata)));
    digest_entities(runtime, entities, inserted)
}

// Replay assigns a local xmin and each segment assigns its own sequence
// number on insertion. Normalize only these two fields of a committed image
// on a disposable copy. Neither the WAL nor the stored row is modified.
fn digest_entities<M: std::borrow::Borrow<Option<ChangeRecordJsonValue>>>(
    runtime: &RedDBRuntime,
    rows: impl Iterator<Item = Option<(crate::storage::UnifiedEntity, M)>>,
    inserted: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut sorted = BTreeMap::new();
    let mut bytes = Vec::new();
    for row in rows {
        let (entity, metadata) = row?;
        let id = entity.id.raw();
        let hash = row_hash(runtime, entity, metadata.borrow(), &mut bytes)?;
        if sorted.insert(id, hash).is_some() {
            return None;
        }
    }
    fold_hashes(sorted, inserted)
}

fn row_hash(
    runtime: &RedDBRuntime,
    mut entity: crate::storage::UnifiedEntity,
    metadata: &Option<ChangeRecordJsonValue>,
    bytes: &mut Vec<u8>,
) -> Option<blake3::Hash> {
    let manager = runtime.snapshot_manager();
    if manager.is_active(entity.xmin) || manager.is_aborted(entity.xmin) {
        return None;
    }
    // Callers must resolve interned TimeSeries series IDs to inline tags before
    // hashing so independent nodes with different local series dictionaries
    // compute identical BLAKE3 digests.
    if let crate::storage::EntityData::TimeSeries(point) = &entity.data {
        if point.series_id.is_some() {
            return None;
        }
    }
    entity.set_xmin(0);
    entity.sequence_id = 0;
    let mut hash = blake3::Hasher::new();
    bytes.clear();
    UnifiedStore::write_entity_binary(bytes, &entity, reddb_file::STORE_VERSION_CURRENT);
    hash.update(&(bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
    bytes.clear();
    // The paged record codec omits an empty metadata map.
    serde_json::to_writer(&mut *bytes, &meaningful_metadata(metadata)).ok()?;
    hash.update(bytes);
    Some(hash.finalize())
}

fn fold_hashes(
    sorted: BTreeMap<u64, blake3::Hash>,
    inserted: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    if !inserted.iter().all(|id| sorted.contains_key(id)) {
        return None;
    }
    let mut base = blake3::Hasher::new();
    let mut target = blake3::Hasher::new();
    for (id, hash) in sorted {
        if !inserted.contains(&id) {
            base.update(hash.as_bytes());
        }
        target.update(hash.as_bytes());
    }
    Some((
        base.finalize().as_bytes().to_vec(),
        target.finalize().as_bytes().to_vec(),
    ))
}

fn decode_suffix(req: &ClusterRangeWalRequest) -> Option<(Vec<ChangeRecord>, BTreeSet<u64>)> {
    let (rows, ids) = checked_suffix(req, 0)?;
    rows.iter()
        .all(|r| r.term == req.term)
        .then_some((rows, ids))
}

// Only the current owner can reissue its *local* retained inserts after a
// control election. A promoted mirror may also supply its applied prefix
// from the immediately preceding epoch. Incoming RPCs remain strict.
fn owner_suffix(
    req: &mut ClusterRangeWalRequest,
    snapshot: &[ChangeRecord],
    predecessor_lsn: u64,
    version: u32,
) -> Option<BTreeSet<u64>> {
    let checked = checked_suffix(req, predecessor_lsn)?;
    finish_owner_suffix(req, snapshot, predecessor_lsn, version, checked)
}

fn finish_owner_suffix(
    req: &mut ClusterRangeWalRequest,
    snapshot: &[ChangeRecord],
    predecessor_lsn: u64,
    version: u32,
    (mut rows, ids): (Vec<ChangeRecord>, BTreeSet<u64>),
) -> Option<BTreeSet<u64>> {
    if predecessor_lsn == 0 && rows.iter().all(|r| r.term == req.term) {
        return Some(ids);
    }
    // checked_suffix only admits updates after an insert in this suffix.
    // Require both the insert and every replay to match the captured image.
    let images: BTreeMap<_, _> = snapshot
        .iter()
        .filter(|r| ids.contains(&r.entity_id))
        .map(|r| (r.entity_id, r))
        .collect();
    for row in &mut rows {
        let image = images.get(&row.entity_id)?;
        if row.term == 0
            || row.term > req.term
            || image.term != req.term
            || (image.entity_kind == RANGE_METRICS_KIND) != (row.entity_kind == RANGE_METRICS_KIND)
            || (image.entity_kind == "queue_message") != (row.entity_kind == "queue_message")
            || image.ownership_epoch != Some(req.ownership_epoch)
        {
            return None;
        }
        if row.lsn <= predecessor_lsn {
            // The promoted copy assigned local MVCC and sequence numbers.
            // Compare every other field, then ship the current owner's image.
            let mut old = plain_row(row, version)?;
            let current = plain_row(image, version)?;
            old.set_xmin(current.xmin);
            old.sequence_id = current.sequence_id;
            if UnifiedStore::serialize_entity(&old, reddb_file::STORE_VERSION_CURRENT)
                != UnifiedStore::serialize_entity(&current, reddb_file::STORE_VERSION_CURRENT)
                || meaningful_metadata(&image.metadata) != meaningful_metadata(&row.metadata)
            {
                return None;
            }
            row.ownership_epoch = image.ownership_epoch;
            row.entity_bytes.clone_from(&image.entity_bytes);
            row.metadata.clone_from(&image.metadata);
        } else if image.entity_bytes != row.entity_bytes || image.metadata != row.metadata {
            return None;
        }
        row.term = req.term;
    }
    req.wal = encode_change_batch_binary(&rows);
    decode_suffix(req).map(|(_, ids)| ids)
}

fn checked_suffix(
    req: &ClusterRangeWalRequest,
    predecessor_lsn: u64,
) -> Option<(Vec<ChangeRecord>, BTreeSet<u64>)> {
    let count = req.target_lsn.checked_sub(req.base_lsn)?;
    // Check the RDCB envelope before allowing allocation/decompression.
    if count > MAX_RECORDS
        || req.wal.len() > MAX_SUFFIX + 14
        || u32::from_le_bytes(req.wal.get(6..10)?.try_into().ok()?) as u64 != count
        || (req.wal[5] != 0
            && u32::from_le_bytes(req.wal.get(10..14)?.try_into().ok()?) as usize > MAX_SUFFIX)
    {
        return None;
    }
    #[cfg(test)]
    tests::SUFFIX_DECODES.with(|count| count.set(count.get() + 1));
    let rows = decode_change_batch_binary(&req.wal).ok()?;
    let mut inserted = BTreeSet::new();
    for (offset, r) in rows.iter().enumerate() {
        if r.collection != req.collection
            || r.range_id != Some(req.range_id)
            || r.ownership_epoch
                != Some(if r.lsn <= predecessor_lsn {
                    req.ownership_epoch
                        .checked_sub(1)
                        .filter(|&epoch| epoch > 0)?
                } else {
                    req.ownership_epoch
                })
            || r.lsn != req.base_lsn + offset as u64 + 1
            || r.entity_bytes.is_none()
            || r.old_key.is_some()
            || r.publication.is_some()
            || r.refresh_records.is_some()
            || r.entity_kind == RANGE_METRICS_KIND
        {
            return None;
        }
        match r.operation {
            ChangeOperation::Insert if inserted.insert(r.entity_id) => (),
            // A replay of an insert may re-publish its image as an update.
            ChangeOperation::Update if inserted.contains(&r.entity_id) => (),
            _ => return None,
        }
    }
    Some((rows, inserted))
}

/// Decode and validate a position-anchored WAL suffix for an exact-authority
/// (`held.epoch == req.ownership_epoch && held.term == req.term`) resume.
///
/// Soundness: unlike digest-only `try_range_wal`, the receiver already proved
/// via its atomically-committed `RangeCursor` (`held.lsn == req.base_lsn`,
/// `held.tail == req.base_digest`) that its storage through `base_lsn` is
/// bit-for-bit identical to the owner's WAL prefix, and the owner proved every
/// batch in `(base_lsn..=target_lsn]` is contiguous in the exact same
/// `(epoch, term)`. Replaying `Insert`, `Update` (including MVCC table-row
/// updates), and `Delete` through `apply_range_batch` therefore executes the
/// exact same state transitions as uninterrupted live replication.
fn decode_position_suffix(req: &ClusterRangeWalRequest) -> Option<Vec<ChangeRecord>> {
    let count = req.target_lsn.checked_sub(req.base_lsn)?;
    if count > MAX_RECORDS
        || req.wal.len() > MAX_SUFFIX + 14
        || u32::from_le_bytes(req.wal.get(6..10)?.try_into().ok()?) as u64 != count
        || (req.wal[5] != 0
            && u32::from_le_bytes(req.wal.get(10..14)?.try_into().ok()?) as usize > MAX_SUFFIX)
    {
        return None;
    }
    #[cfg(test)]
    tests::SUFFIX_DECODES.with(|count| count.set(count.get() + 1));
    let rows = decode_change_batch_binary(&req.wal).ok()?;
    if rows.len() as u64 != count {
        return None;
    }
    for (offset, r) in rows.iter().enumerate() {
        if r.collection != req.collection
            || r.range_id != Some(req.range_id)
            || r.ownership_epoch != Some(req.ownership_epoch)
            || r.term != req.term
            || r.lsn != req.base_lsn + offset as u64 + 1
            || r.entity_id == 0
            || r.old_key.is_some()
            || r.publication.is_some()
            || r.refresh_records.is_some()
            || r.entity_kind == RANGE_METRICS_KIND
        {
            return None;
        }
        match r.operation {
            ChangeOperation::Insert | ChangeOperation::Update if r.entity_bytes.is_some() => (),
            ChangeOperation::Delete if r.entity_bytes.is_none() => (),
            _ => return None,
        }
    }
    Some(rows)
}

impl LiveClusterCoordinator {
    // When RF equals the admitted data member count, this former owner is the
    // only candidate to fill the open vacancy (in both managed and dynamic
    // clusters). Keep its rows fenced and outside placement until the owner
    // verifies and admits the copy, or until another newly joined member fills
    // the vacancy and triggers fence release + eviction.
    pub(super) fn retain_displaced_base(&self, wire: &WireRangeOwnership) -> bool {
        if wire.hot_mirror_replicas.len() + 2 != usize::from(wire.replication_factor)
            || self
                .runtime
                .get()
                .is_none_or(|r| r.db().options().data_path.is_none())
        {
            return false;
        }
        {
            // A configured but not yet admitted node could fill the vacancy
            // instead, leaving this non-holder fenced indefinitely.
            let admitted = self.peers.read();
            if admitted.values().filter(|p| !p.is_witness).count()
                != usize::from(wire.replication_factor)
                || self
                    .config
                    .peers
                    .iter()
                    .any(|p| !p.is_witness && !admitted.contains_key(&p.node_id))
            {
                return false;
            }
        }
        let Ok(collection) = CollectionId::new(&wire.collection) else {
            return false;
        };
        let catalog = self.catalog.read();
        let Some(range) = catalog.range(&collection, RangeId::new(wire.range_id)) else {
            return false;
        };
        if range.role_of(&self.local_identity) != RangeRole::NoCopy
            || !range.compressed_archive_replicas().is_empty()
            || WireRangeOwnership::from_range(range) != *wire
        {
            return false;
        }
        let retained = !self.range_install_incomplete(&wire.collection, wire.range_id);
        if retained {
            // A fresh state cannot acknowledge a live batch against the old
            // owner cursor. Do not arm an interrupted durable snapshot.
            let mut state = RangeMirrorState::new();
            state.resume_epoch = Some(wire.ownership_epoch);
            state.snapshot = SnapshotInstall::NeedsReset;
            self.snapshot_installs
                .begin(None, &wire.collection, wire.range_id, wire.slot_end)
                .expect("in-memory fence does not write a file");
            self.range_mirrors
                .lock()
                .entry((wire.collection.clone(), wire.range_id))
                .or_insert_with(|| {
                    Arc::new(RangeMirror {
                        state: Mutex::new(state),
                        applied_cv: Condvar::new(),
                        waiting_for_base: AtomicU64::new(0),
                    })
                });
        }
        true
    }

    pub(super) fn retain_applied_wal(&self, rows: &[ChangeRecord]) {
        if rows.len() as u64 > MAX_RECORDS
            || rows.iter().any(|r| {
                !matches!(
                    r.operation,
                    ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
                )
            })
            || rows
                .iter()
                .map(|r| r.entity_bytes.as_ref().map_or(0, Vec::len))
                .sum::<usize>()
                > MAX_SUFFIX
        {
            return;
        }
        let fragments = Arc::new(encode_change_record_fragments(rows));
        self.recovery_wal.lock().retain(rows, fragments, true);
    }

    pub(super) fn encode_for_mirrors(
        &self,
        records: &[ChangeRecord],
        new_records: usize,
    ) -> Arc<Vec<u8>> {
        let fragments = Arc::new(encode_change_record_fragments(records));
        // Promotion prepends already-applied history for live shippers.
        // Keep the first new batch independently replayable for the old owner.
        let fresh = &records[records.len() - new_records..];
        let retained = if new_records == records.len() {
            Arc::clone(&fragments)
        } else {
            Arc::new(encode_change_record_fragments(fresh))
        };
        self.recovery_wal.lock().retain(fresh, retained, false);
        fragments
    }

    pub(super) async fn try_range_wal(
        &self,
        wire: &WireRangeOwnership,
        addr: &str,
        term: u64,
        target_lsn: u64,
        snapshot: WalBase<'_>,
    ) -> Option<u64> {
        let mut req = ClusterRangeWalRequest {
            collection: wire.collection.clone(),
            range_id: wire.range_id,
            term,
            ownership_epoch: wire.ownership_epoch,
            owner_id: wire.owner_id.clone(),
            slot_start: wire.slot_start.into(),
            slot_end: wire.slot_end.into(),
            target_lsn,
            ..Default::default()
        };
        // The receiver may need a full cold scan. A short foreground
        // timeout would leave it running alongside a replacement snapshot.
        let timeout = if self.paged_proof(&wire.collection) {
            BACKFILL_TIMEOUT
        } else {
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS)
        };
        let probe = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req.clone(), timeout)
            .await
            .ok()?;
        if probe.digest.len() != 32 || probe.applied {
            return None;
        }
        let count = match &snapshot {
            WalBase::Rows(rows) => rows.len(),
            WalBase::Verified(_, hashes) => hashes.len(),
        } as u64;
        let missing = count.checked_sub(probe.rows)?;
        let suffix = self.recovery_wal.lock().suffix(&mut req, missing).or_else(|| {
            tracing::debug!(target: "reddb::cluster", range_id = req.range_id, missing, "mirror WAL suffix unavailable");
            None
        })?;
        let parts: Vec<_> = suffix
            .fragments
            .iter()
            .rev()
            .map(|b| b.as_slice())
            .collect();
        req.wal = frame_change_record_fragments(
            (target_lsn - req.base_lsn) as u32,
            &parts,
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        );
        let (ids, (base, expected)) = match snapshot {
            WalBase::Rows(rows) => {
                let runtime = self.runtime_ref().ok()?;
                let version = runtime.db().store().format_version();
                let ids = owner_suffix(&mut req, rows, suffix.predecessor_lsn, version)?;
                let hashes = digests(runtime, rows, &ids)?;
                (ids, hashes)
            }
            WalBase::Verified(range, hashes) => {
                let ids = self.prove_position_suffix(range, &mut req, suffix.predecessor_lsn)?;
                let digests = fold_hashes(hashes, &ids)?;
                (ids, digests)
            }
        };
        if ids.len() as u64 != missing || base != probe.digest {
            tracing::debug!(target: "reddb::cluster", range_id = req.range_id, missing, "mirror WAL base mismatch");
            return None;
        }
        req.base_digest = probe.digest;
        req.target_digest = expected.clone();
        let collection = CollectionId::new(&wire.collection).ok()?;
        if req.encoded_len() > crate::transport::grpc_max_message_bytes()
            || self
                .catalog
                .read()
                .range(&collection, RangeId::new(wire.range_id))
                .is_none_or(|range| {
                    range.owner() != &self.local_identity
                        || WireRangeOwnership::from_range(range) != *wire
                })
            || !self.supervisor.has_valid_cluster_lease()
            || self.supervisor.current_term() != term
        {
            return None;
        }
        let reply = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req, timeout)
            .await
            .ok()?;
        (reply.applied && reply.digest == expected && reply.rows == count).then_some(missing)
    }

    /// Resume a restarted mirror from the position it recorded with its last
    /// batch. A change of authority requires fresh point reads of the suffix.
    /// A missing proof falls back to comparing the complete range.
    pub(super) async fn try_range_position(
        &self,
        range: &RangeOwnership,
        addr: &str,
        term: u64,
    ) -> Option<(u64, u64)> {
        let wire = WireRangeOwnership::from_range(range);
        let mut req = ClusterRangeWalRequest {
            collection: wire.collection.clone(),
            range_id: wire.range_id,
            term,
            ownership_epoch: wire.ownership_epoch,
            owner_id: wire.owner_id.clone(),
            slot_start: wire.slot_start.into(),
            slot_end: wire.slot_end.into(),
            target_lsn: self.local_range_applied_lsn(&wire.collection, wire.range_id),
            by_position: true,
            ..Default::default()
        };
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let probe = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req.clone(), timeout)
            .await
            .ok()?;
        if probe.applied || probe.position_lsn == 0 || probe.position_hash.len() != 32 {
            return None;
        }
        let suffix = {
            // Fix the target under the range write lock, as a capture does.
            // Later writes reach the mirror through the live shippers.
            let lock = self.range_write_lock(&wire.collection, wire.range_id);
            let _guard = position_guard(&lock);
            if self
                .catalog
                .read()
                .range(range.collection(), range.range_id())
                != Some(range)
                || self.range_install_incomplete(&wire.collection, wire.range_id)
            {
                return None;
            }
            req.target_lsn = self.local_range_applied_lsn(&wire.collection, wire.range_id);
            self.recovery_wal
                .lock()
                .since(&req, probe.position_lsn, &probe.position_hash)?
        };
        req.base_lsn = probe.position_lsn;
        req.base_digest = probe.position_hash;
        let sent = req.target_lsn - req.base_lsn;
        if sent > 0 {
            let parts: Vec<_> = suffix
                .fragments
                .iter()
                .rev()
                .map(|b| b.as_slice())
                .collect();
            req.wal = frame_change_record_fragments(
                sent as u32,
                &parts,
                DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
            );
            if suffix.reissue {
                self.prove_position_suffix(range, &mut req, suffix.predecessor_lsn)?;
            }
        }
        if req.encoded_len() > crate::transport::grpc_max_message_bytes()
            || !self.supervisor.has_valid_cluster_lease()
            || self.supervisor.current_term() != term
        {
            return None;
        }
        let target = req.target_lsn;
        let apply_timeout = if sent > 0 {
            MIRROR_DELIVERY_TIMEOUT
        } else {
            timeout
        };
        let reply = self
            .supervisor
            .send_recover_range_wal_rpc(addr, req, apply_timeout)
            .await
            .ok()?;
        (reply.applied && reply.rows == sent).then_some((sent, target))
    }

    // The anchor identifies a common retained record, not the contents of
    // later writes. Before re-stamping an older term, prove every touched
    // row against the live owner at the same cut used to select the WAL.
    fn prove_position_suffix(
        &self,
        range: &RangeOwnership,
        req: &mut ClusterRangeWalRequest,
        predecessor_lsn: u64,
    ) -> Option<BTreeSet<u64>> {
        let (rows, ids) = checked_suffix(req, predecessor_lsn)?;
        let runtime = self.runtime_ref().ok()?;
        let manager = runtime.snapshot_manager();
        let store = runtime.db().store();
        let coll = store.get_collection(&req.collection)?;
        let lock = self.range_write_lock(&req.collection, req.range_id);
        let guard = position_guard(&lock);
        let catalog = self.catalog.read();
        if catalog.range(range.collection(), range.range_id()) != Some(range)
            || range.owner() != &self.local_identity
            || self.local_range_applied_lsn(&req.collection, req.range_id) != req.target_lsn
            || self.range_install_incomplete(&req.collection, req.range_id)
        {
            return None;
        }
        let mut images = Vec::with_capacity(ids.len());
        let mut series_tags: Option<HashMap<u64, HashMap<String, String>>> = None;
        for &id in &ids {
            let mut entity = coll.try_get(EntityId::new(id), usize::MAX).ok()??;
            if entity.id.raw() != id
                || !plain_entity(&entity, &req.collection)
                || manager.is_active(entity.xmin)
                || manager.is_aborted(entity.xmin)
            {
                return None;
            }
            if let crate::storage::EntityData::TimeSeries(point) = &mut entity.data {
                if let Some(series_id) = point.series_id.take() {
                    if point.tags.is_empty() {
                        let map = match &series_tags {
                            Some(map) => map,
                            None => {
                                let loaded = crate::runtime::load_timeseries_series_tags_map(
                                    &store,
                                    &req.collection,
                                )
                                .ok()?;
                                series_tags.insert(loaded)
                            }
                        };
                        point.tags = map.get(&series_id)?.clone();
                    }
                }
            }
            let (entity_kind, bytes) = snapshot_entity(&entity, store.format_version());
            images.push(ChangeRecord {
                term: req.term,
                ownership_epoch: Some(req.ownership_epoch),
                range_id: Some(req.range_id),
                collection: req.collection.clone(),
                entity_id: id,
                entity_kind,
                entity_bytes: Some(bytes),
                metadata: Self::snapshot_metadata(&coll, entity.id).ok()?,
                operation: ChangeOperation::Insert,
                lsn: 0,
                timestamp: 0,
                publication: None,
                old_key: None,
                refresh_records: None,
            });
        }
        let version = store.format_version();
        drop(catalog);
        drop(guard);
        finish_owner_suffix(req, &images, predecessor_lsn, version, (rows, ids))
    }

    // Validate every record of an exact-authority position-anchored WAL suffix
    // before mutating storage: all 6 `EntityKind` variants plus `Insert`,
    // `Update` (including MVCC table-row successors), and `Delete` are admitted
    // only when every touched entity belongs strictly to this range's slots.
    fn validate_position_rows(
        &self,
        store: &UnifiedStore,
        wire: &WireRangeOwnership,
        records: &[ChangeRecord],
    ) -> Option<()> {
        let shard = self.shard_column_for(&wire.collection);
        let bucket = self.time_bucket_ns_for(&wire.collection);
        let version = store.format_version();
        let bounds = wire.slot_start..wire.slot_end;
        let mut seen_in_suffix = std::collections::HashSet::new();
        for r in records {
            match r.operation {
                ChangeOperation::Insert => {
                    let entity = plain_row(r, version)?;
                    let key = extract_entity_shard_key_for_collection(&entity, &shard, bucket)?;
                    let slot = hash_shard_key_to_slot(&key).value();
                    if !bounds.contains(&slot)
                        || !seen_in_suffix.insert(r.entity_id)
                        || store
                            .try_get(&wire.collection, entity.id, usize::MAX)
                            .ok()?
                            .is_some()
                    {
                        return None;
                    }
                }
                ChangeOperation::Update => {
                    let entity =
                        UnifiedStore::deserialize_entity(r.entity_bytes.as_deref()?, version)
                            .ok()?;
                    if entity.id.raw() != r.entity_id
                        || entity.kind.collection() != wire.collection
                        || !entity_kind_matches_data(&entity)
                        || entity.xmax != 0
                        || entity.branch_version().is_some()
                    {
                        return None;
                    }
                    if let crate::storage::EntityData::TimeSeries(point) = &entity.data {
                        if point.series_id.is_some() || point.tags.contains_key("__reddb_kind") {
                            return None;
                        }
                    }
                    let key = extract_entity_shard_key_for_collection(&entity, &shard, bucket)?;
                    let slot = hash_shard_key_to_slot(&key).value();
                    if !bounds.contains(&slot) {
                        return None;
                    }
                    if entity.logical_id() != entity.id {
                        // MVCC TableRow successor: the new physical version ID
                        // must not collide with an existing entity, and any
                        // prior version sharing `logical_id` must belong to
                        // this same range so supersession cannot cross ranges.
                        if !matches!(&entity.kind, crate::storage::EntityKind::TableRow { .. })
                            || store
                                .try_get(&wire.collection, entity.id, usize::MAX)
                                .ok()?
                                .is_some()
                        {
                            return None;
                        }
                        let mut cross_range = false;
                        store
                            .try_for_each_table_row_version(
                                &wire.collection,
                                entity.logical_id(),
                                |prior| {
                                    let prior_ok = prior.branch_version().is_none()
                                        && extract_entity_shard_key_for_collection(
                                            prior, &shard, bucket,
                                        )
                                        .is_some_and(|k| {
                                            bounds.contains(&hash_shard_key_to_slot(&k).value())
                                        });
                                    if !prior_ok {
                                        cross_range = true;
                                        return false;
                                    }
                                    true
                                },
                            )
                            .ok()?;
                        if cross_range {
                            return None;
                        }
                    }
                    seen_in_suffix.insert(r.entity_id);
                }
                ChangeOperation::Delete => {
                    if !seen_in_suffix.contains(&r.entity_id) {
                        if let Some(existing) = store
                            .try_get(&wire.collection, EntityId::new(r.entity_id), usize::MAX)
                            .ok()?
                        {
                            if existing.branch_version().is_some() {
                                return None;
                            }
                            let key =
                                extract_entity_shard_key_for_collection(&existing, &shard, bucket)?;
                            let slot = hash_shard_key_to_slot(&key).value();
                            if !bounds.contains(&slot) {
                                return None;
                            }
                        }
                    }
                }
                _ => return None,
            }
        }
        Some(())
    }

    // Only fresh plain rows of this range may enter through a WAL suffix.
    fn fresh_range_rows(
        &self,
        store: &UnifiedStore,
        wire: &WireRangeOwnership,
        records: &[ChangeRecord],
    ) -> Option<()> {
        let shard = self.shard_column_for(&wire.collection);
        let bucket = self.time_bucket_ns_for(&wire.collection);
        let version = store.format_version();
        for r in records {
            let entity = plain_row(r, version)?;
            // An update can supersede an older physical version with the
            // same logical ID. Do not touch any pre-existing version here.
            if r.operation == ChangeOperation::Update {
                let mut exists = false;
                store
                    .try_for_each_table_row_version(&wire.collection, entity.id, |_| {
                        exists = true;
                        false
                    })
                    .ok()?;
                if exists {
                    return None;
                }
            }
            let key = extract_entity_shard_key_for_collection(&entity, &shard, bucket)?;
            let slot = hash_shard_key_to_slot(&key).value();
            if !(wire.slot_start..wire.slot_end).contains(&slot)
                || store
                    .try_get(&wire.collection, entity.id, usize::MAX)
                    .ok()?
                    .is_some()
            {
                return None;
            }
        }
        Some(())
    }

    // The mirror now holds the range through `req.target_lsn`. Lift its fence
    // and let waiting live batches continue from there.
    fn admit_resumed(
        &self,
        req: &ClusterRangeWalRequest,
        wire: &WireRangeOwnership,
        path: &Path,
        mirror: &RangeMirror,
        state: &mut RangeMirrorState,
        recheck: bool,
    ) -> Option<()> {
        if !recheck {
            self.snapshot_installs
                .finish(Some(path), &req.collection, req.range_id, wire.slot_end)
                .ok()?;
        }
        state
            .applier
            .set_snapshot_watermark(req.term, req.target_lsn);
        state.last_term = req.term;
        state.last_epoch = req.ownership_epoch;
        state.applied_tail.clear();
        state.snapshot = SnapshotInstall::Idle;
        self.record_local_range_watermark(
            &req.collection,
            req.range_id,
            req.term,
            req.target_lsn,
            req.ownership_epoch,
        );
        mirror.applied_cv.notify_all();
        Some(())
    }

    pub(crate) fn handle_recover_range_wal(
        &self,
        req: ClusterRangeWalRequest,
    ) -> ClusterRangeWalReply {
        self.recover_mirror(&req).unwrap_or_else(|| {
            tracing::debug!(target: "reddb::cluster", range_id=req.range_id, probe=req.base_digest.is_empty(), "mirror WAL recovery declined");
            ClusterRangeWalReply::default()
        })
    }

    fn recover_mirror(&self, req: &ClusterRangeWalRequest) -> Option<ClusterRangeWalReply> {
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let collection = CollectionId::new(&req.collection).ok()?;
        let range_id = RangeId::new(req.range_id);
        let current = |catalog: &ShardOwnershipCatalog, recheck: bool| {
            if req.term == 0
                || req.target_lsn == 0
                || self.supervisor.is_stopped()
                || req.term != self.supervisor.current_term()
            {
                return None;
            }
            let range = catalog.range(&collection, range_id)?;
            let wire = WireRangeOwnership::from_range(range);
            let eligible = match range.role_of(&self.local_identity) {
                RangeRole::Replica => !recheck,
                RangeRole::NoCopy if !req.by_position => {
                    let copies = range.hot_mirror_replicas().len() + 1;
                    let rf = range.placement().replication_factor();
                    (copies + 1 == rf || (recheck && copies < rf))
                        && range.compressed_archive_replicas().is_empty()
                }
                _ => false,
            };
            (eligible
                && wire.ownership_epoch == req.ownership_epoch
                && wire.owner_id == req.owner_id
                && u32::from(wire.slot_start) == req.slot_start
                && u32::from(wire.slot_end) == req.slot_end)
                .then_some(wire)
        };
        {
            // Reject unknown ranges before allocating a range lock.
            let catalog = self.catalog.read();
            current(&catalog, false).or_else(|| current(&catalog, true))?;
        }
        let start = Instant::now();
        let lock = self.range_write_lock(&req.collection, req.range_id);
        let _guard = lock.lock();
        // A probe cannot create a mirror before replay has armed its fence.
        let mirror = self
            .range_mirrors
            .lock()
            .get(&(req.collection.clone(), req.range_id))
            .cloned()?;
        let mut state = mirror.state.lock();
        // The owner may advance while a snapshot is in flight. A staged
        // copy can receive the missing suffix only in the same term and
        // epoch, outside the replica set. Across elections we still require
        // an exact image with no further writes.
        let applied_lsn = state.applier.last_applied_lsn();
        let staged = applied_lsn != 0;
        let wire = current(&self.catalog.read(), staged)?;
        let advance = staged
            && state.last_term == req.term
            && state.last_epoch == req.ownership_epoch
            && applied_lsn < req.target_lsn;
        let recheck = staged && !advance;
        let incomplete = self.range_install_incomplete(&req.collection, req.range_id);
        if !state.pending.is_empty() {
            return None;
        }
        if staged {
            if incomplete
                || state.resume_epoch.is_some()
                || !matches!(state.snapshot, SnapshotInstall::Idle)
                || (recheck
                    && (state.last_term >= req.term
                        || state.last_epoch > req.ownership_epoch
                        || applied_lsn != req.target_lsn))
            {
                return None;
            }
        } else if state.resume_epoch != Some(req.ownership_epoch)
            || !incomplete
            || !matches!(
                state.snapshot,
                SnapshotInstall::Idle | SnapshotInstall::NeedsReset
            )
        {
            return None;
        }
        let runtime = self.runtime_ref().ok()?;
        let db = runtime.db();
        let path = db.options().data_path.as_deref()?;
        let store = db.store();
        let _local = LocalExecGuard::enter();
        store.get_collection(&req.collection)?;
        if advance {
            let held = store.range_cursor(&req.collection, req.range_id).ok()??;
            if held.term != req.term
                || held.epoch != req.ownership_epoch
                || held.lsn != applied_lsn
                || held.tail.is_some()
                || (!req.base_digest.is_empty() && req.base_lsn != applied_lsn)
            {
                return None;
            }
        }
        if req.by_position {
            // An earlier epoch is admissible only when catalog replay kept
            // this fenced holder as a mirror of exactly the same slots.
            let held = store.range_cursor(&req.collection, req.range_id).ok()??;
            let tail = held.tail?;
            if recheck
                || held.term == 0
                || held.term > req.term
                || held.lsn == 0
                || held.lsn > req.target_lsn
                || (held.epoch != req.ownership_epoch
                    && (state.resume_predecessor != Some(held.epoch)
                        || held.epoch.checked_add(1) != Some(req.ownership_epoch)))
            {
                return None;
            }
            if req.base_digest.is_empty() {
                return Some(ClusterRangeWalReply {
                    position_lsn: held.lsn,
                    position_hash: tail.to_vec(),
                    ..Default::default()
                });
            }
            if req.base_digest != tail || req.base_lsn != held.lsn {
                return None;
            }
            let exact_same_authority = held.epoch == req.ownership_epoch && held.term == req.term;
            let records = if req.target_lsn == req.base_lsn && req.wal.is_empty() {
                Vec::new()
            } else if exact_same_authority {
                let records = decode_position_suffix(req)?;
                self.validate_position_rows(&store, &wire, &records)?;
                records
            } else {
                let records = decode_suffix(req)?.0;
                self.fresh_range_rows(&store, &wire, &records)?;
                records
            };
            let authority = RangeAuthority {
                range_id: req.range_id,
                min_term: req.term,
                min_ownership_epoch: req.ownership_epoch,
            };
            let still_assigned = |catalog: &ShardOwnershipCatalog| {
                current(catalog, false).as_ref() == Some(&wire)
                    && self
                        .range_mirrors
                        .lock()
                        .get(&(req.collection.clone(), req.range_id))
                        .is_some_and(|active| Arc::ptr_eq(active, &mirror))
            };
            if !still_assigned(&self.catalog.read()) {
                return None;
            }
            state.resume_epoch = None;
            if !records.is_empty() {
                // A failed apply or interrupted publication must keep the range
                // fenced. Never wait for storage under the catalog lock.
                state.snapshot = SnapshotInstall::NeedsReset;
                self.snapshot_installs
                    .begin(Some(path), &req.collection, req.range_id, wire.slot_end)
                    .ok()?;
                LogicalChangeApplier::new(req.base_lsn)
                    .apply_range_batch(&db, &records, &authority)
                    .ok()?;
                for rec in &records {
                    if needs_replicated_aux_sync(&rec.entity_kind) {
                        runtime.sync_replicated_aux_state(
                            &rec.collection,
                            rec.entity_id,
                            &rec.entity_kind,
                            rec.operation,
                        );
                    }
                }
            }
            let catalog = self.catalog.read();
            if !still_assigned(&catalog) {
                return None;
            }
            self.admit_resumed(req, &wire, path, &mirror, &mut state, false)?;
            return Some(ClusterRangeWalReply {
                rows: records.len() as u64,
                applied: true,
                ..Default::default()
            });
        }
        let scan = || self.mirror_digest(runtime, &store, &wire, req.term);
        let locked = Instant::now();
        let (rows, base) = scan()?;
        let scanned = Instant::now();
        let lock_ms = locked.duration_since(start).as_millis() as u64;
        let scan_ms = scanned.duration_since(locked).as_millis() as u64;
        if req.base_digest.is_empty() {
            tracing::info!(target: "reddb::cluster", range_id=req.range_id, lock_ms, scan_ms,
                "mirror WAL base probed");
            return Some(ClusterRangeWalReply {
                rows,
                digest: base,
                ..Default::default()
            });
        }
        if req.base_digest != base || req.target_digest.len() != 32 {
            return None;
        }
        let (records, inserted) = decode_suffix(req)?;
        if recheck && (!records.is_empty() || req.target_digest != base) {
            return None;
        }
        self.fresh_range_rows(&store, &wire, &records)?;
        let authority = RangeAuthority {
            range_id: req.range_id,
            min_term: req.term,
            min_ownership_epoch: req.ownership_epoch,
        };
        let catalog = self.catalog.read();
        current(&catalog, staged)?;
        // A proof of an identical, already durable image must not reopen
        // the snapshot fence or invalidate concurrent collection reads.
        if !recheck {
            state.resume_epoch = None;
            state.snapshot = SnapshotInstall::NeedsReset;
            self.snapshot_installs
                .begin(Some(path), &req.collection, req.range_id, wire.slot_end)
                .ok()?;
            if advance {
                self.range_watermarks
                    .write()
                    .remove(&(req.collection.clone(), req.range_id));
            }
        }
        drop(catalog);
        let applying = Instant::now();
        if !recheck {
            let applier = LogicalChangeApplier::new(req.base_lsn);
            applier
                .apply_fenced_batch(&db, &records, ApplyMode::Replica, Some(&authority))
                .ok()?;
            for rec in &records {
                if needs_replicated_aux_sync(&rec.entity_kind) {
                    runtime.sync_replicated_aux_state(
                        &rec.collection,
                        rec.entity_id,
                        &rec.entity_kind,
                        rec.operation,
                    );
                }
            }
        }
        let applied = Instant::now();
        let (final_rows, final_digest) = if records.is_empty() {
            (rows, base)
        } else {
            scan()?
        };
        if final_rows != rows + inserted.len() as u64 || final_digest != req.target_digest {
            tracing::warn!(target: "reddb::cluster", range_id = req.range_id, "mirror WAL verification failed, full snapshot required");
            return None;
        }
        let verified = Instant::now();
        // The owner vouches for this image. Record it before lifting the fence.
        let certified = RangeCursor {
            epoch: req.ownership_epoch,
            term: req.term,
            lsn: req.target_lsn,
            tail: None,
        };
        store
            .stage_range_cursor(&req.collection, req.range_id, Some(certified))
            .ok()?;
        store.sync_control_metadata().ok()?;
        let catalog = self.catalog.read();
        current(&catalog, staged)?;
        if recheck && self.range_install_incomplete(&req.collection, req.range_id) {
            return None;
        }
        self.admit_resumed(req, &wire, path, &mirror, &mut state, recheck)?;
        tracing::info!(target: "reddb::cluster", range_id=req.range_id, lock_ms, scan_ms,
            prepare_ms=applying.duration_since(scanned).as_millis() as u64,
            apply_ms=applied.duration_since(applying).as_millis() as u64,
            verify_ms=verified.duration_since(applied).as_millis() as u64,
            sync_ms=verified.elapsed().as_millis() as u64, "mirror WAL recovery completed");
        Some(ClusterRangeWalReply {
            rows: final_rows,
            digest: final_digest,
            applied: true,
            ..Default::default()
        })
    }

    /// Extract the framed, BLAKE3-verified pre-promotion sibling WAL delta for
    /// `plan` from this node's retained [`RecoveryWal`].
    pub(super) fn extract_sibling_tail_delta(
        &self,
        plan: &SiblingTailFetchPlan,
    ) -> Result<Option<SiblingTailDelta>, SiblingTailFetchError> {
        self.recovery_wal.lock().frame_sibling_tail_delta(plan)
    }

    /// Atomically verify and apply a pre-promotion sibling WAL tail delta onto
    /// this candidate replica BEFORE promotion activates, updating its local
    /// mirror applier, retained WAL, and range watermark.
    pub(super) fn apply_sibling_tail_before_promotion(
        &self,
        plan: &SiblingTailFetchPlan,
        delta: Option<&SiblingTailDelta>,
    ) -> Result<SiblingTailFetchOutcome, SiblingTailFetchError> {
        let (collection, range_id, ownership_epoch) = match plan {
            SiblingTailFetchPlan::UpToDate {
                collection,
                range_id,
                ownership_epoch,
                ..
            }
            | SiblingTailFetchPlan::FetchRequired {
                collection,
                range_id,
                ownership_epoch,
                ..
            } => (collection.as_str(), *range_id, *ownership_epoch),
        };
        let runtime = self
            .runtime_ref()
            .map_err(|err| SiblingTailFetchError::ApplyFailed {
                reason: err.to_string(),
            })?;
        let db = runtime.db();
        let lock = self.range_write_lock(collection, range_id);
        let _guard = position_guard(&lock);
        let mirror = self.range_mirror_state(collection, range_id);
        let mut state = mirror.state.lock();
        let _local = LocalExecGuard::enter();

        let (outcome, applied_records) =
            apply_sibling_tail_delta_with_records(plan, delta, &db, &state.applier)?;
        if !applied_records.is_empty() {
            for rec in &applied_records {
                if needs_replicated_aux_sync(&rec.entity_kind) {
                    runtime.sync_replicated_aux_state(
                        &rec.collection,
                        rec.entity_id,
                        &rec.entity_kind,
                        rec.operation,
                    );
                }
            }
            self.retain_applied_wal(&applied_records);
            state.last_term = outcome.converged_term;
            state.last_epoch = ownership_epoch;
            self.record_local_range_watermark(
                collection,
                range_id,
                outcome.converged_term,
                outcome.converged_lsn,
                ownership_epoch,
            );
            mirror.applied_cv.notify_all();
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{mirror_row, mirrored_ranges_with_inventory, two_mirrored_ranges};
    use super::*;

    thread_local! {
        pub(super) static SUFFIX_DECODES: Cell<usize> = const { Cell::new(0) };
    }

    fn probe() -> ClusterRangeWalRequest {
        ClusterRangeWalRequest {
            collection: "kv".into(),
            range_id: 0,
            owner_id: "node-2".into(),
            slot_end: 8192,
            term: 1,
            ownership_epoch: 1,
            target_lsn: 2,
            ..Default::default()
        }
    }

    #[test]
    fn unadmitted_snapshot_can_catch_up_only_from_its_exact_durable_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("follower.rdb"),
        ))
        .unwrap();
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        let (peer, lower, _) =
            mirrored_ranges_with_inventory(rt.clone(), Some("inventory".into()), None);
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let vacant = lower.update_replicas([node_identity_for_id("node-3")]);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&vacant),
        });
        peer.supervisor.persist_self_vote_and_term(1).unwrap();
        let rows: Vec<_> = (1..100u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(2)
            .enumerate()
            .map(|(i, id)| {
                let mut r = mirror_row(id, 1);
                r.lsn = i as u64 + 1;
                r
            })
            .collect();
        let base = ClusterRangeBatchRequest {
            collection: "kv".into(),
            range_id: 0,
            term: 1,
            ownership_epoch: 1,
            owner_id: "node-2".into(),
            change_records_binary: encode_change_batch_binary(&rows[..1]),
            is_range_snapshot: true,
            reset_range_before_apply: true,
            snapshot_final: true,
            snapshot_watermark_lsn: 1,
            ..Default::default()
        };
        assert!(peer.handle_replicate_range_batch(base).accepted);
        // The sender hashes the stored image, including materialized row
        // metadata, rather than the original insert envelopes.
        let owner = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("owner.rdb"),
        ))
        .unwrap();
        owner
            .execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        LogicalChangeApplier::new(0)
            .apply_fenced_batch(&owner.db(), &rows, ApplyMode::Replica, None)
            .unwrap();
        let wire = WireRangeOwnership::from_range(&vacant);
        let image = peer.snapshot_rows(&owner.db().store(), &wire, 1).unwrap();
        let hashes = digests(&owner, &image, &BTreeSet::from([rows[1].entity_id])).unwrap();
        let proof = peer.handle_recover_range_wal(probe());
        assert_eq!(proof.digest, hashes.0);
        let mut req = ClusterRangeWalRequest {
            base_lsn: 0,
            base_digest: proof.digest,
            target_digest: hashes.1,
            wal: encode_change_batch_binary(&rows[1..]),
            ..probe()
        };
        assert!(!peer.handle_recover_range_wal(req.clone()).applied);
        req.base_lsn = 1;
        req.base_digest[0] ^= 1;
        assert!(!peer.handle_recover_range_wal(req.clone()).applied);
        req.base_digest[0] ^= 1;
        assert!(peer.handle_recover_range_wal(req.clone()).applied);
        assert!(!peer.handle_recover_range_wal(req).applied);
        assert_eq!(rt.db().store().get_collection("kv").unwrap().count(), 2);
        assert_eq!(
            rt.db().store().range_cursor("kv", 0).unwrap().unwrap().lsn,
            2
        );
        assert!(peer.promotion_watermark(&vacant, "node-1").is_none());
    }

    #[test]
    fn early_probe_and_unadmitted_replacement_leave_no_orphan_fence() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("standby.rdb"),
        ))
        .unwrap();
        let inventory = Some("inventory".to_owned());
        let extra = ClusterPeerInfo::data("node-4", "127.0.0.1:5004", "127.0.0.1:8004", "");
        let other = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("standby-extra.rdb"),
        ))
        .unwrap();
        let (standby, _, _) =
            mirrored_ranges_with_inventory(other.clone(), inventory.clone(), Some(extra));
        let (peer, lower, _) = mirrored_ranges_with_inventory(rt.clone(), inventory, None);
        let vacancy = lower.update_replicas(vec![node_identity_for_id("node-3")]);
        let wire = WireRangeOwnership::from_range(&vacancy);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: wire.clone(),
        });
        assert!(peer.runtime.set(rt).is_ok());
        peer.supervisor.persist_self_vote_and_term(1).unwrap();
        let req = ClusterRangeWalRequest {
            ownership_epoch: wire.ownership_epoch,
            ..probe()
        };
        assert!(peer.handle_recover_range_wal(req).digest.is_empty());
        assert!(!peer.range_mirrors.lock().contains_key(&("kv".into(), 0)));

        standby.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: wire.clone(),
        });
        assert!(standby.runtime.set(other).is_ok());
        assert_eq!(standby.peers.read().len(), 3);
        assert!(!standby.retain_displaced_base(&wire));
        assert!(!standby.range_install_incomplete("kv", 0));
        assert!(peer.retain_displaced_base(&wire));
        assert!(peer.range_install_incomplete("kv", 0));
        assert_eq!(
            peer.range_mirror_state("kv", 0).state.lock().resume_epoch,
            Some(wire.ownership_epoch)
        );
    }

    #[test]
    fn promoted_owner_retains_new_writes_apart_from_the_predecessor_tail() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let records = [mirror_row(1, 1), mirror_row(2, 1)];
        let live = peer.encode_for_mirrors(&records, 1);
        assert_eq!(*live, encode_change_record_fragments(&records));
        let mut request = probe();
        let parts = peer.recovery_wal.lock().suffix(&mut request, 1).unwrap();
        assert_eq!(request.base_lsn, 1);
        assert_eq!(
            *parts.fragments[0],
            encode_change_record_fragments(&records[1..])
        );
    }

    #[test]
    fn delta_after_extracts_exact_contiguous_local_owner_batches_and_rejects_gaps() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let r1 = mirror_row(1, 1);
        let r2 = mirror_row(2, 1);
        let r3 = mirror_row(3, 1);
        peer.encode_for_mirrors(std::slice::from_ref(&r1), 1);
        peer.encode_for_mirrors(&[r2.clone(), r3.clone()], 2);

        let wal = peer.recovery_wal.lock();
        // Empty delta when already caught up.
        assert!(wal.delta_after("kv", 0, 1, 1, 3, 3).unwrap().is_empty());
        // Exact contiguous delta (1..=3] returns the single 2-record batch.
        let delta = wal.delta_after("kv", 0, 1, 1, 1, 3).unwrap();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].0, 2);
        // Full contiguous delta (0..=3] returns both batches in ascending LSN order.
        let full = wal.delta_after("kv", 0, 1, 1, 0, 3).unwrap();
        assert_eq!(full.len(), 2);
        assert_eq!(full[0].0, 1);
        assert_eq!(full[1].0, 2);
        // Mismatched epoch, mismatched term, mid-batch cut, or missing target rejected.
        assert!(wal.delta_after("kv", 0, 2, 1, 1, 3).is_none());
        assert!(wal.delta_after("kv", 0, 1, 2, 1, 3).is_none());
        assert!(wal.delta_after("kv", 0, 1, 1, 2, 3).is_none());
        assert!(wal.delta_after("kv", 0, 1, 1, 1, 4).is_none());
    }

    #[test]
    fn promotion_reissues_only_proven_applied_prefix_from_the_previous_epoch() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let old = mirror_row(1, 1);
        let fresh = mirror_row(2, 2);
        peer.retain_applied_wal(std::slice::from_ref(&old));
        peer.encode_for_mirrors(std::slice::from_ref(&fresh), 1);
        let mut req = ClusterRangeWalRequest {
            term: 2,
            ownership_epoch: 2,
            ..probe()
        };
        let suffix = peer.recovery_wal.lock().suffix(&mut req, 2).unwrap();
        assert_eq!(suffix.predecessor_lsn, 1);
        let parts: Vec<_> = suffix
            .fragments
            .iter()
            .rev()
            .map(|b| b.as_slice())
            .collect();
        req.wal = frame_change_record_fragments(2, &parts, 0);
        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut image = plain_row(&old, version).unwrap();
        image.set_xmin(82);
        image.sequence_id = 123;
        let mut images = [old.with_term(2).with_range_authority(0, 2), fresh];
        images[0].entity_bytes = Some(UnifiedStore::serialize_entity(&image, version));
        assert!(decode_suffix(&req).is_none());
        assert!(owner_suffix(&mut req, &images, 0, version).is_none());
        assert!(owner_suffix(&mut req, &images, 2, version).is_none());
        let mut skipped = req.clone();
        skipped.ownership_epoch = 3;
        assert!(owner_suffix(&mut skipped, &images, 1, version).is_none());
        let mut changed = images.clone();
        image.updated_at += 1;
        changed[0].entity_bytes = Some(UnifiedStore::serialize_entity(&image, version));
        assert!(owner_suffix(&mut req, &changed, 1, version).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 1, version).unwrap(),
            BTreeSet::from([1, 2])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert_eq!(rows[0].entity_bytes, images[0].entity_bytes);
        assert_eq!(rows[0].ownership_epoch, Some(2));
        assert_eq!(rows[0].term, 2);
    }

    #[test]
    fn only_whole_contiguous_retained_batches_can_resume() {
        let mut wal = RecoveryWal::default();
        let mut req = probe();
        let mut retain = |rows: &[ChangeRecord]| {
            wal.retain(rows, Arc::new(encode_change_record_fragments(rows)), false);
        };
        retain(&[mirror_row(1, 1), mirror_row(2, 1)]);
        retain(&[mirror_row(4, 1)]);
        assert!(wal.suffix(&mut req, 1).is_none());
        let parts = wal.suffix(&mut req, 2).unwrap();
        assert_eq!(req.base_lsn, 0);
        req.wal = frame_change_record_fragments(2, &[parts.fragments[0].as_slice()], 0);
        assert_eq!(decode_suffix(&req).unwrap().1, BTreeSet::from([1, 2]));
        req.target_lsn = 4;
        assert!(wal.suffix(&mut req, 2).is_none());
        assert!(wal.suffix(&mut req, 1).is_some());
        for lsn in 5..=CACHE_BATCHES as u64 + 5 {
            let rows = [mirror_row(lsn, 1)];
            wal.retain(
                &rows,
                Arc::new(encode_change_record_fragments(&rows)),
                false,
            );
        }
        assert_eq!(wal.total_batches, CACHE_BATCHES);
        assert!(wal.suffix(&mut req, 1).is_none());
    }

    #[test]
    fn only_the_owner_can_reissue_exact_inserts_across_a_control_election() {
        let old = mirror_row(1, 1);
        let current = |id| ChangeRecord {
            term: 2,
            ..mirror_row(id, 1)
        };
        let images = [current(2), current(1)];
        let request = |row| ClusterRangeWalRequest {
            term: 2,
            wal: encode_change_batch_binary(&[row, current(2)]),
            ..probe()
        };
        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut req = request(old.clone());
        assert!(decode_suffix(&req).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 0, version).unwrap(),
            BTreeSet::from([1, 2])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert!(rows.iter().all(|row| row.term == 2));
        assert_eq!(rows[0].entity_bytes, old.entity_bytes);
        for invalid in [
            ChangeRecord {
                term: 0,
                ..old.clone()
            },
            ChangeRecord {
                term: 3,
                ..old.clone()
            },
            ChangeRecord {
                ownership_epoch: Some(2),
                ..old.clone()
            },
            ChangeRecord {
                lsn: 3,
                ..old.clone()
            },
            ChangeRecord {
                entity_bytes: current(2).entity_bytes,
                ..old.clone()
            },
        ] {
            assert!(owner_suffix(&mut request(invalid), &images, 0, version).is_none());
        }
        assert!(owner_suffix(&mut request(old), &images[..1], 0, version).is_none());
    }

    #[test]
    fn owner_reissues_only_identical_insert_replays_across_a_control_election() {
        let insert = mirror_row(1, 1);
        let mut replay = ChangeRecord {
            lsn: 2,
            operation: ChangeOperation::Update,
            ..insert.clone()
        };
        let request = |update| ClusterRangeWalRequest {
            term: 2,
            wal: encode_change_batch_binary(&[insert.clone(), update]),
            ..probe()
        };
        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut images = [insert.clone().with_term(2)];
        let mut req = request(replay.clone());
        assert!(decode_suffix(&req).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 0, version).unwrap(),
            BTreeSet::from([1])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert_eq!(rows[1].operation, ChangeOperation::Update);
        assert_eq!(rows[1].entity_bytes, insert.entity_bytes);

        let mut changed = plain_row(&replay, version).unwrap();
        changed.updated_at += 1;
        replay.entity_bytes = Some(UnifiedStore::serialize_entity(&changed, version));
        let mut req = request(replay.clone());
        assert!(owner_suffix(&mut req, &images, 0, version).is_none());
        images[0].entity_bytes = replay.entity_bytes;
        assert!(owner_suffix(&mut req, &images, 0, version).is_none());
        assert!(decode_suffix(&req).is_none());
    }

    #[test]
    fn position_suffix_needs_the_retained_record_and_every_batch_after_it() {
        use crate::replication::logical::range_position_hash;
        let source: Vec<_> = (0..=5).map(|id| mirror_row(id, 1)).collect();
        let retained = |batches: &[&[u64]]| {
            let mut wal = RecoveryWal::default();
            for lsns in batches {
                let rows: Vec<_> = lsns
                    .iter()
                    .map(|lsn| source[*lsn as usize].clone())
                    .collect();
                wal.retain(
                    &rows,
                    Arc::new(encode_change_record_fragments(&rows)),
                    false,
                );
            }
            wal
        };
        let hash = |lsn: usize| range_position_hash(&source[lsn]);
        let to = |target_lsn| ClusterRangeWalRequest {
            target_lsn,
            ..probe()
        };
        let wal = retained(&[&[1, 2], &[3], &[4, 5]]);
        // A mirror already at the target needs no record.
        assert!(wal.since(&to(5), 5, &hash(5)).unwrap().fragments.is_empty());
        assert_eq!(wal.since(&to(5), 2, &hash(2)).unwrap().fragments.len(), 2);
        let mut elected = to(5);
        elected.term = 2;
        assert!(wal.since(&elected, 2, &hash(2)).unwrap().reissue);
        let mut promoted = retained(&[&[1, 2], &[3], &[4, 5]]);
        for batch in promoted.ranges.values_mut().flat_map(|q| q.iter_mut()) {
            batch.from_replica = true;
        }
        assert!(promoted.since(&elected, 2, &hash(2)).is_none());
        elected.ownership_epoch = 2;
        let prefix = promoted.since(&elected, 2, &hash(2)).unwrap();
        assert_eq!(prefix.predecessor_lsn, 5);
        assert!(prefix.reissue);
        elected.ownership_epoch = 3;
        assert!(promoted.since(&elected, 2, &hash(2)).is_none());
        let mut different = source[2].clone();
        different.metadata = Some(ChangeRecordJsonValue::String("other".into()));
        assert!(wal
            .since(&to(5), 2, &range_position_hash(&different))
            .is_none());
        // Inside a batch, another record at that LSN, a record this owner
        // no longer retains, and a mirror ahead of the owner.
        assert!(wal.since(&to(5), 4, &hash(4)).is_none());
        assert!(wal.since(&to(5), 3, &hash(2)).is_none());
        assert!(wal.since(&to(5), 0, &[0; 32]).is_none());
        assert!(wal.since(&to(3), 5, &hash(5)).is_none());
        // A batch written while no mirror was attached is never retained.
        let gapped = retained(&[&[1], &[3]]);
        assert!(gapped.since(&to(3), 1, &hash(1)).is_none());
        assert!(gapped
            .since(&to(3), 3, &hash(3))
            .unwrap()
            .fragments
            .is_empty());
        let mut predecessor = retained(&[&[1], &[2]]);
        predecessor
            .ranges
            .get_mut(&("kv".to_owned(), 0))
            .unwrap()
            .front_mut()
            .unwrap()
            .from_replica = true;
        assert!(predecessor.since(&to(2), 1, &hash(1)).is_none());
        let overlap = retained(&[&[1], &[2, 3], &[3, 4]]);
        assert!(overlap.since(&to(4), 1, &hash(1)).is_none());
        let mut reset = wal;
        reset.forget_range("other", 0);
        assert!(reset.since(&to(5), 2, &hash(2)).is_some());
        reset.forget_range("kv", 0);
        assert!(reset.since(&to(5), 2, &hash(2)).is_none());
        assert_eq!(reset.bytes, 0);
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_from_its_recorded_position() {
        use crate::replication::logical::range_position_hash;
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<_> = (1..100u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(3)
            .zip(1..)
            .map(|(id, lsn)| {
                let mut row = mirror_row(id, 1);
                row.lsn = lsn;
                row
            })
            .collect();
        let authority = RangeAuthority {
            range_id: 0,
            min_term: 1,
            min_ownership_epoch: 1,
        };
        let held = range_position_hash(&rows[0]);
        // The last case carries a fenced mirror through an adjacent failover.
        for (target, term, epoch) in [(3, 1, 1), (1, 1, 1), (3, 2, 1), (3, 2, 2)] {
            let path = dir
                .path()
                .join(format!("position-{target}-{term}-{epoch}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            {
                let rt = open();
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_range_batch(&rt.db(), &rows[..1], &authority)
                    .unwrap();
                rt.checkpoint().unwrap();
            }
            let rt = open();
            let (peer, lower, _) = two_mirrored_ranges(rt.clone());
            assert_eq!(lower.epoch().value(), 1);
            peer.applied_cp_index.store(1, Ordering::Release);
            peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .unwrap();
            peer.supervisor.persist_self_vote_and_term(term).unwrap();
            let mut position = ClusterRangeWalRequest {
                by_position: true,
                target_lsn: target,
                term,
                ownership_epoch: epoch,
                ..probe()
            };
            if epoch == 2 {
                position.owner_id = "node-3".into();
                assert_eq!(
                    peer.handle_recover_range_wal(position.clone()).position_lsn,
                    0
                );
                let promoted = lower.transfer_to(
                    node_identity_for_id("node-3"),
                    [peer.local_identity.clone()],
                );
                peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                    ranges: vec![WireRangeOwnership::from_range(&promoted)],
                });
            }
            let probed = peer.handle_recover_range_wal(position.clone());
            assert_eq!(probed.position_lsn, 1);
            assert_eq!(probed.position_hash, held);
            assert!(!probed.applied && probed.digest.is_empty());

            let suffix: Vec<_> = rows[1..target as usize]
                .iter()
                .cloned()
                .map(|r| r.with_term(term).with_range_authority(0, epoch))
                .collect();
            let resume = ClusterRangeWalRequest {
                base_lsn: 1,
                base_digest: held.to_vec(),
                wal: if suffix.is_empty() {
                    Vec::new()
                } else {
                    encode_change_batch_binary(&suffix)
                },
                ..position.clone()
            };
            // Another record at that LSN is not this mirror's history, and
            // neither is a base beyond the position it recorded.
            let foreign = ClusterRangeWalRequest {
                base_digest: vec![7; 32],
                ..resume.clone()
            };
            let ahead = ClusterRangeWalRequest {
                base_lsn: 2,
                ..resume.clone()
            };
            for rejected in [foreign, ahead] {
                assert!(!peer.handle_recover_range_wal(rejected).applied);
            }
            assert!(peer.range_install_incomplete("kv", 0));
            assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);

            let reply = peer.handle_recover_range_wal(resume);
            assert!(reply.applied);
            assert_eq!(reply.rows, suffix.len() as u64);
            assert!(!peer.range_install_incomplete("kv", 0));
            assert_eq!(peer.local_range_applied_lsn("kv", 0), target);
            let store = rt.db().store();
            for row in &rows[..target as usize] {
                assert!(store.get("kv", EntityId::new(row.entity_id)).is_some());
            }
            let reached = store.range_cursor("kv", 0).unwrap().unwrap();
            let tail = range_position_hash(suffix.last().unwrap_or(&rows[0]));
            assert_eq!(
                (reached.epoch, reached.term, reached.lsn, reached.tail),
                (epoch, term, target, Some(tail))
            );
            // A mirror that is live again answers no further position probe.
            let again = peer.handle_recover_range_wal(position);
            assert!(again.position_hash.is_empty());
        }
    }

    #[test]
    fn elected_owner_rechecks_the_actual_suffix_before_reissuing_it() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        runtime
            .execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .unwrap();
        runtime
            .execute_query(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#)
            .unwrap();
        let (peer, lower, _) = two_mirrored_ranges(runtime.clone());
        assert!(peer.runtime.set(runtime.clone()).is_ok());
        let promoted = lower.transfer_to(
            peer.local_identity.clone(),
            [node_identity_for_id("node-3")],
        );
        let wire = WireRangeOwnership::from_range(&promoted);
        peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![wire.clone()],
        });
        // Catalog replay canonicalizes slot zero to RangeBound::Min. Use
        // the installed placement, just as a repair scheduled after replay does.
        let promoted = wire.to_range_ownership().unwrap();
        assert_eq!(
            peer.catalog
                .read()
                .range(promoted.collection(), promoted.range_id()),
            Some(&promoted)
        );
        let store = runtime.db().store();
        let records = peer.snapshot_rows(&store, &wire, 1).unwrap();
        assert_eq!(records.len(), 2);
        let mut retained = records[1].clone();
        retained.ownership_epoch = Some(1);
        let mut req = ClusterRangeWalRequest {
            base_lsn: 1,
            term: 2,
            ownership_epoch: 2,
            owner_id: "node-1".into(),
            wal: encode_change_batch_binary(&[retained]),
            ..probe()
        };
        // No proof at a different cut, and no proof for a changed payload.
        assert!(peer.prove_position_suffix(&promoted, &mut req, 2).is_none());
        peer.record_local_range_watermark("kv", 0, 2, 2, 2);
        let mut valid = req.clone();
        let lock = peer.range_write_lock("kv", 0);
        std::thread::scope(|scope| {
            let writer = lock.lock();
            let attempt = scope.spawn(|| {
                let ids = peer
                    .prove_position_suffix(&promoted, &mut valid, 2)
                    .unwrap();
                assert_eq!(ids, BTreeSet::from([records[1].entity_id]));
                // Decode the retained WAL once and independently verify the reissued WAL.
                assert_eq!(SUFFIX_DECODES.get(), 2);
            });
            std::thread::sleep(Duration::from_millis(20));
            drop(writer);
            attempt.join().unwrap();
        });
        let (issued, _) = decode_suffix(&valid).unwrap();
        assert_eq!(issued[0].entity_bytes, records[1].entity_bytes);
        let mut metadata = crate::storage::Metadata::new();
        metadata.set("rank", crate::storage::MetadataValue::Int(4));
        store
            .set_metadata("kv", EntityId::new(records[1].entity_id), metadata)
            .unwrap();
        assert!(peer.prove_position_suffix(&promoted, &mut req, 2).is_none());
    }

    #[test]
    fn reject_wrong_authority_lsn_conflicts_and_updates_to_the_base() {
        let mut req = probe();
        let a = mirror_row(1, 1);
        let b = mirror_row(2, 1);
        let replay = ChangeRecord {
            lsn: 2,
            operation: ChangeOperation::Update,
            ..a.clone()
        };
        req.wal = encode_change_batch_binary(&[a.clone(), replay]);
        assert_eq!(decode_suffix(&req).unwrap().1, BTreeSet::from([1]));
        for bad in [
            a.clone(),
            ChangeRecord {
                term: 2,
                ..b.clone()
            },
            ChangeRecord {
                ownership_epoch: Some(2),
                ..b.clone()
            },
            ChangeRecord {
                collection: "other".into(),
                ..b.clone()
            },
            ChangeRecord {
                range_id: Some(1),
                ..b.clone()
            },
            ChangeRecord {
                entity_id: 1,
                ..b.clone()
            },
            ChangeRecord {
                operation: ChangeOperation::Delete,
                ..b.clone()
            },
            ChangeRecord {
                operation: ChangeOperation::Update,
                ..b.clone()
            },
        ] {
            req.wal = encode_change_batch_binary(&[a.clone(), bad]);
            assert!(decode_suffix(&req).is_none());
        }
        req.wal.truncate(8);
        assert!(decode_suffix(&req).is_none());
        let rt = RedDBRuntime::in_memory().unwrap();
        let image = |rows: &[ChangeRecord]| digests(&rt, rows, &BTreeSet::new()).unwrap().0;
        assert_eq!(
            image(&[a.clone(), b.clone()]),
            image(&[b.clone(), a.clone()])
        );
        let mut row = a.clone();
        row.metadata = Some(serde_json::json!({}));
        assert_eq!(image(&[a.clone()]), image(&[row.clone()]));
        row.metadata = Some(serde_json::json!({"origin": "source"}));
        assert_ne!(image(&[a.clone()]), image(&[row.clone()]));
        row.metadata = None;
        let version = reddb_file::STORE_VERSION_CURRENT;
        let mut entity = plain_row(&a, version).unwrap();
        entity.set_xmin(99);
        entity.sequence_id = 123;
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, version));
        assert_eq!(
            image(std::slice::from_ref(&a)),
            image(std::slice::from_ref(&row))
        );
        entity.updated_at += 1;
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, version));
        assert_ne!(
            image(std::slice::from_ref(&a)),
            image(std::slice::from_ref(&row))
        );
        entity.set_xmax(100);
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, version));
        assert!(digests(&rt, &[row], &BTreeSet::new()).is_none());
        assert_ne!(image(&[a]), image(&[b]));
    }

    #[test]
    fn wal_digest_matches_omitted_and_empty_metadata_but_preserves_fields() {
        let rt = RedDBRuntime::in_memory().unwrap();
        let digest = |metadata| {
            let mut row = mirror_row(1, 1);
            row.metadata = metadata;
            digests(&rt, &[row], &BTreeSet::new()).unwrap().0
        };
        let empty = ChangeRecordJsonValue::Object(Default::default());
        assert_eq!(digest(None), digest(Some(empty)));
        let mut fields = ChangeRecordJsonValue::Object(Default::default());
        fields["rank"] = ChangeRecordJsonValue::from(0);
        assert_ne!(digest(None), digest(Some(fields.clone())));
        let before = digest(Some(fields.clone()));
        fields["rank"] = ChangeRecordJsonValue::from(1);
        assert_ne!(before, digest(Some(fields)));
    }

    #[tokio::test]
    async fn restarted_mirror_checks_base_before_wal_and_persists_failed_install() {
        let dir = tempfile::tempdir().unwrap();
        let mut records: Vec<_> = (1..100u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(2)
            .map(|id| mirror_row(id, 1))
            .collect();
        records[0].lsn = 1;
        records[1].lsn = 2;
        for (corrupt, displaced) in [(false, false), (true, false), (false, true), (true, true)] {
            let path = dir.path().join(format!("wal-{corrupt}-{displaced}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            let apply = |rt: &RedDBRuntime, rows: &[ChangeRecord]| {
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_fenced_batch(&rt.db(), rows, ApplyMode::Replica, None)
                    .unwrap();
            };
            {
                let rt = open();
                apply(&rt, &records[..1]);
                rt.checkpoint().unwrap();
            }
            let rt = open();
            let (peer, mut lower, _) = mirrored_ranges_with_inventory(
                rt.clone(),
                displaced.then(|| "inventory".into()),
                None,
            );
            if displaced {
                assert!(peer.runtime.set(rt.clone()).is_ok());
                let third = node_identity_for_id("node-3");
                let prior = lower.transfer_to(
                    peer.local_identity.clone(),
                    [lower.owner().clone(), third.clone()],
                );
                peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                    range: WireRangeOwnership::from_range(&prior),
                });
                lower = prior.transfer_to(lower.owner().clone(), [third]);
                peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                    ranges: vec![WireRangeOwnership::from_range(&lower)],
                });
                assert_eq!(peer.evicted_range_rows_total(), 0);
                assert_eq!(lower.role_of(&peer.local_identity), RangeRole::NoCopy);
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            } else {
                peer.applied_cp_index.store(1, Ordering::Release);
                peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                    .unwrap();
            }
            let epoch = lower.epoch().value();
            peer.supervisor.persist_self_vote_and_term(epoch).unwrap();
            let probe = || ClusterRangeWalRequest {
                ownership_epoch: epoch,
                term: epoch,
                ..probe()
            };
            let mut req = probe();
            let wrong_owner = ClusterRangeWalRequest {
                owner_id: "node-3".into(),
                ..req.clone()
            };
            assert!(peer.handle_recover_range_wal(wrong_owner).digest.is_empty());
            let base = peer.handle_recover_range_wal(req.clone());
            assert_eq!(base.rows, 1);
            assert!(!base.applied);
            let full = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
                dir.path().join(format!("owner-{corrupt}-{displaced}.rdb")),
            ))
            .unwrap();
            apply(&full, &records);
            let wire = WireRangeOwnership::from_range(&lower);
            let scan = |db: &RedDBRuntime| peer.snapshot_rows(&db.db().store(), &wire, 1).unwrap();
            let expected = scan(&full);
            let expected_images =
                digests(&full, &expected, &BTreeSet::from([records[1].entity_id])).unwrap();
            assert_eq!(base.digest, expected_images.0);
            req.target_digest = expected_images.1;
            req.base_lsn = 1;
            let new_row = records[1]
                .clone()
                .with_term(epoch)
                .with_range_authority(0, epoch);
            req.wal = encode_change_batch_binary(&[new_row]);
            req.base_digest = vec![0; 32];
            assert!(!peer.handle_recover_range_wal(req.clone()).applied);
            assert_eq!(peer.handle_recover_range_wal(probe()).rows, 1);
            assert!(peer.range_install_incomplete("kv", 0));
            req.base_digest = base.digest;
            if corrupt {
                req.target_digest[0] ^= 1;
            }
            let result = peer.handle_recover_range_wal(req.clone());
            assert_eq!(result.applied, !corrupt);
            if displaced {
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            }
            assert_eq!(peer.range_install_incomplete("kv", 0), corrupt);
            assert_eq!(
                peer.local_range_applied_lsn("kv", 0),
                if corrupt { 0 } else { 2 }
            );
            assert!(!peer.handle_recover_range_wal(req.clone()).applied);
            // A different leader wins the next term. A second immediate
            // self-vote would (correctly) violate the managed ballot guard.
            let heartbeat = reddb_grpc_proto::supervisor::SupervisorHeartbeatRequest {
                leader_id: "node-2".into(),
                term: epoch + 1,
                ..Default::default()
            };
            assert!(peer.supervisor.handle_heartbeat(heartbeat).accepted);
            let check = ClusterRangeWalRequest {
                term: epoch + 1,
                ..probe()
            };
            let generation = peer.collection_read_generation("kv");
            let proof = peer.handle_recover_range_wal(check.clone());
            if displaced && !corrupt {
                assert_eq!(proof.digest, req.target_digest);
                let mut retry = ClusterRangeWalRequest {
                    base_lsn: check.target_lsn,
                    base_digest: proof.digest.clone(),
                    target_digest: vec![0; 32],
                    wal: encode_change_batch_binary(&[]),
                    ..check
                };
                assert!(!peer.handle_recover_range_wal(retry.clone()).applied);
                retry.target_digest = proof.digest;
                assert!(peer.handle_recover_range_wal(retry.clone()).applied);
                assert!(!peer.handle_recover_range_wal(retry).applied);
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            } else {
                assert!(proof.digest.is_empty());
            }
            assert!(generation == peer.collection_read_generation("kv"));
            let pending = reddb_file::control_store::load_range_installs(&path).unwrap();
            assert_eq!(
                pending.get("kv").is_some_and(|m| m.contains_key(&0)),
                corrupt
            );
        }
    }

    #[test]
    fn dynamic_cluster_retains_displaced_owner_base_until_resume_or_vacancy_fill() {
        let dir = tempfile::tempdir().unwrap();
        let lower_id = (1u64..1024)
            .find(|&id| {
                let key = value_to_shard_key_bytes(&Value::Integer(id as i64));
                hash_shard_key_to_slot(&key).value() < 8192
            })
            .expect("key in lower range");
        let mut row = mirror_row(lower_id, 1);
        row.lsn = 1;

        for filled_by_fourth_node in [false, true] {
            let path = dir
                .path()
                .join(format!("dynamic-displaced-{filled_by_fourth_node}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            {
                let rt = open();
                rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                    .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_fenced_batch(
                        &rt.db(),
                        std::slice::from_ref(&row),
                        ApplyMode::Replica,
                        None,
                    )
                    .unwrap();
                rt.checkpoint().unwrap();
            }
            let rt = open();
            // Dynamic cluster: inventory_id is None, 3 admitted data nodes, RF=3.
            let (peer, mut lower, _) = mirrored_ranges_with_inventory(rt.clone(), None, None);
            assert!(peer.supervisor.inventory_id().is_none());
            assert!(peer.runtime.set(rt.clone()).is_ok());

            let third = node_identity_for_id("node-3");
            let prior = lower.transfer_to(
                peer.local_identity.clone(),
                [lower.owner().clone(), third.clone()],
            );
            peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&prior),
            });
            lower = prior.transfer_to(lower.owner().clone(), [third.clone()]);
            peer.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
                ranges: vec![WireRangeOwnership::from_range(&lower)],
            });

            // Former owner must retain its local rows fenced while the RF=3 vacancy is open.
            assert_eq!(peer.evicted_range_rows_total(), 0);
            assert!(peer.range_install_incomplete("kv", 0));
            assert_eq!(
                peer.range_mirror_state("kv", 0).state.lock().resume_epoch,
                Some(lower.epoch().value())
            );
            let wire = WireRangeOwnership::from_range(&lower);
            assert_eq!(
                peer.snapshot_rows(&rt.db().store(), &wire, 1)
                    .unwrap()
                    .len(),
                1
            );

            if filled_by_fourth_node {
                // A 4th node joins dynamically and takes the open vacancy.
                // The displaced base fence must release and evict cleanly.
                let filled = lower.update_replicas([third, node_identity_for_id("node-4")]);
                peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                    range: WireRangeOwnership::from_range(&filled),
                });
                assert!(!peer.range_install_incomplete("kv", 0));
                assert!(!peer.range_mirrors.lock().contains_key(&("kv".into(), 0)));
                assert_eq!(peer.evicted_range_rows_total(), 1);
                assert_eq!(
                    peer.snapshot_rows(&rt.db().store(), &wire, 1)
                        .unwrap()
                        .len(),
                    0
                );
            } else {
                // Owner resumes the retained former owner with zero rows transferred.
                let epoch = lower.epoch().value();
                peer.supervisor.persist_self_vote_and_term(epoch).unwrap();
                let mut req = ClusterRangeWalRequest {
                    ownership_epoch: epoch,
                    term: epoch,
                    target_lsn: 1,
                    ..probe()
                };
                let base = peer.handle_recover_range_wal(req.clone());
                assert_eq!(base.rows, 1);
                assert!(!base.applied);
                assert_eq!(base.digest.len(), 32);
                req.base_lsn = 1;
                req.base_digest = base.digest.clone();
                req.target_digest = base.digest;
                req.wal = encode_change_batch_binary(&[]);
                let resumed = peer.handle_recover_range_wal(req);
                assert!(resumed.applied);
                assert_eq!(resumed.rows, 1);
                assert!(!peer.range_install_incomplete("kv", 0));
                assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
                assert_eq!(peer.evicted_range_rows_total(), 0);
            }
        }
    }

    #[test]
    fn recovery_wal_fair_eviction_protects_quiet_ranges_from_hot_range() {
        use crate::replication::logical::range_position_hash;
        let mut wal = RecoveryWal::default();
        let mut quiet = mirror_row(1, 1);
        quiet.collection = "cloud_metrics".into();
        let quiet_tail = range_position_hash(&quiet);
        wal.retain(
            std::slice::from_ref(&quiet),
            Arc::new(encode_change_record_fragments(std::slice::from_ref(&quiet))),
            false,
        );
        for lsn in 1..=(CACHE_BATCHES as u64 + 128) {
            let mut hot = mirror_row(lsn, 1);
            hot.collection = "hot_table".into();
            wal.retain(
                std::slice::from_ref(&hot),
                Arc::new(encode_change_record_fragments(std::slice::from_ref(&hot))),
                false,
            );
        }
        assert_eq!(wal.total_batches, CACHE_BATCHES);
        let quiet_req = ClusterRangeWalRequest {
            collection: "cloud_metrics".into(),
            range_id: 0,
            owner_id: "node-2".into(),
            slot_end: 8192,
            term: 1,
            ownership_epoch: 1,
            target_lsn: 1,
            by_position: true,
            ..Default::default()
        };
        assert!(wal.since(&quiet_req, 1, &quiet_tail).is_some());
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_timeseries_via_position_and_digest_with_different_series_ids()
    {
        use crate::replication::logical::range_position_hash;
        let dir = tempfile::tempdir().unwrap();
        let ddl = "CREATE TIMESERIES cloud_metrics";

        // Owner writes 2 TimeSeries points with distinct inline tag sets.
        let owner_rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("ts-owner.rdb"),
        ))
        .unwrap();
        owner_rt.execute_query(ddl).unwrap();
        owner_rt
            .execute_query(
                r#"INSERT INTO cloud_metrics (metric,value,tags,timestamp)
                   VALUES ('cpu',42,{"host":"east","env":"prod"},1796601600000000000)"#,
            )
            .unwrap();
        owner_rt
            .execute_query(
                r#"INSERT INTO cloud_metrics (metric,value,tags,timestamp)
                   VALUES ('cpu',99,{"host":"north","env":"prod"},1796601601000000000)"#,
            )
            .unwrap();

        let (owner_coord, base_lower, _) = two_mirrored_ranges(owner_rt.clone());
        let mut wire = WireRangeOwnership::from_range(&base_lower);
        wire.collection = "cloud_metrics".into();
        wire.slot_start = 0;
        wire.slot_end = PRODUCTION_HASH_SLOT_COUNT;
        let ts_range = wire.to_range_ownership().unwrap();

        let owner_store = owner_rt.db().store();
        let mut snap = owner_coord.snapshot_rows(&owner_store, &wire, 1).unwrap();
        assert_eq!(snap.len(), 2);
        snap.sort_by_key(|r| r.entity_id);
        snap[0].lsn = 1;
        snap[1].lsn = 2;

        let authority = RangeAuthority {
            range_id: 0,
            min_term: 1,
            min_ownership_epoch: 1,
        };
        let held_hash = range_position_hash(&snap[0]);

        for by_position in [true, false] {
            let path = dir.path().join(format!("ts-mirror-{by_position}.rdb"));
            let open =
                || RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            {
                let rt = open();
                rt.execute_query(ddl).unwrap();
                // Pre-allocate series_id 0 for a DIFFERENT host on the mirror so
                // owner and mirror hold distinct local series_id numbers for the
                // exact same logical series.
                crate::runtime::intern_timeseries_series(
                    &rt.db().store(),
                    "cloud_metrics",
                    "cpu",
                    &HashMap::from([("host".to_string(), "west".to_string())]),
                )
                .unwrap();
                LogicalChangeApplier::new(0)
                    .apply_range_batch(&rt.db(), &snap[..1], &authority)
                    .unwrap();
                rt.checkpoint().unwrap();
            }

            let rt = open();
            let (peer, _, _) = two_mirrored_ranges(rt.clone());
            peer.catalog.write().apply_update(ts_range.clone()).unwrap();
            peer.applied_cp_index.store(1, Ordering::Release);
            peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .unwrap();
            peer.supervisor.persist_self_vote_and_term(1).unwrap();

            let base_req = ClusterRangeWalRequest {
                collection: "cloud_metrics".into(),
                range_id: 0,
                owner_id: "node-2".into(),
                slot_start: 0,
                slot_end: PRODUCTION_HASH_SLOT_COUNT.into(),
                term: 1,
                ownership_epoch: 1,
                target_lsn: 2,
                by_position,
                ..Default::default()
            };

            if by_position {
                let probed = peer.handle_recover_range_wal(base_req.clone());
                assert_eq!(probed.position_lsn, 1);
                assert_eq!(probed.position_hash, held_hash);

                // Corrupt position_hash must be rejected fail-closed.
                let mut bad_hash = held_hash.to_vec();
                bad_hash[0] ^= 0xff;
                let corrupt_req = ClusterRangeWalRequest {
                    base_lsn: 1,
                    base_digest: bad_hash,
                    wal: encode_change_batch_binary(&snap[1..]),
                    ..base_req.clone()
                };
                assert!(!peer.handle_recover_range_wal(corrupt_req).applied);
                assert!(peer.range_install_incomplete("cloud_metrics", 0));

                let resume = ClusterRangeWalRequest {
                    base_lsn: 1,
                    base_digest: held_hash.to_vec(),
                    wal: encode_change_batch_binary(&snap[1..]),
                    ..base_req
                };
                let reply = peer.handle_recover_range_wal(resume);
                assert!(reply.applied);
                assert_eq!(reply.rows, 1);
            } else {
                // Digest-based WAL-delta resume must match despite different local series_id.
                let probed = peer.handle_recover_range_wal(base_req.clone());
                assert_eq!(probed.rows, 1);
                assert_eq!(probed.digest.len(), 32);
                let (expected_base, expected_target) =
                    digests(&owner_rt, &snap, &BTreeSet::from([snap[1].entity_id])).unwrap();
                assert_eq!(probed.digest, expected_base);

                let resume = ClusterRangeWalRequest {
                    base_lsn: 1,
                    base_digest: expected_base,
                    target_digest: expected_target.clone(),
                    wal: encode_change_batch_binary(&snap[1..]),
                    ..base_req
                };
                let reply = peer.handle_recover_range_wal(resume);
                assert!(reply.applied);
                assert_eq!(reply.rows, 2);
                assert_eq!(reply.digest, expected_target);
            }

            assert!(!peer.range_install_incomplete("cloud_metrics", 0));
            assert_eq!(peer.evicted_range_rows_total(), 0);
            assert_eq!(peer.local_range_applied_lsn("cloud_metrics", 0), 2);
            for (host, expected_count) in [("east", 1), ("north", 1), ("west", 0)] {
                let res = rt
                    .execute_query(&format!(
                        "SELECT metric, value FROM cloud_metrics WHERE tags.host = '{host}'"
                    ))
                    .unwrap();
                assert_eq!(res.result.records.len(), expected_count);
            }
        }
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_table_and_document_updates_and_deletes_by_position() {
        use crate::replication::logical::range_position_hash;
        let dir = tempfile::tempdir().unwrap();

        // 1. SQL Table with INSERT + MVCC UPDATE (new physical entity_id) + DELETE.
        let owner_rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("dml-owner.rdb"),
        ))
        .unwrap();
        let table_ddl = r#"CREATE TABLE "items" (id INT PRIMARY KEY, val INT)"#;
        owner_rt.execute_query(table_ddl).unwrap();
        owner_rt
            .execute_query(r#"INSERT INTO "items" (id, val) VALUES (1, 10), (2, 20)"#)
            .unwrap();
        let (owner_coord, base_lower, _) = two_mirrored_ranges(owner_rt.clone());
        let mut wire = WireRangeOwnership::from_range(&base_lower);
        wire.collection = "items".into();
        wire.slot_start = 0;
        wire.slot_end = PRODUCTION_HASH_SLOT_COUNT;
        let items_range = wire.to_range_ownership().unwrap();

        let owner_store = owner_rt.db().store();
        let mut initial = owner_coord.snapshot_rows(&owner_store, &wire, 1).unwrap();
        initial.sort_by_key(|r| r.entity_id);
        assert_eq!(initial.len(), 2);
        initial[0].lsn = 1;
        initial[1].lsn = 2;
        let row1_id = initial[0].entity_id;
        let row2_id = initial[1].entity_id;

        // Perform an MVCC UPDATE on id=1, a DELETE on id=2, and an INSERT of id=3.
        owner_rt
            .execute_query(r#"UPDATE "items" SET val = 111 WHERE id = 1"#)
            .unwrap();
        owner_rt
            .execute_query(r#"DELETE FROM "items" WHERE id = 2"#)
            .unwrap();
        owner_rt
            .execute_query(r#"INSERT INTO "items" (id, val) VALUES (3, 30)"#)
            .unwrap();

        let updated_entity = owner_store
            .try_get_table_row_by_logical_id("items", EntityId::new(row1_id))
            .unwrap()
            .expect("live updated row");
        assert_eq!(updated_entity.logical_id().raw(), row1_id);
        assert_ne!(updated_entity.id.raw(), row1_id);
        let after_rows = owner_coord.snapshot_rows(&owner_store, &wire, 1).unwrap();
        let row3 = after_rows
            .iter()
            .find(|r| r.entity_id != updated_entity.id.raw())
            .expect("inserted row 3")
            .clone();

        let version = owner_store.format_version();
        let update_rec = ChangeRecord {
            term: 1,
            lsn: 3,
            timestamp: 1,
            operation: ChangeOperation::Update,
            collection: "items".into(),
            entity_id: updated_entity.id.raw(),
            entity_kind: "row".into(),
            entity_bytes: Some(UnifiedStore::serialize_entity(&updated_entity, version)),
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: Some(0),
            ownership_epoch: Some(1),
        };
        let delete_rec = ChangeRecord {
            term: 1,
            lsn: 4,
            timestamp: 1,
            operation: ChangeOperation::Delete,
            collection: "items".into(),
            entity_id: row2_id,
            entity_kind: "row".into(),
            entity_bytes: None,
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: Some(0),
            ownership_epoch: Some(1),
        };
        let insert_rec = ChangeRecord { lsn: 5, ..row3 };
        let dml_suffix = vec![update_rec, delete_rec, insert_rec];

        let authority = RangeAuthority {
            range_id: 0,
            min_term: 1,
            min_ownership_epoch: 1,
        };
        let seed_mirror = |name: &str| {
            let path = dir.path().join(name);
            let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap();
            rt.execute_query(table_ddl).unwrap();
            LogicalChangeApplier::new(0)
                .apply_range_batch(&rt.db(), &initial, &authority)
                .unwrap();
            rt.checkpoint().unwrap();
            drop(rt);
            RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path)).unwrap()
        };

        let mirror_rt = seed_mirror("dml-mirror-cross.rdb");
        let (peer, _, _) = two_mirrored_ranges(mirror_rt.clone());
        peer.catalog.write().apply_update(items_range).unwrap();
        peer.applied_cp_index.store(1, Ordering::Release);
        peer.attach_runtime(mirror_rt.clone(), tokio::runtime::Handle::current())
            .unwrap();
        peer.supervisor.persist_self_vote_and_term(1).unwrap();

        let held_hash = range_position_hash(&initial[1]);
        let probe_req = ClusterRangeWalRequest {
            collection: "items".into(),
            range_id: 0,
            owner_id: "node-2".into(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT.into(),
            term: 1,
            ownership_epoch: 1,
            target_lsn: 5,
            by_position: true,
            ..Default::default()
        };
        let probed = peer.handle_recover_range_wal(probe_req.clone());
        assert_eq!(probed.position_lsn, 2);
        assert_eq!(probed.position_hash, held_hash);

        // Cross-term reissue MUST fail closed for pre-existing UPDATE/DELETE.
        let cross_term_suffix: Vec<_> =
            dml_suffix.iter().cloned().map(|r| r.with_term(2)).collect();
        peer.supervisor.persist_self_vote_and_term(2).unwrap();
        let cross_term_req = ClusterRangeWalRequest {
            term: 2,
            base_lsn: 2,
            base_digest: held_hash.to_vec(),
            wal: encode_change_batch_binary(&cross_term_suffix),
            ..probe_req.clone()
        };
        assert!(!peer.handle_recover_range_wal(cross_term_req).applied);
        assert!(peer.range_install_incomplete("items", 0));

        // Exact same (epoch, term) + matching position_hash succeeds with 0 resets.
        let mirror_rt_same = seed_mirror("dml-mirror-same.rdb");
        let (peer_same, _, _) = two_mirrored_ranges(mirror_rt_same.clone());
        peer_same
            .catalog
            .write()
            .apply_update(wire.to_range_ownership().unwrap())
            .unwrap();
        peer_same.applied_cp_index.store(1, Ordering::Release);
        peer_same
            .attach_runtime(mirror_rt_same.clone(), tokio::runtime::Handle::current())
            .unwrap();
        peer_same.supervisor.persist_self_vote_and_term(1).unwrap();
        let resume_req = ClusterRangeWalRequest {
            base_lsn: 2,
            base_digest: held_hash.to_vec(),
            wal: encode_change_batch_binary(&dml_suffix),
            ..probe_req
        };
        let reply = peer_same.handle_recover_range_wal(resume_req);
        assert!(reply.applied);
        assert_eq!(reply.rows, 3);
        assert!(!peer_same.range_install_incomplete("items", 0));
        assert_eq!(peer_same.evicted_range_rows_total(), 0);
        assert_eq!(peer_same.local_range_applied_lsn("items", 0), 5);

        let rows = mirror_rt_same
            .execute_query(r#"SELECT id, val FROM "items" ORDER BY id"#)
            .unwrap();
        assert_eq!(
            rows.result.records.len(),
            2,
            "unexpected rows: {:?}",
            rows.result.records
        );
        assert_eq!(rows.result.records[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(
            rows.result.records[0].get("val"),
            Some(&Value::Integer(111))
        );
        assert_eq!(rows.result.records[1].get("id"), Some(&Value::Integer(3)));
        assert_eq!(rows.result.records[1].get("val"), Some(&Value::Integer(30)));

        // 2. Document collection (`CREATE DOCUMENT`) with INSERT + UPDATE + DELETE by position.
        let doc_owner = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("doc-owner.rdb"),
        ))
        .unwrap();
        let doc_ddl = "CREATE DOCUMENT notes";
        doc_owner.execute_query(doc_ddl).unwrap();
        doc_owner
            .execute_query(r#"INSERT INTO notes DOCUMENT VALUES ({"id":"d1","text":"v1"})"#)
            .unwrap();
        let (doc_coord, doc_base, _) = two_mirrored_ranges(doc_owner.clone());
        let mut doc_wire = WireRangeOwnership::from_range(&doc_base);
        doc_wire.collection = "notes".into();
        doc_wire.slot_start = 0;
        doc_wire.slot_end = PRODUCTION_HASH_SLOT_COUNT;
        let doc_store = doc_owner.db().store();
        let mut doc_initial = doc_coord.snapshot_rows(&doc_store, &doc_wire, 1).unwrap();
        assert_eq!(doc_initial.len(), 1);
        doc_initial[0].lsn = 1;

        doc_owner
            .execute_query(r#"INSERT INTO notes DOCUMENT VALUES ({"id":"d2","text":"v2"})"#)
            .unwrap();
        let doc_after = doc_coord.snapshot_rows(&doc_store, &doc_wire, 1).unwrap();
        let doc2 = doc_after
            .iter()
            .find(|r| r.entity_id != doc_initial[0].entity_id)
            .expect("second document")
            .clone();
        let doc_suffix = vec![
            ChangeRecord { lsn: 2, ..doc2 },
            ChangeRecord {
                term: 1,
                lsn: 3,
                timestamp: 1,
                operation: ChangeOperation::Delete,
                collection: "notes".into(),
                entity_id: doc_initial[0].entity_id,
                entity_kind: "row".into(),
                entity_bytes: None,
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: Some(0),
                ownership_epoch: Some(1),
            },
        ];

        let doc_mirror_path = dir.path().join("doc-mirror.rdb");
        let open_doc_mirror = || {
            RedDBRuntime::with_options(crate::RedDBOptions::persistent(&doc_mirror_path)).unwrap()
        };
        {
            let rt = open_doc_mirror();
            rt.execute_query(doc_ddl).unwrap();
            LogicalChangeApplier::new(0)
                .apply_range_batch(&rt.db(), &doc_initial, &authority)
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let doc_mirror_rt = open_doc_mirror();
        let (doc_peer, _, _) = two_mirrored_ranges(doc_mirror_rt.clone());
        doc_peer
            .catalog
            .write()
            .apply_update(doc_wire.to_range_ownership().unwrap())
            .unwrap();
        doc_peer.applied_cp_index.store(1, Ordering::Release);
        doc_peer
            .attach_runtime(doc_mirror_rt.clone(), tokio::runtime::Handle::current())
            .unwrap();
        doc_peer.supervisor.persist_self_vote_and_term(1).unwrap();

        let doc_held = range_position_hash(&doc_initial[0]);
        let doc_req = ClusterRangeWalRequest {
            collection: "notes".into(),
            range_id: 0,
            owner_id: "node-2".into(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT.into(),
            term: 1,
            ownership_epoch: 1,
            base_lsn: 1,
            target_lsn: 3,
            base_digest: doc_held.to_vec(),
            wal: encode_change_batch_binary(&doc_suffix),
            by_position: true,
            ..Default::default()
        };
        let doc_reply = doc_peer.handle_recover_range_wal(doc_req);
        assert!(doc_reply.applied);
        assert_eq!(doc_reply.rows, 2);
        assert_eq!(doc_peer.evicted_range_rows_total(), 0);
        let remaining_docs = doc_mirror_rt
            .execute_query("SELECT body FROM notes")
            .unwrap();
        assert_eq!(remaining_docs.result.records.len(), 1);
    }

    #[test]
    fn timeseries_snapshot_and_batch_interner_preserve_all_series_and_tags_at_scale() {
        let dir = tempfile::tempdir().unwrap();
        let owner_rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("ts-scale-owner.rdb"),
        ))
        .unwrap();
        let ddl = "CREATE TIMESERIES cloud_metrics";
        owner_rt.execute_query(ddl).unwrap();
        // 1,000 points across 100 distinct series (matching cloud_metrics scale).
        for batch in 0..20 {
            let mut values = Vec::with_capacity(50);
            for offset in 0..50 {
                let idx = batch * 50 + offset;
                let host = idx % 100;
                let env = if host % 2 == 0 { "prod" } else { "staging" };
                let ts = 1_796_601_600_000_000_000u64 + idx as u64 * 1_000_000;
                values.push(format!(
                    r#"('cpu',{idx},{{"host":"h{host}","env":"{env}"}},{ts})"#
                ));
            }
            owner_rt
                .execute_query(&format!(
                    "INSERT INTO cloud_metrics (metric,value,tags,timestamp) VALUES {}",
                    values.join(",")
                ))
                .unwrap();
        }

        let (owner_coord, base_lower, _) = two_mirrored_ranges(owner_rt.clone());
        let mut wire = WireRangeOwnership::from_range(&base_lower);
        wire.collection = "cloud_metrics".into();
        wire.slot_start = 0;
        wire.slot_end = PRODUCTION_HASH_SLOT_COUNT;
        let owner_store = owner_rt.db().store();
        let snap = owner_coord.snapshot_rows(&owner_store, &wire, 1).unwrap();
        assert_eq!(snap.len(), 1_000);

        let target_rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("ts-scale-target.rdb"),
        ))
        .unwrap();
        target_rt.execute_query(ddl).unwrap();
        let authority = RangeAuthority {
            range_id: 0,
            min_term: 1,
            min_ownership_epoch: 1,
        };
        let batches = snapshot_batches::stream(
            snap,
            ClusterRangeBatchRequest {
                collection: "cloud_metrics".into(),
                range_id: 0,
                term: 1,
                ownership_epoch: 1,
                owner_id: "node-1".into(),
                snapshot_watermark_lsn: 1_000,
                ..Default::default()
            },
            crate::transport::grpc_max_message_bytes(),
        )
        .unwrap();
        let mut chunk_count = 0usize;
        for batch_res in batches {
            let req = batch_res.unwrap();
            let decoded = decode_change_batch_binary(&req.change_records_binary).unwrap();
            let offset = chunk_count as u64 * 512;
            LogicalChangeApplier::new(offset)
                .apply_fenced_batch(
                    &target_rt.db(),
                    &decoded,
                    ApplyMode::Replica,
                    Some(&authority),
                )
                .unwrap();
            chunk_count += 1;
        }
        assert_eq!(chunk_count, 2);

        let total = target_rt
            .execute_query("SELECT metric FROM cloud_metrics")
            .unwrap();
        assert_eq!(total.result.records.len(), 1_000);
        let h42 = target_rt
            .execute_query("SELECT metric FROM cloud_metrics WHERE tags.host = 'h42'")
            .unwrap();
        assert_eq!(h42.result.records.len(), 10);
        let prod = target_rt
            .execute_query("SELECT metric FROM cloud_metrics WHERE tags.env = 'prod'")
            .unwrap();
        assert_eq!(prod.result.records.len(), 500);
    }

    #[test]
    fn recovery_wal_retains_large_burst_for_iterative_pre_cutover_delta_convergence() {
        let mut wal = RecoveryWal::default();
        let epoch = 2u64;
        let term = 5u64;
        let batch_size = 100u64;
        let total_batches = 60u64; // 6,000 records (> legacy 4,096 cap, <= 16,384 cap)
        for batch_idx in 0..total_batches {
            let mut records = Vec::with_capacity(batch_size as usize);
            for offset in 1..=batch_size {
                let lsn = batch_idx * batch_size + offset;
                let rec = ChangeRecord {
                    term,
                    lsn,
                    timestamp: lsn,
                    operation: ChangeOperation::Insert,
                    collection: "logs".into(),
                    entity_id: lsn,
                    entity_kind: "row".into(),
                    entity_bytes: Some(vec![1, 2, 3, 4]),
                    metadata: None,
                    old_key: None,
                    publication: None,
                    refresh_records: None,
                    range_id: Some(3),
                    ownership_epoch: Some(epoch),
                };
                records.push(rec);
            }
            wal.retain(&records, Arc::new(vec![0u8; 256]), false);
        }

        // Single-shot large burst extraction (6,000 records) succeeds under raised cap.
        let full = wal
            .delta_after("logs", 3, epoch, term, 0, 6_000)
            .expect("6,000-record burst must remain retained during snapshot + checkpoint");
        let full_count: u64 = full.iter().map(|(count, _)| u64::from(*count)).sum();
        assert_eq!(full_count, 6_000);
        assert_eq!(full.len(), 60);

        // Multi-round iterative pre-cutover slices converge contiguously with zero gaps.
        let round1 = wal
            .delta_after("logs", 3, epoch, term, 0, 4_000)
            .expect("round 1 pre-cutover delta");
        let round2 = wal
            .delta_after("logs", 3, epoch, term, 4_000, 5_900)
            .expect("round 2 pre-cutover delta");
        let cutover = wal
            .delta_after("logs", 3, epoch, term, 5_900, 6_000)
            .expect("final cutover delta");
        let total_replayed: u64 = round1
            .iter()
            .chain(round2.iter())
            .chain(cutover.iter())
            .map(|(count, _)| u64::from(*count))
            .sum();
        assert_eq!(total_replayed, 6_000);
    }

    #[test]
    fn sibling_tail_fetch_b42_to_c41_converges_before_promotion_without_loss() {
        use crate::replication::logical::range_position_hash;

        let dir = tempfile::tempdir().expect("tempdir");
        let epoch = 3u64;
        let term = 7u64;
        let records: Vec<ChangeRecord> = (1u64..=42u64)
            .map(|lsn| mirror_row(lsn, epoch).with_term(term))
            .collect();
        let authority = RangeAuthority {
            range_id: 0,
            min_term: term,
            min_ownership_epoch: epoch,
        };

        // Surviving sibling B applied and retained through LSN 42 (including a
        // coalesced boundary batch [41, 42] in one run and an aligned [42] batch
        // in another).
        for coalesced_tail in [false, true] {
            let candidate_path = dir
                .path()
                .join(format!("sibling-c-converge-{coalesced_tail}.rdb"));
            let candidate_rt =
                RedDBRuntime::with_options(crate::RedDBOptions::persistent(&candidate_path))
                    .expect("candidate runtime");
            candidate_rt
                .execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
                .expect("create kv");

            // Candidate C only received 1..=41 before primary A disappeared.
            let candidate_applier = LogicalChangeApplier::new(0);
            candidate_applier
                .apply_range_batch(&candidate_rt.db(), &records[..41], &authority)
                .expect("apply prefix 1..=41 to C");
            assert_eq!(candidate_applier.last_applied_lsn(), 41);
            assert!(candidate_rt
                .db()
                .store()
                .get("kv", EntityId::new(42))
                .is_none());

            let mut donor_wal = RecoveryWal::default();
            if coalesced_tail {
                let batch = &records[40..42];
                donor_wal.retain(batch, Arc::new(encode_change_record_fragments(batch)), true);
            } else {
                for rec in &records[40..42] {
                    donor_wal.retain(
                        std::slice::from_ref(rec),
                        Arc::new(encode_change_record_fragments(std::slice::from_ref(rec))),
                        true,
                    );
                }
            }

            let hash_41 = range_position_hash(&records[40]);
            let hash_42 = range_position_hash(&records[41]);
            let reachable = vec![
                SiblingReplicaState {
                    node_id: "node-b".to_owned(),
                    ownership_epoch: epoch,
                    applied_term: term,
                    applied_lsn: 42,
                    gap_free: true,
                    tail_hash_blake3: Some(hash_42),
                },
                SiblingReplicaState {
                    node_id: "node-c".to_owned(),
                    ownership_epoch: epoch,
                    applied_term: term,
                    applied_lsn: 41,
                    gap_free: true,
                    tail_hash_blake3: Some(hash_41),
                },
            ];

            let plan = plan_sibling_tail_fetch("kv", 0, "node-c", &reachable)
                .expect("plan B=42 -> C=41 tail fetch");
            assert_eq!(
                plan,
                SiblingTailFetchPlan::FetchRequired {
                    collection: "kv".to_owned(),
                    range_id: 0,
                    candidate_node_id: "node-c".to_owned(),
                    donor_node_id: "node-b".to_owned(),
                    ownership_epoch: epoch,
                    candidate_term: term,
                    donor_term: term,
                    from_lsn: 41,
                    through_lsn: 42,
                    expected_tail_hash_blake3: Some(hash_42),
                }
            );

            let outcome = fetch_and_apply_sibling_tail(
                &plan,
                &donor_wal,
                &candidate_rt.db(),
                &candidate_applier,
            )
            .expect("apply LSN 42 from B to C before promotion");
            assert_eq!(
                outcome,
                SiblingTailFetchOutcome {
                    candidate_node_id: "node-c".to_owned(),
                    donor_node_id: Some("node-b".to_owned()),
                    records_applied: 1,
                    converged_term: term,
                    converged_lsn: 42,
                    tail_hash_blake3: Some(hash_42),
                }
            );
            assert_eq!(candidate_applier.last_applied_lsn(), 42);
            assert_eq!(candidate_applier.last_applied_term(), term);
            assert!(candidate_rt
                .db()
                .store()
                .get("kv", EntityId::new(42))
                .is_some());

            let cursor = candidate_rt
                .db()
                .store()
                .range_cursor("kv", 0)
                .expect("read cursor")
                .expect("cursor persisted");
            assert_eq!(cursor.epoch, epoch);
            assert_eq!(cursor.term, term);
            assert_eq!(cursor.lsn, 42);
            assert_eq!(cursor.tail, Some(hash_42));

            let query = candidate_rt
                .execute_query(r#"SELECT id FROM "kv" WHERE id = 42"#)
                .expect("query row 42");
            assert_eq!(query.result.records.len(), 1);
            assert_eq!(query.result.records[0].get("id"), Some(&Value::Integer(42)));
        }
    }

    #[test]
    fn sibling_tail_fetch_already_equal_is_zero_op_fast_path() {
        use crate::replication::logical::range_position_hash;

        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .expect("create kv");
        let rec42 = mirror_row(42, 2).with_term(5);
        let hash_42 = range_position_hash(&rec42);

        let reachable = vec![
            SiblingReplicaState {
                node_id: "node-b".to_owned(),
                ownership_epoch: 2,
                applied_term: 5,
                applied_lsn: 42,
                gap_free: true,
                tail_hash_blake3: Some(hash_42),
            },
            SiblingReplicaState {
                node_id: "node-c".to_owned(),
                ownership_epoch: 2,
                applied_term: 5,
                applied_lsn: 42,
                gap_free: true,
                tail_hash_blake3: Some(hash_42),
            },
        ];

        let plan = plan_sibling_tail_fetch("kv", 0, "node-c", &reachable)
            .expect("equal replicas produce UpToDate plan");
        assert_eq!(
            plan,
            SiblingTailFetchPlan::UpToDate {
                collection: "kv".to_owned(),
                range_id: 0,
                candidate_node_id: "node-c".to_owned(),
                ownership_epoch: 2,
                applied_term: 5,
                applied_lsn: 42,
            }
        );

        let empty_donor_wal = RecoveryWal::default();
        let applier = LogicalChangeApplier::new(42);
        let outcome = fetch_and_apply_sibling_tail(&plan, &empty_donor_wal, &rt.db(), &applier)
            .expect("zero-op fast path succeeds without WAL read");
        assert_eq!(
            outcome,
            SiblingTailFetchOutcome {
                candidate_node_id: "node-c".to_owned(),
                donor_node_id: None,
                records_applied: 0,
                converged_term: 5,
                converged_lsn: 42,
                tail_hash_blake3: None,
            }
        );
        assert_eq!(applier.last_applied_lsn(), 42);
    }

    #[test]
    fn sibling_tail_fetch_donor_gap_or_truncated_wal_fails_closed_without_corrupting_candidate() {
        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .expect("create kv");
        let epoch = 1u64;
        let term = 1u64;
        let records: Vec<ChangeRecord> = (1u64..=42u64)
            .map(|lsn| mirror_row(lsn, epoch).with_term(term))
            .collect();
        let authority = RangeAuthority {
            range_id: 0,
            min_term: term,
            min_ownership_epoch: epoch,
        };
        let applier = LogicalChangeApplier::new(0);
        applier
            .apply_range_batch(&rt.db(), &records[..40], &authority)
            .expect("apply 1..=40");

        // 1. Donor reports `!gap_free` -> planner fails closed immediately.
        let gapped_replicas = vec![
            SiblingReplicaState {
                node_id: "node-b".to_owned(),
                ownership_epoch: epoch,
                applied_term: term,
                applied_lsn: 42,
                gap_free: false,
                tail_hash_blake3: None,
            },
            SiblingReplicaState {
                node_id: "node-c".to_owned(),
                ownership_epoch: epoch,
                applied_term: term,
                applied_lsn: 40,
                gap_free: true,
                tail_hash_blake3: None,
            },
        ];
        assert_eq!(
            plan_sibling_tail_fetch("kv", 0, "node-c", &gapped_replicas),
            Err(SiblingTailFetchError::ReplicaHasGap {
                node_id: "node-b".to_owned(),
                applied_lsn: 42,
            })
        );

        // 2. Donor WAL is truncated (retains only LSN 42, missing LSN 41) ->
        //    execution fails closed without mutating C (still at 40 rows).
        let healthy_replicas = vec![
            SiblingReplicaState {
                node_id: "node-b".to_owned(),
                ownership_epoch: epoch,
                applied_term: term,
                applied_lsn: 42,
                gap_free: true,
                tail_hash_blake3: None,
            },
            SiblingReplicaState {
                node_id: "node-c".to_owned(),
                ownership_epoch: epoch,
                applied_term: term,
                applied_lsn: 40,
                gap_free: true,
                tail_hash_blake3: None,
            },
        ];
        let plan =
            plan_sibling_tail_fetch("kv", 0, "node-c", &healthy_replicas).expect("plan 40 -> 42");
        let mut truncated_wal = RecoveryWal::default();
        let only_42 = std::slice::from_ref(&records[41]);
        truncated_wal.retain(
            only_42,
            Arc::new(encode_change_record_fragments(only_42)),
            true,
        );
        let err = fetch_and_apply_sibling_tail(&plan, &truncated_wal, &rt.db(), &applier)
            .expect_err("truncated donor WAL must fail closed");
        assert_eq!(
            err,
            SiblingTailFetchError::DonorDeltaUnavailable {
                donor_node_id: "node-b".to_owned(),
                collection: "kv".to_owned(),
                range_id: 0,
                from_lsn: 40,
                target_lsn: 42,
            }
        );
        assert_eq!(applier.last_applied_lsn(), 40);
        assert_eq!(
            rt.db()
                .store()
                .get_collection("kv")
                .expect("kv collection")
                .count(),
            40
        );
        assert!(rt.db().store().get("kv", EntityId::new(42)).is_none());
    }

    #[test]
    fn sibling_tail_fetch_term_regression_and_checksum_corruption_fail_closed() {
        use crate::replication::logical::range_position_hash;

        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        rt.execute_query(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#)
            .expect("create kv");
        let epoch = 2u64;
        let rec41 = mirror_row(41, epoch).with_term(3);
        let rec42_term3 = mirror_row(42, epoch).with_term(3);
        let rec42_term4 = mirror_row(42, epoch).with_term(4);

        let authority = RangeAuthority {
            range_id: 0,
            min_term: 3,
            min_ownership_epoch: epoch,
        };
        let applier = LogicalChangeApplier::new(40);
        applier
            .apply_range_batch(&rt.db(), std::slice::from_ref(&rec41), &authority)
            .expect("apply LSN 41");
        assert_eq!(applier.last_applied_lsn(), 41);

        // 1. Lower-term candidate ahead in LSN (uncommitted stale tail) -> TermRegression.
        let diverged_replicas = vec![
            SiblingReplicaState {
                node_id: "node-b".to_owned(),
                ownership_epoch: epoch,
                applied_term: 4,
                applied_lsn: 42,
                gap_free: true,
                tail_hash_blake3: None,
            },
            SiblingReplicaState {
                node_id: "node-c".to_owned(),
                ownership_epoch: epoch,
                applied_term: 3,
                applied_lsn: 45,
                gap_free: true,
                tail_hash_blake3: None,
            },
        ];
        assert!(matches!(
            plan_sibling_tail_fetch("kv", 0, "node-c", &diverged_replicas),
            Err(SiblingTailFetchError::TermRegression { .. })
        ));

        // 2. Donor WAL holds term 3 while plan expects donor_term 4 -> TermRegression.
        let plan_term4 = plan_sibling_tail_fetch(
            "kv",
            0,
            "node-c",
            &[
                SiblingReplicaState {
                    node_id: "node-b".to_owned(),
                    ownership_epoch: epoch,
                    applied_term: 4,
                    applied_lsn: 42,
                    gap_free: true,
                    tail_hash_blake3: Some(range_position_hash(&rec42_term4)),
                },
                SiblingReplicaState {
                    node_id: "node-c".to_owned(),
                    ownership_epoch: epoch,
                    applied_term: 3,
                    applied_lsn: 41,
                    gap_free: true,
                    tail_hash_blake3: Some(range_position_hash(&rec41)),
                },
            ],
        )
        .expect("plan 41 (term 3) -> 42 (term 4)");
        let mut stale_term_wal = RecoveryWal::default();
        stale_term_wal.retain(
            std::slice::from_ref(&rec42_term3),
            Arc::new(encode_change_record_fragments(std::slice::from_ref(
                &rec42_term3,
            ))),
            true,
        );
        assert!(matches!(
            fetch_and_apply_sibling_tail(&plan_term4, &stale_term_wal, &rt.db(), &applier),
            Err(SiblingTailFetchError::TermRegression { .. })
        ));
        assert_eq!(applier.last_applied_lsn(), 41);

        // 3. Framed delta payload checksum corruption and tail-hash corruption ->
        //    ChecksumMismatch, leaving C completely untouched at LSN 41.
        let mut good_wal = RecoveryWal::default();
        good_wal.retain(
            std::slice::from_ref(&rec42_term4),
            Arc::new(encode_change_record_fragments(std::slice::from_ref(
                &rec42_term4,
            ))),
            true,
        );
        let valid_delta = good_wal
            .frame_sibling_tail_delta(&plan_term4)
            .expect("frame valid delta")
            .expect("delta present");

        let mut corrupt_payload = valid_delta.clone();
        corrupt_payload.framed_wal[0] ^= 0xff;
        assert!(matches!(
            apply_sibling_tail_delta(&plan_term4, Some(&corrupt_payload), &rt.db(), &applier),
            Err(SiblingTailFetchError::ChecksumMismatch { .. })
        ));

        let mut corrupt_tail = valid_delta;
        corrupt_tail.tail_hash_blake3[0] ^= 0x01;
        assert!(matches!(
            apply_sibling_tail_delta(&plan_term4, Some(&corrupt_tail), &rt.db(), &applier),
            Err(SiblingTailFetchError::ChecksumMismatch { .. })
        ));

        assert_eq!(applier.last_applied_lsn(), 41);
        assert!(rt.db().store().get("kv", EntityId::new(42)).is_none());
    }
}
