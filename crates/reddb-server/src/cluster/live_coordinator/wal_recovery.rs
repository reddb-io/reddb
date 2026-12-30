use super::*;
use crate::replication::logical::range_position_hash;
use crate::storage::{EntityData, EntityKind, RedDB, UnifiedEntity};
use prost::Message;
use reddb_grpc_proto::supervisor::{ClusterRangeWalReply, ClusterRangeWalRequest};
use reddb_wire::replication::ChangeRecordJsonValue;

#[path = "mirror_digest.rs"]
mod mirror_digest;
pub(super) use mirror_digest::MirrorBase;

const CACHE_BYTES: usize = 64 * 1024 * 1024;
const CACHE_BATCHES: usize = 16_384;
const MIN_PROTECTED_BATCHES_PER_RANGE: usize = 8;
const MAX_SUFFIX: usize = 16 * 1024 * 1024;
const MAX_RECORDS: u64 = 16_384;

type SiblingErr = SiblingTailFetchError;
type WalReq = ClusterRangeWalRequest;
type WalReply = ClusterRangeWalReply;
type Wire = WireRangeOwnership;
type Coord = LiveClusterCoordinator;

pub(super) enum WalBase<'a> {
    Rows(&'a [ChangeRecord]),
    Verified(&'a RangeOwnership, BTreeMap<u64, blake3::Hash>),
}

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

impl Suffix {
    fn frame(&self, count: u64) -> Vec<u8> {
        let parts: Vec<_> = self.fragments.iter().rev().map(|b| b.as_slice()).collect();
        frame_change_record_fragments(
            count as u32,
            &parts,
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        )
    }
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
        let oldest = |min: usize| {
            self.ranges
                .iter()
                .filter(|(_, q)| q.len() > min)
                .filter_map(|(k, q)| Some((q.front()?.seq, k.clone())))
                .min_by_key(|(seq, _)| *seq)
        };
        let Some((_, key)) = oldest(MIN_PROTECTED_BATCHES_PER_RANGE).or_else(|| oldest(0)) else {
            return false;
        };
        let empty = if let Some(q) = self.ranges.get_mut(&key) {
            if let Some(old) = q.pop_front() {
                self.bytes = self.bytes.saturating_sub(old.bytes());
                self.total_batches = self.total_batches.saturating_sub(1);
            }
            q.is_empty()
        } else {
            false
        };
        if empty {
            self.ranges.remove(&key);
        }
        true
    }

    fn retain(&mut self, records: &[ChangeRecord], fragments: Arc<Vec<u8>>, from_replica: bool) {
        let (Some(last), true) = (
            records.last(),
            fragments.len() <= MAX_SUFFIX && records.len() as u64 <= MAX_RECORDS,
        ) else {
            return;
        };
        let Some(range) = last.range_id else { return };
        let seq = self.next_seq;
        self.next_seq = seq.wrapping_add(1);
        let ins = records
            .iter()
            .filter(|r| r.operation == ChangeOperation::Insert)
            .count() as u64;
        let has_delete = records
            .iter()
            .any(|r| r.operation == ChangeOperation::Delete);
        let batch = Batch {
            seq,
            collection: last.collection.clone(),
            range,
            epoch: last.ownership_epoch.unwrap_or_default(),
            term: last.term,
            last: last.lsn,
            records: records.len() as u64,
            inserts: ins,
            has_delete,
            tail: range_position_hash(last),
            fragments,
            from_replica,
        };
        self.bytes += batch.bytes();
        self.total_batches += 1;
        let key = (last.collection.clone(), range);
        self.ranges.entry(key).or_default().push_back(batch);
        while (self.bytes > CACHE_BYTES || self.total_batches > CACHE_BATCHES) && self.evict_one() {
        }
    }

    fn suffix(&self, req: &mut WalReq, missing: u64) -> Option<Suffix> {
        let mut suffix = Suffix::default();
        let (mut bytes, mut needed) = (0, missing);
        req.base_lsn = req.target_lsn;
        if needed == 0 {
            return Some(suffix);
        }
        for b in self
            .ranges
            .get(&(req.collection.clone(), req.range_id))?
            .iter()
            .rev()
        {
            if needed == 0 {
                break;
            }
            if b.last > req.target_lsn {
                continue;
            }
            bytes += b.fragments.len();
            if b.has_delete || bytes > MAX_SUFFIX || b.last != req.base_lsn {
                return None;
            }
            req.base_lsn = b.last.checked_sub(b.records)?;
            if req.target_lsn - req.base_lsn > MAX_RECORDS {
                return None;
            }
            needed = needed.checked_sub(b.inserts)?;
            if b.from_replica {
                suffix.predecessor_lsn = suffix.predecessor_lsn.max(b.last);
            } else if suffix.predecessor_lsn != 0 {
                return None;
            }
            suffix.fragments.push(Arc::clone(&b.fragments));
        }
        (needed == 0).then_some(suffix)
    }

    fn since(&self, req: &WalReq, from: u64, tail: &[u8]) -> Option<Suffix> {
        if req.target_lsn.checked_sub(from)? > MAX_RECORDS {
            return None;
        }
        let mut suffix = Suffix::default();
        let (mut bytes, mut next) = (0, req.target_lsn);
        for b in self
            .ranges
            .get(&(req.collection.clone(), req.range_id))?
            .iter()
            .rev()
        {
            if b.last > req.target_lsn {
                continue;
            }
            if b.last != next || b.term == 0 || b.term > req.term || b.epoch == 0 {
                return None;
            }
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
        } else if target_lsn.checked_sub(from_lsn)? > MAX_RECORDS {
            return None;
        }
        let mut out = Vec::new();
        let (mut bytes, mut next) = (0usize, target_lsn);
        for b in self
            .ranges
            .get(&(collection.to_owned(), range_id))?
            .iter()
            .rev()
        {
            if b.last > target_lsn {
                continue;
            }
            if b.last != next || b.from_replica || b.epoch != epoch || b.term != term {
                return None;
            }
            let count = u32::try_from(b.records).ok().filter(|&c| c > 0)?;
            bytes = bytes.saturating_add(b.fragments.len());
            next = b.last.checked_sub(b.records)?;
            if bytes > MAX_SUFFIX || next < from_lsn {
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

    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(Vec<(u32, Arc<Vec<u8>>)>, Option<[u8; 32]>), SiblingErr> {
        self.sibling_delta_for(&FetchSpec {
            collection,
            range_id,
            candidate: candidate_node_id,
            donor: donor_node_id,
            epoch,
            candidate_term: min_term,
            donor_term: max_term,
            from_lsn,
            through_lsn: target_lsn,
            expected_tail: None,
        })
    }

    fn sibling_delta_for(
        &self,
        s: &FetchSpec<'_>,
    ) -> Result<(Vec<(u32, Arc<Vec<u8>>)>, Option<[u8; 32]>), SiblingErr> {
        if s.donor_term < s.candidate_term || s.donor_term == 0 {
            return Err(s.term_err());
        } else if s.through_lsn == s.from_lsn {
            return Ok((Vec::new(), None));
        }
        let unavail = || s.unavailable();
        let missing = s.through_lsn.checked_sub(s.from_lsn).ok_or_else(unavail)?;
        if missing > MAX_RECORDS {
            return Err(SiblingErr::exceeds_limit(missing));
        }
        let key = (s.collection.to_owned(), s.range_id);
        let queue = self.ranges.get(&key).ok_or_else(unavail)?;
        let mut out = Vec::new();
        let (mut bytes, mut next, mut ceil_t) = (0usize, s.through_lsn, s.donor_term);
        let mut final_tail: Option<[u8; 32]> = None;

        for b in queue.iter().rev() {
            if b.last > s.through_lsn {
                continue;
            }
            let is_tip = final_tail.is_none();
            let min_t = if is_tip {
                s.donor_term
            } else {
                s.candidate_term
            };
            if b.last != next {
                return Err(unavail());
            } else if b.epoch == 0 || b.epoch != s.epoch {
                return Err(s.epoch_err(b.epoch));
            } else if b.term == 0
                || b.term < s.candidate_term
                || b.term > ceil_t
                || (is_tip && b.term != s.donor_term)
            {
                return Err(s.term_reg(b.term, min_t));
            }
            if is_tip {
                final_tail = Some(b.tail);
            }
            ceil_t = b.term;
            let count = u32::try_from(b.records)
                .ok()
                .filter(|&c| c > 0)
                .ok_or_else(unavail)?;
            let start_prev = b.last.checked_sub(b.records).ok_or_else(unavail)?;
            if start_prev < s.from_lsn {
                let (sc, sf) = slice_straddling_sibling_batch(b, s, b.term)?;
                if bytes.saturating_add(sf.len()) > MAX_SUFFIX {
                    return Err(unavail());
                }
                out.push((sc, Arc::new(sf)));
                out.reverse();
                return Ok((out, final_tail));
            }
            bytes = bytes.saturating_add(b.fragments.len());
            if bytes > MAX_SUFFIX {
                return Err(unavail());
            }
            out.push((count, Arc::clone(&b.fragments)));
            next = start_prev;
            if next == s.from_lsn {
                out.reverse();
                return Ok((out, final_tail));
            }
        }
        Err(unavail())
    }

    pub(super) fn frame_sibling_tail_delta(
        &self,
        plan: &SiblingTailFetchPlan,
    ) -> Result<Option<SiblingTailDelta>, SiblingErr> {
        let Some(s) = plan.fetch_spec() else {
            return Ok(None);
        };
        let (batches, tail_opt) = self.sibling_delta_for(&s)?;
        let tail = tail_opt.ok_or_else(|| s.unavailable())?;
        if let Some(exp) = s.expected_tail.filter(|&e| tail != e) {
            return Err(s.checksum_err(exp, tail));
        }
        let total: u64 = batches.iter().map(|(c, _)| u64::from(*c)).sum();
        if total == 0 || total != s.through_lsn.saturating_sub(s.from_lsn) {
            return Err(s.unavailable());
        }
        let record_count = u32::try_from(total).map_err(|_| SiblingErr::exceeds_limit(total))?;
        let parts: Vec<&[u8]> = batches.iter().map(|(_, f)| f.as_slice()).collect();
        let framed_wal = frame_change_record_fragments(
            record_count,
            &parts,
            DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD,
        );
        let payload_checksum_blake3 = *blake3::hash(&framed_wal).as_bytes();
        Ok(Some(SiblingTailDelta {
            collection: s.collection.to_owned(),
            range_id: s.range_id,
            donor_node_id: s.donor.to_owned(),
            ownership_epoch: s.epoch,
            from_lsn: s.from_lsn,
            through_lsn: s.through_lsn,
            record_count,
            framed_wal,
            payload_checksum_blake3,
            tail_hash_blake3: tail,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SiblingReplicaState {
    pub node_id: String,
    pub ownership_epoch: u64,
    pub applied_term: u64,
    pub applied_lsn: u64,
    pub gap_free: bool,
    pub tail_hash_blake3: Option<[u8; 32]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SiblingTailFetchPlan {
    UpToDate {
        collection: String,
        range_id: u64,
        candidate_node_id: String,
        ownership_epoch: u64,
        applied_term: u64,
        applied_lsn: u64,
    },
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SiblingTailFetchOutcome {
    pub candidate_node_id: String,
    pub donor_node_id: Option<String>,
    pub records_applied: usize,
    pub converged_term: u64,
    pub converged_lsn: u64,
    pub tail_hash_blake3: Option<[u8; 32]>,
}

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

struct FetchSpec<'a> {
    collection: &'a str,
    range_id: u64,
    candidate: &'a str,
    donor: &'a str,
    epoch: u64,
    candidate_term: u64,
    donor_term: u64,
    from_lsn: u64,
    through_lsn: u64,
    expected_tail: Option<[u8; 32]>,
}

impl SiblingTailFetchPlan {
    fn range_key(&self) -> (&str, u64, u64) {
        match self {
            Self::UpToDate {
                collection: c,
                range_id: r,
                ownership_epoch: e,
                ..
            }
            | Self::FetchRequired {
                collection: c,
                range_id: r,
                ownership_epoch: e,
                ..
            } => (c.as_str(), *r, *e),
        }
    }

    fn fetch_spec(&self) -> Option<FetchSpec<'_>> {
        let Self::FetchRequired {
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
        } = self
        else {
            return None;
        };
        Some(FetchSpec {
            collection,
            range_id: *range_id,
            candidate: candidate_node_id,
            donor: donor_node_id,
            epoch: *ownership_epoch,
            candidate_term: *candidate_term,
            donor_term: *donor_term,
            from_lsn: *from_lsn,
            through_lsn: *through_lsn,
            expected_tail: *expected_tail_hash_blake3,
        })
    }
}

impl FetchSpec<'_> {
    fn unavailable(&self) -> SiblingErr {
        self.unavailable_at(self.through_lsn)
    }
    fn unavailable_at(&self, target_lsn: u64) -> SiblingErr {
        SiblingErr::DonorDeltaUnavailable {
            donor_node_id: self.donor.to_owned(),
            collection: self.collection.to_owned(),
            range_id: self.range_id,
            from_lsn: self.from_lsn,
            target_lsn,
        }
    }
    fn term_err(&self) -> SiblingErr {
        self.term_reg(self.donor_term, self.candidate_term)
    }
    fn term_reg(&self, donor_term: u64, candidate_term: u64) -> SiblingErr {
        SiblingErr::term_regression(self.donor, donor_term, self.candidate, candidate_term)
    }
    fn epoch_err(&self, donor_epoch: u64) -> SiblingErr {
        SiblingErr::epoch_mismatch(self.candidate, self.epoch, self.donor, donor_epoch)
    }
    fn checksum_err(&self, expected: [u8; 32], actual: [u8; 32]) -> SiblingErr {
        SiblingErr::ChecksumMismatch {
            donor_node_id: self.donor.to_owned(),
            expected,
            actual,
        }
    }
    fn check_rec_authority(
        &self,
        r: &ChangeRecord,
        min_t: u64,
        max_t: u64,
    ) -> Result<(), SiblingErr> {
        if r.ownership_epoch != Some(self.epoch) {
            return Err(self.epoch_err(r.ownership_epoch.unwrap_or(0)));
        } else if r.term == 0 || r.term < min_t || r.term > max_t {
            return Err(self.term_reg(r.term, min_t));
        }
        Ok(())
    }
}

impl SiblingTailFetchError {
    fn input(reason: impl Into<String>) -> Self {
        Self::InvalidInput {
            reason: reason.into(),
        }
    }
    fn payload(reason: impl Into<String>) -> Self {
        Self::InvalidDeltaPayload {
            reason: reason.into(),
        }
    }
    fn term_regression(d: &str, donor_term: u64, c: &str, candidate_term: u64) -> Self {
        Self::TermRegression {
            donor_node_id: d.to_owned(),
            donor_term,
            candidate_node_id: c.to_owned(),
            candidate_term,
        }
    }
    fn epoch_mismatch(c: &str, candidate_epoch: u64, d: &str, donor_epoch: u64) -> Self {
        Self::EpochMismatch {
            candidate_node_id: c.to_owned(),
            candidate_epoch,
            donor_node_id: d.to_owned(),
            donor_epoch,
        }
    }
    fn exceeds_limit(missing_records: u64) -> Self {
        Self::TailDeltaExceedsLimit {
            missing_records,
            max_records: MAX_RECORDS,
        }
    }
}

impl std::fmt::Display for SiblingTailFetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use SiblingTailFetchError as E;
        match self {
            E::InvalidInput { reason } => write!(f, "invalid sibling tail-fetch input: {reason}"),
            E::InvalidDeltaPayload { reason } => write!(f, "invalid sibling WAL delta payload: {reason}"),
            E::ApplyFailed { reason } => write!(f, "failed to apply sibling WAL tail delta: {reason}"),
            E::CandidateNotReachable { candidate_node_id: c } => {
                write!(f, "promotion candidate {c:?} not in reachable replicas")
            }
            E::ReplicaHasGap { node_id: n, applied_lsn: l } => {
                write!(f, "surviving replica {n:?} reported non-gap-free WAL at LSN {l}")
            }
            E::TermRegression {
                donor_node_id: d,
                donor_term: dt,
                candidate_node_id: c,
                candidate_term: ct,
            } => write!(f, "term regression between donor {d:?} (term {dt}) and candidate {c:?} (term {ct})"),
            E::EpochMismatch {
                candidate_node_id: c,
                candidate_epoch: ce,
                donor_node_id: d,
                donor_epoch: de,
            } => write!(f, "ownership epoch mismatch: candidate {c:?} at epoch {ce}, donor {d:?} at epoch {de}"),
            E::ConflictingTailHash { term, lsn, node_a: a, node_b: b } => write!(
                f,
                "conflicting BLAKE3 tail hash at (term {term}, LSN {lsn}) between {a:?} and {b:?}"
            ),
            E::TailDeltaExceedsLimit { missing_records: m, max_records: max } => {
                write!(f, "missing sibling tail {m} records exceeds limit {max}")
            }
            E::DonorDeltaUnavailable {
                donor_node_id: d,
                collection: c,
                range_id: r,
                from_lsn: f0,
                target_lsn: t,
            } => write!(f, "donor {d:?} cannot supply contiguous WAL delta ({f0}..={t}] for {c:?} range {r}"),
            E::ChecksumMismatch { donor_node_id: d, .. } => {
                write!(f, "BLAKE3 checksum mismatch on sibling WAL delta from {d:?}")
            }
        }
    }
}

impl std::error::Error for SiblingTailFetchError {}

pub(crate) fn plan_sibling_tail_fetch(
    collection: &str,
    range_id: u64,
    candidate_node_id: &str,
    reachable_replicas: &[SiblingReplicaState],
) -> Result<SiblingTailFetchPlan, SiblingErr> {
    fn bad(reason: impl Into<String>) -> SiblingErr {
        SiblingErr::input(reason)
    }
    let not_reachable = || SiblingErr::CandidateNotReachable {
        candidate_node_id: candidate_node_id.to_owned(),
    };
    if collection.trim().is_empty() {
        return Err(bad("collection must not be empty"));
    } else if candidate_node_id.trim().is_empty() {
        return Err(bad("candidate_node_id must not be empty"));
    } else if reachable_replicas.is_empty() {
        return Err(not_reachable());
    }

    let (mut seen_nodes, mut seen_hashes) = (BTreeSet::new(), BTreeMap::<_, (&str, _)>::new());
    for r in reachable_replicas {
        let id = r.node_id.as_str();
        let (t, l) = (r.applied_term, r.applied_lsn);
        if id.trim().is_empty() {
            return Err(bad("reachable replica node_id must not be empty"));
        } else if !seen_nodes.insert(id) {
            return Err(bad(format!("duplicate reachable replica {id:?}")));
        } else if r.ownership_epoch == 0 {
            return Err(bad(format!("replica {id:?} reported zero ownership_epoch")));
        } else if l > 0 && t == 0 {
            return Err(bad(format!(
                "replica {id:?} reported applied_lsn {l} with zero applied_term"
            )));
        } else if !r.gap_free {
            return Err(SiblingErr::ReplicaHasGap {
                node_id: r.node_id.clone(),
                applied_lsn: l,
            });
        }
        if let Some(hash) = r.tail_hash_blake3 {
            if let Some(&(first, fh)) = seen_hashes.get(&(t, l)) {
                if fh != hash {
                    return Err(SiblingErr::ConflictingTailHash {
                        term: t,
                        lsn: l,
                        node_a: first.to_owned(),
                        node_b: r.node_id.clone(),
                    });
                }
            } else {
                seen_hashes.insert((t, l), (id, hash));
            }
        }
    }

    let cid = candidate_node_id;
    let cand = reachable_replicas
        .iter()
        .find(|r| r.node_id == cid)
        .ok_or_else(not_reachable)?;
    let rank = |r: &SiblingReplicaState| (r.applied_term, r.applied_lsn, r.node_id == cid);
    let donor = reachable_replicas
        .iter()
        .max_by(|l, r| {
            rank(l)
                .cmp(&rank(r))
                .then_with(|| r.node_id.cmp(&l.node_id))
        })
        .expect("invariant: reachable_replicas is non-empty");
    let (ce, ct, cl) = (cand.ownership_epoch, cand.applied_term, cand.applied_lsn);
    let (de, dt, dl) = (donor.ownership_epoch, donor.applied_term, donor.applied_lsn);
    let did = donor.node_id.as_str();

    if de != ce {
        return Err(SiblingErr::epoch_mismatch(cid, ce, did, de));
    }
    if did == cid || (ct == dt && cl == dl) {
        assert_eq!(
            (ct, cl),
            (dt, dl),
            "invariant: UpToDate candidate matches highest surviving sibling"
        );
        return Ok(SiblingTailFetchPlan::UpToDate {
            collection: collection.to_owned(),
            range_id,
            candidate_node_id: cid.to_owned(),
            ownership_epoch: ce,
            applied_term: ct,
            applied_lsn: cl,
        });
    }
    if dt < ct || cl >= dl {
        return Err(SiblingErr::term_regression(did, dt, cid, ct));
    }
    let missing = dl - cl;
    if missing > MAX_RECORDS {
        return Err(SiblingErr::exceeds_limit(missing));
    }
    Ok(SiblingTailFetchPlan::FetchRequired {
        collection: collection.to_owned(),
        range_id,
        candidate_node_id: cid.to_owned(),
        donor_node_id: did.to_owned(),
        ownership_epoch: ce,
        candidate_term: ct,
        donor_term: dt,
        from_lsn: cl,
        through_lsn: dl,
        expected_tail_hash_blake3: donor.tail_hash_blake3,
    })
}

fn record_matches_range_collection(rec: &ChangeRecord, col: &str, rid: u64) -> bool {
    rec.range_id == Some(rid)
        && (rec.collection == col
            || rec
                .op_dedup_payload()
                .is_some_and(|(t, r, _)| t == col && r == rid))
}

fn validate_sibling_record_shape(r: &ChangeRecord) -> Result<(), SiblingErr> {
    if r.old_key.is_some() || r.publication.is_some() || r.entity_kind == RANGE_METRICS_KIND {
        return Err(SiblingErr::payload(format!(
            "unsupported sibling delta record metadata at LSN {}",
            r.lsn
        )));
    }
    let ok = match r.operation {
        ChangeOperation::Insert | ChangeOperation::Update => {
            r.entity_bytes.is_some() && r.refresh_records.is_none()
        }
        ChangeOperation::Delete => r.entity_bytes.is_none() && r.refresh_records.is_none(),
        ChangeOperation::Transaction => r.refresh_records.is_some(),
        _ => false,
    };
    if !ok {
        return Err(SiblingErr::payload(format!(
            "invalid sibling delta operation {:?} payload at LSN {}",
            r.operation, r.lsn
        )));
    }
    Ok(())
}

fn slice_straddling_sibling_batch(
    b: &Batch,
    s: &FetchSpec<'_>,
    expected_term: u64,
) -> Result<(u32, Vec<u8>), SiblingErr> {
    let unavail = || s.unavailable_at(b.last);
    if b.fragments.len() > MAX_SUFFIX {
        return Err(unavail());
    }
    let count = u32::try_from(b.records).map_err(|_| unavail())?;
    let start_prev = b.last.checked_sub(b.records).ok_or_else(unavail)?;
    let framed = frame_change_record_fragments(count, &[b.fragments.as_slice()], usize::MAX);
    let recs = decode_change_batch_binary(&framed).map_err(|r| {
        SiblingErr::payload(format!("failed to decode straddling sibling batch: {r}"))
    })?;
    if u64::try_from(recs.len()).ok() != Some(b.records) {
        return Err(unavail());
    }
    for (off, rec) in recs.iter().enumerate() {
        let exp = u64::try_from(off)
            .ok()
            .and_then(|o| start_prev.checked_add(o)?.checked_add(1))
            .ok_or_else(unavail)?;
        if rec.lsn != exp || !record_matches_range_collection(rec, s.collection, s.range_id) {
            return Err(unavail());
        }
        s.check_rec_authority(rec, s.candidate_term, expected_term)?;
    }
    let skip = s
        .from_lsn
        .checked_sub(start_prev)
        .and_then(|v| usize::try_from(v).ok())
        .filter(|&k| k > 0 && k < recs.len())
        .ok_or_else(unavail)?;
    let suffix = &recs[skip..];
    let sc = u32::try_from(suffix.len()).map_err(|_| unavail())?;
    Ok((sc, encode_change_record_fragments(suffix)))
}

fn validate_sibling_rdcb_envelope(wal: &[u8], expected: u64) -> Result<(), SiblingErr> {
    fn bad(reason: impl Into<String>) -> SiblingErr {
        SiblingErr::payload(reason)
    }
    let max_len = MAX_SUFFIX + 14;
    if wal.len() > max_len {
        return Err(bad(format!(
            "framed sibling delta size {} exceeds limit {max_len}",
            wal.len()
        )));
    }
    let u32_at = |r: std::ops::Range<usize>| {
        wal.get(r)
            .and_then(|s| <[u8; 4]>::try_from(s).ok())
            .map(u32::from_le_bytes)
    };
    let count = u32_at(6..10)
        .map(u64::from)
        .ok_or_else(|| bad("framed sibling delta shorter than 10-byte RDCB header"))?;
    if count != expected {
        return Err(bad(format!(
            "RDCB header record count {count} != expected {expected}"
        )));
    }
    if wal[5] != 0 {
        let raw = u32_at(10..14)
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
            .ok_or_else(|| bad("compressed sibling delta missing uncompressed length"))?;
        if raw > MAX_SUFFIX {
            return Err(bad(format!(
                "compressed sibling delta claims {raw} bytes (> {MAX_SUFFIX})"
            )));
        }
    }
    Ok(())
}

pub(crate) fn decode_and_verify_sibling_tail_delta(
    plan: &SiblingTailFetchPlan,
    d: &SiblingTailDelta,
) -> Result<Vec<ChangeRecord>, SiblingErr> {
    fn bad(reason: impl Into<String>) -> SiblingErr {
        SiblingErr::payload(reason)
    }
    let s = plan
        .fetch_spec()
        .ok_or_else(|| bad("unexpected sibling delta for up-to-date plan"))?;
    let (fl, tl) = (s.from_lsn, s.through_lsn);
    let mismatch = d.donor_node_id != s.donor
        || d.collection != s.collection
        || d.range_id != s.range_id
        || d.from_lsn != fl
        || d.through_lsn != tl;
    if s.donor_term < s.candidate_term || s.donor_term == 0 {
        return Err(s.term_err());
    } else if mismatch {
        return Err(bad(
            "sibling delta envelope does not match planned range or LSN window",
        ));
    } else if d.ownership_epoch != s.epoch {
        return Err(s.epoch_err(d.ownership_epoch));
    }
    let n = tl
        .checked_sub(fl)
        .filter(|&n| n > 0)
        .ok_or_else(|| bad(format!("invalid sibling delta LSN span ({fl}..={tl}]")))?;
    let cs = *blake3::hash(&d.framed_wal).as_bytes();
    let rc = d.record_count;
    if n > MAX_RECORDS {
        return Err(SiblingErr::exceeds_limit(n));
    } else if u64::from(rc) != n {
        return Err(bad(format!(
            "sibling delta record_count {rc} != expected {n}"
        )));
    } else if cs != d.payload_checksum_blake3 {
        return Err(s.checksum_err(d.payload_checksum_blake3, cs));
    }
    validate_sibling_rdcb_envelope(&d.framed_wal, n)?;
    let recs = decode_change_batch_binary(&d.framed_wal)
        .map_err(|r| bad(format!("RDCB decode failed: {r}")))?;
    let rlen = recs.len();
    if u64::try_from(rlen).ok() != Some(n) {
        return Err(bad(format!(
            "decoded {rlen} sibling delta records, expected {n}"
        )));
    }

    let mut prev_t = s.candidate_term;
    for (off, rec) in recs.iter().enumerate() {
        let off = u64::try_from(off).map_err(|_| bad("record offset overflow"))?;
        let exp = fl
            .checked_add(off)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| bad("expected LSN overflow"))?;
        let rl = rec.lsn;
        if rl != exp {
            return Err(bad(format!(
                "non-contiguous sibling delta LSN: expected {exp}, got {rl}"
            )));
        } else if !record_matches_range_collection(rec, s.collection, s.range_id) {
            let (rc, rr) = (&rec.collection, rec.range_id);
            return Err(bad(format!(
                "sibling delta record at LSN {rl} targeted collection {rc:?} range {rr:?}"
            )));
        }
        s.check_rec_authority(rec, prev_t, s.donor_term)?;
        prev_t = rec.term;
        validate_sibling_record_shape(rec)?;
    }

    let last = recs
        .last()
        .expect("invariant: expected_count > 0 guarantees non-empty records");
    let tail = range_position_hash(last);
    if last.term != s.donor_term {
        return Err(s.term_reg(last.term, s.donor_term));
    } else if tail != d.tail_hash_blake3 {
        return Err(s.checksum_err(d.tail_hash_blake3, tail));
    } else if let Some(exp) = s.expected_tail.filter(|&e| tail != e) {
        return Err(s.checksum_err(exp, tail));
    }
    Ok(recs)
}

fn apply_sibling_tail_delta_with_records(
    plan: &SiblingTailFetchPlan,
    delta: Option<&SiblingTailDelta>,
    db: &RedDB,
    applier: &LogicalChangeApplier,
) -> Result<(SiblingTailFetchOutcome, Vec<ChangeRecord>), SiblingErr> {
    let (cur_lsn, cur_term) = (applier.last_applied_lsn(), applier.last_applied_term());
    let (cand, donor, applied, term, lsn, tail, recs) = match plan {
        SiblingTailFetchPlan::UpToDate {
            candidate_node_id,
            applied_term,
            applied_lsn,
            ..
        } => {
            if delta.is_some() {
                return Err(SiblingErr::payload(
                    "up-to-date sibling tail plan does not accept a delta",
                ));
            } else if cur_lsn != *applied_lsn {
                return Err(SiblingErr::input(format!(
                    "candidate applier LSN {cur_lsn} != planned LSN {applied_lsn}"
                )));
            }
            (
                candidate_node_id.clone(),
                None,
                0,
                *applied_term,
                *applied_lsn,
                None,
                Vec::new(),
            )
        }
        SiblingTailFetchPlan::FetchRequired { .. } => {
            let s = plan.fetch_spec().expect("FetchRequired");
            let delta = delta.ok_or_else(|| s.unavailable())?;
            if cur_lsn != s.from_lsn {
                return Err(SiblingErr::input(format!(
                    "candidate applier LSN {cur_lsn} != planned from_lsn {}",
                    s.from_lsn
                )));
            } else if cur_term > s.donor_term {
                return Err(s.term_reg(s.donor_term, cur_term));
            }
            let recs = decode_and_verify_sibling_tail_delta(plan, delta)?;
            let auth = RangeAuthority {
                range_id: s.range_id,
                min_term: s.candidate_term.max(cur_term),
                min_ownership_epoch: s.epoch,
            };
            let applied = applier.apply_range_batch(db, &recs, &auth).map_err(|e| {
                SiblingErr::ApplyFailed {
                    reason: e.to_string(),
                }
            })?;
            assert_eq!(
                applier.last_applied_lsn(),
                s.through_lsn,
                "invariant: candidate applier must reach donor LSN before promotion"
            );
            assert_eq!(
                applier.last_applied_term(),
                s.donor_term,
                "invariant: candidate applier must reach donor term before promotion"
            );
            (
                s.candidate.to_owned(),
                Some(s.donor.to_owned()),
                applied,
                s.donor_term,
                s.through_lsn,
                Some(delta.tail_hash_blake3),
                recs,
            )
        }
    };
    let out = SiblingTailFetchOutcome {
        candidate_node_id: cand,
        donor_node_id: donor,
        records_applied: applied,
        converged_term: term,
        converged_lsn: lsn,
        tail_hash_blake3: tail,
    };
    Ok((out, recs))
}

pub(crate) fn apply_sibling_tail_delta(
    plan: &SiblingTailFetchPlan,
    delta: Option<&SiblingTailDelta>,
    candidate_db: &RedDB,
    candidate_applier: &LogicalChangeApplier,
) -> Result<SiblingTailFetchOutcome, SiblingErr> {
    apply_sibling_tail_delta_with_records(plan, delta, candidate_db, candidate_applier)
        .map(|(outcome, _)| outcome)
}

pub(super) fn fetch_and_apply_sibling_tail(
    plan: &SiblingTailFetchPlan,
    donor_wal: &RecoveryWal,
    candidate_db: &RedDB,
    candidate_applier: &LogicalChangeApplier,
) -> Result<SiblingTailFetchOutcome, SiblingErr> {
    let delta = donor_wal.frame_sibling_tail_delta(plan)?;
    apply_sibling_tail_delta(plan, delta.as_ref(), candidate_db, candidate_applier)
}

fn entity_kind_matches_data(entity: &UnifiedEntity) -> bool {
    matches!(
        (&entity.kind, &entity.data),
        (EntityKind::TableRow { .. }, EntityData::Row(_))
            | (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(_))
            | (EntityKind::Vector { .. }, EntityData::Vector(_))
            | (EntityKind::GraphNode(_), EntityData::Node(_))
            | (EntityKind::GraphEdge(_), EntityData::Edge(_))
            | (EntityKind::QueueMessage { .. }, EntityData::QueueMessage(_))
    )
}

fn plain_entity_core(entity: &UnifiedEntity, collection: &str) -> bool {
    entity.kind.collection() == collection
        && entity_kind_matches_data(entity)
        && entity.xmax == 0
        && entity.branch_version().is_none()
        && !matches!(&entity.data, EntityData::TimeSeries(p) if p.tags.contains_key("__reddb_kind"))
}

fn plain_entity(entity: &UnifiedEntity, collection: &str) -> bool {
    entity.logical_id() == entity.id && plain_entity_core(entity, collection)
}

fn plain_row(row: &ChangeRecord, version: u32) -> Option<UnifiedEntity> {
    let entity = UnifiedStore::deserialize_entity(row.entity_bytes.as_deref()?, version).ok()?;
    (entity.id.raw() == row.entity_id
        && plain_entity(&entity, &row.collection)
        && !matches!(&entity.data, EntityData::TimeSeries(p) if p.series_id.is_some()))
    .then_some(entity)
}

fn meaningful_metadata(value: &Option<ChangeRecordJsonValue>) -> Option<&ChangeRecordJsonValue> {
    value
        .as_ref()
        .filter(|v| !matches!(v, ChangeRecordJsonValue::Object(fields) if fields.is_empty()))
}

fn digests(
    rt: &RedDBRuntime,
    rows: &[ChangeRecord],
    ins: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let ver = rt.db().store().format_version();
    digest_entities(
        rt,
        rows.iter().map(|r| Some((plain_row(r, ver)?, &r.metadata))),
        ins,
    )
}

fn digest_entities<M: std::borrow::Borrow<Option<ChangeRecordJsonValue>>>(
    rt: &RedDBRuntime,
    rows: impl Iterator<Item = Option<(UnifiedEntity, M)>>,
    ins: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let (mut sorted, mut bytes) = (BTreeMap::new(), Vec::new());
    for row in rows {
        let (entity, meta) = row?;
        let id = entity.id.raw();
        let hash = row_hash(rt, entity, meta.borrow(), &mut bytes)?;
        if sorted.insert(id, hash).is_some() {
            return None;
        }
    }
    fold_hashes(sorted, ins)
}

fn row_hash(
    rt: &RedDBRuntime,
    mut e: UnifiedEntity,
    meta: &Option<ChangeRecordJsonValue>,
    bytes: &mut Vec<u8>,
) -> Option<blake3::Hash> {
    let mgr = rt.snapshot_manager();
    if mgr.is_active(e.xmin)
        || mgr.is_aborted(e.xmin)
        || matches!(&e.data, EntityData::TimeSeries(p) if p.series_id.is_some())
    {
        return None;
    }
    e.set_xmin(0);
    e.sequence_id = 0;
    let mut hash = blake3::Hasher::new();
    bytes.clear();
    UnifiedStore::write_entity_binary(bytes, &e, reddb_file::STORE_VERSION_CURRENT);
    hash.update(&(bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
    bytes.clear();
    serde_json::to_writer(&mut *bytes, &meaningful_metadata(meta)).ok()?;
    hash.update(bytes);
    Some(hash.finalize())
}

fn fold_hashes(
    sorted: BTreeMap<u64, blake3::Hash>,
    ins: &BTreeSet<u64>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    if !ins.iter().all(|id| sorted.contains_key(id)) {
        return None;
    }
    let (mut base, mut target) = (blake3::Hasher::new(), blake3::Hasher::new());
    for (id, hash) in sorted {
        if !ins.contains(&id) {
            base.update(hash.as_bytes());
        }
        target.update(hash.as_bytes());
    }
    Some((
        base.finalize().as_bytes().to_vec(),
        target.finalize().as_bytes().to_vec(),
    ))
}

fn decode_suffix(req: &WalReq) -> Option<(Vec<ChangeRecord>, BTreeSet<u64>)> {
    let (rows, ids) = checked_suffix(req, 0)?;
    rows.iter()
        .all(|r| r.term == req.term)
        .then_some((rows, ids))
}

fn owner_suffix(
    req: &mut WalReq,
    snap: &[ChangeRecord],
    pred: u64,
    ver: u32,
) -> Option<BTreeSet<u64>> {
    let checked = checked_suffix(req, pred)?;
    finish_owner_suffix(req, snap, pred, ver, checked)
}

fn finish_owner_suffix(
    req: &mut WalReq,
    snapshot: &[ChangeRecord],
    predecessor_lsn: u64,
    version: u32,
    (mut rows, ids): (Vec<ChangeRecord>, BTreeSet<u64>),
) -> Option<BTreeSet<u64>> {
    if predecessor_lsn == 0 && rows.iter().all(|r| r.term == req.term) {
        return Some(ids);
    }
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

fn decode_checked_wal_suffix(req: &WalReq) -> Option<Vec<ChangeRecord>> {
    let count = req.target_lsn.checked_sub(req.base_lsn)?;
    if count > MAX_RECORDS || validate_sibling_rdcb_envelope(&req.wal, count).is_err() {
        return None;
    }
    #[cfg(test)]
    tests::SUFFIX_DECODES.with(|c| c.set(c.get() + 1));
    let rows = decode_change_batch_binary(&req.wal).ok()?;
    (rows.len() as u64 == count).then_some(rows)
}

fn suffix_record_header_ok(req: &WalReq, offset: usize, r: &ChangeRecord) -> bool {
    r.collection == req.collection
        && r.range_id == Some(req.range_id)
        && r.lsn == req.base_lsn + offset as u64 + 1
        && r.old_key.is_none()
        && r.publication.is_none()
        && r.refresh_records.is_none()
        && r.entity_kind != RANGE_METRICS_KIND
}

fn checked_suffix(req: &WalReq, pred: u64) -> Option<(Vec<ChangeRecord>, BTreeSet<u64>)> {
    let rows = decode_checked_wal_suffix(req)?;
    let mut inserted = BTreeSet::new();
    for (offset, r) in rows.iter().enumerate() {
        let expected_epoch = if r.lsn <= pred {
            req.ownership_epoch.checked_sub(1).filter(|&e| e > 0)?
        } else {
            req.ownership_epoch
        };
        if !suffix_record_header_ok(req, offset, r)
            || r.ownership_epoch != Some(expected_epoch)
            || r.entity_bytes.is_none()
        {
            return None;
        }
        match r.operation {
            ChangeOperation::Insert if inserted.insert(r.entity_id) => (),
            ChangeOperation::Update if inserted.contains(&r.entity_id) => (),
            _ => return None,
        }
    }
    Some((rows, inserted))
}

fn decode_position_suffix(req: &WalReq) -> Option<Vec<ChangeRecord>> {
    let rows = decode_checked_wal_suffix(req)?;
    for (offset, r) in rows.iter().enumerate() {
        if !suffix_record_header_ok(req, offset, r)
            || r.ownership_epoch != Some(req.ownership_epoch)
            || r.term != req.term
            || r.entity_id == 0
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

fn wal_request(w: &Wire, term: u64, target_lsn: u64, by_position: bool) -> WalReq {
    WalReq {
        collection: w.collection.clone(),
        range_id: w.range_id,
        term,
        ownership_epoch: w.ownership_epoch,
        owner_id: w.owner_id.clone(),
        slot_start: w.slot_start.into(),
        slot_end: w.slot_end.into(),
        target_lsn,
        by_position,
        ..Default::default()
    }
}

fn range_authority(req: &WalReq) -> RangeAuthority {
    RangeAuthority {
        range_id: req.range_id,
        min_term: req.term,
        min_ownership_epoch: req.ownership_epoch,
    }
}

fn sync_aux_records(runtime: &RedDBRuntime, records: &[ChangeRecord]) {
    for rec in records {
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

fn entity_slot_in_bounds(
    e: &UnifiedEntity,
    shard: &str,
    b: Option<u64>,
    r: std::ops::Range<u16>,
) -> bool {
    extract_entity_shard_key_for_collection(e, shard, b)
        .is_some_and(|k| r.contains(&hash_shard_key_to_slot(&k).value()))
}

impl LiveClusterCoordinator {
    pub(super) fn retain_displaced_base(&self, wire: &WireRangeOwnership) -> bool {
        let (col, rid, rf) = (
            &wire.collection,
            wire.range_id,
            usize::from(wire.replication_factor),
        );
        if wire.hot_mirror_replicas.len() + 2 != rf
            || self
                .runtime
                .get()
                .is_none_or(|r| r.db().options().data_path.is_none())
        {
            return false;
        }
        {
            let admitted = self.peers.read();
            let non_w = admitted.values().filter(|p| !p.is_witness).count();
            if non_w != rf
                || self
                    .config
                    .peers
                    .iter()
                    .any(|p| !p.is_witness && !admitted.contains_key(&p.node_id))
            {
                return false;
            }
        }
        let Ok(cid) = CollectionId::new(col) else {
            return false;
        };
        let cat = self.catalog.read();
        let Some(range) = cat.range(&cid, RangeId::new(rid)) else {
            return false;
        };
        if range.role_of(&self.local_identity) != RangeRole::NoCopy
            || !range.compressed_archive_replicas().is_empty()
            || WireRangeOwnership::from_range(range) != *wire
        {
            return false;
        }
        if !self.range_install_incomplete(col, rid) {
            let mut state = RangeMirrorState::new();
            state.resume_epoch = Some(wire.ownership_epoch);
            state.snapshot = SnapshotInstall::NeedsReset;
            self.snapshot_installs
                .begin(None, col, rid, wire.slot_end)
                .expect("in-memory fence does not write a file");
            self.range_mirrors
                .lock()
                .entry((col.clone(), rid))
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
        let bad_op = rows.iter().any(|r| {
            !matches!(
                r.operation,
                ChangeOperation::Insert | ChangeOperation::Update | ChangeOperation::Delete
            )
        });
        let total: usize = rows
            .iter()
            .map(|r| r.entity_bytes.as_ref().map_or(0, Vec::len))
            .sum();
        if rows.len() as u64 > MAX_RECORDS || bad_op || total > MAX_SUFFIX {
            return;
        }
        self.recovery_wal
            .lock()
            .retain(rows, Arc::new(encode_change_record_fragments(rows)), true);
    }

    pub(super) fn encode_for_mirrors(
        &self,
        recs: &[ChangeRecord],
        new_recs: usize,
    ) -> Arc<Vec<u8>> {
        let fragments = Arc::new(encode_change_record_fragments(recs));
        let fresh = &recs[recs.len() - new_recs..];
        let retained = if new_recs == recs.len() {
            Arc::clone(&fragments)
        } else {
            Arc::new(encode_change_record_fragments(fresh))
        };
        self.recovery_wal.lock().retain(fresh, retained, false);
        fragments
    }

    async fn send_wal_rpc(&self, addr: &str, req: WalReq, timeout: Duration) -> Option<WalReply> {
        self.supervisor
            .send_recover_range_wal_rpc(addr, req, timeout)
            .await
            .ok()
    }

    fn can_send_wal(&self, req: &WalReq, term: u64) -> bool {
        req.encoded_len() <= crate::transport::grpc_max_message_bytes()
            && self.supervisor.has_valid_cluster_lease()
            && self.supervisor.current_term() == term
    }

    pub(super) async fn try_range_wal(
        &self,
        wire: &WireRangeOwnership,
        addr: &str,
        term: u64,
        target_lsn: u64,
        snapshot: WalBase<'_>,
    ) -> Option<u64> {
        let mut req = wal_request(wire, term, target_lsn, false);
        let timeout = if self.paged_proof(&wire.collection) {
            BACKFILL_TIMEOUT
        } else {
            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS)
        };
        let probe = self.send_wal_rpc(addr, req.clone(), timeout).await?;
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
        req.wal = suffix.frame(target_lsn - req.base_lsn);
        let (ids, (base, expected)) = match snapshot {
            WalBase::Rows(rows) => {
                let rt = self.runtime_ref().ok()?;
                let ver = rt.db().store().format_version();
                let ids = owner_suffix(&mut req, rows, suffix.predecessor_lsn, ver)?;
                let d = digests(rt, rows, &ids)?;
                (ids, d)
            }
            WalBase::Verified(range, hashes) => {
                let ids = self.prove_position_suffix(range, &mut req, suffix.predecessor_lsn)?;
                let d = fold_hashes(hashes, &ids)?;
                (ids, d)
            }
        };
        if ids.len() as u64 != missing || base != probe.digest {
            tracing::debug!(target: "reddb::cluster", range_id = req.range_id, missing, "mirror WAL base mismatch");
            return None;
        }
        req.base_digest = probe.digest;
        req.target_digest = expected.clone();
        let cid = CollectionId::new(&wire.collection).ok()?;
        let owns = self
            .catalog
            .read()
            .range(&cid, RangeId::new(wire.range_id))
            .is_some_and(|r| {
                r.owner() == &self.local_identity && WireRangeOwnership::from_range(r) == *wire
            });
        if !owns || !self.can_send_wal(&req, term) {
            return None;
        }
        let reply = self.send_wal_rpc(addr, req, timeout).await?;
        (reply.applied && reply.digest == expected && reply.rows == count).then_some(missing)
    }

    pub(super) async fn try_range_position(
        &self,
        range: &RangeOwnership,
        addr: &str,
        term: u64,
    ) -> Option<(u64, u64)> {
        let wire = WireRangeOwnership::from_range(range);
        let (col, rid) = (&wire.collection, wire.range_id);
        let lsn = self.local_range_applied_lsn(col, rid);
        let mut req = wal_request(&wire, term, lsn, true);
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let probe = self.send_wal_rpc(addr, req.clone(), timeout).await?;
        if probe.applied || probe.position_lsn == 0 || probe.position_hash.len() != 32 {
            return None;
        }
        let suffix = {
            let lock = self.range_write_lock(col, rid);
            let _guard = position_guard(&lock);
            if self
                .catalog
                .read()
                .range(range.collection(), range.range_id())
                != Some(range)
                || self.range_install_incomplete(col, rid)
            {
                return None;
            }
            req.target_lsn = self.local_range_applied_lsn(col, rid);
            self.recovery_wal
                .lock()
                .since(&req, probe.position_lsn, &probe.position_hash)?
        };
        req.base_lsn = probe.position_lsn;
        req.base_digest = probe.position_hash;
        let sent = req.target_lsn - req.base_lsn;
        if sent > 0 {
            req.wal = suffix.frame(sent);
            if suffix.reissue {
                self.prove_position_suffix(range, &mut req, suffix.predecessor_lsn)?;
            }
        }
        if !self.can_send_wal(&req, term) {
            return None;
        }
        let target = req.target_lsn;
        let reply = self
            .send_wal_rpc(
                addr,
                req,
                if sent > 0 {
                    MIRROR_DELIVERY_TIMEOUT
                } else {
                    timeout
                },
            )
            .await?;
        (reply.applied && reply.rows == sent).then_some((sent, target))
    }

    fn prove_position_suffix(
        &self,
        range: &RangeOwnership,
        req: &mut WalReq,
        pred: u64,
    ) -> Option<BTreeSet<u64>> {
        let (rows, ids) = checked_suffix(req, pred)?;
        let rt = self.runtime_ref().ok()?;
        let mgr = rt.snapshot_manager();
        let store = rt.db().store();
        let (col, rid) = (&req.collection, req.range_id);
        let coll = store.get_collection(col)?;
        let lock = self.range_write_lock(col, rid);
        let guard = position_guard(&lock);
        let cat = self.catalog.read();
        if cat.range(range.collection(), range.range_id()) != Some(range)
            || range.owner() != &self.local_identity
            || self.local_range_applied_lsn(col, rid) != req.target_lsn
            || self.range_install_incomplete(col, rid)
        {
            return None;
        }
        let ver = store.format_version();
        let mut images = Vec::with_capacity(ids.len());
        let mut series_tags: Option<HashMap<u64, HashMap<String, String>>> = None;
        for &id in &ids {
            let mut e = coll.try_get(EntityId::new(id), usize::MAX).ok()??;
            if e.id.raw() != id
                || !plain_entity(&e, col)
                || mgr.is_active(e.xmin)
                || mgr.is_aborted(e.xmin)
            {
                return None;
            }
            if let EntityData::TimeSeries(pt) = &mut e.data {
                if let Some(sid) = pt.series_id.take() {
                    if pt.tags.is_empty() {
                        let map = match &series_tags {
                            Some(m) => m,
                            None => series_tags.insert(
                                crate::runtime::load_timeseries_series_tags_map(&store, col)
                                    .ok()?,
                            ),
                        };
                        pt.tags = map.get(&sid)?.clone();
                    }
                }
            }
            let (entity_kind, bytes) = snapshot_entity(&e, ver);
            images.push(ChangeRecord {
                term: req.term,
                ownership_epoch: Some(req.ownership_epoch),
                range_id: Some(rid),
                collection: col.clone(),
                entity_id: id,
                entity_kind,
                entity_bytes: Some(bytes),
                metadata: Self::snapshot_metadata(&coll, e.id).ok()?,
                operation: ChangeOperation::Insert,
                ..Default::default()
            });
        }
        drop(cat);
        drop(guard);
        finish_owner_suffix(req, &images, pred, ver, (rows, ids))
    }

    fn validate_position_rows(
        &self,
        store: &UnifiedStore,
        wire: &Wire,
        recs: &[ChangeRecord],
    ) -> Option<()> {
        let col = &wire.collection;
        let shard = self.shard_column_for(col);
        let bucket = self.time_bucket_ns_for(col);
        let ver = store.format_version();
        let in_bounds = |e: &UnifiedEntity| {
            entity_slot_in_bounds(e, &shard, bucket, wire.slot_start..wire.slot_end)
        };
        let get = |id| store.try_get(col, id, usize::MAX).ok();
        let mut seen = HashSet::new();
        for r in recs {
            match r.operation {
                ChangeOperation::Insert => {
                    let e = plain_row(r, ver)?;
                    if !in_bounds(&e) || !seen.insert(r.entity_id) || get(e.id)?.is_some() {
                        return None;
                    }
                }
                ChangeOperation::Update => {
                    let e =
                        UnifiedStore::deserialize_entity(r.entity_bytes.as_deref()?, ver).ok()?;
                    if e.id.raw() != r.entity_id
                        || !plain_entity_core(&e, col)
                        || matches!(&e.data, EntityData::TimeSeries(p) if p.series_id.is_some())
                        || !in_bounds(&e)
                    {
                        return None;
                    }
                    if e.logical_id() != e.id {
                        if !matches!(&e.kind, EntityKind::TableRow { .. }) || get(e.id)?.is_some() {
                            return None;
                        }
                        let mut cross = false;
                        store
                            .try_for_each_table_row_version(col, e.logical_id(), |p| {
                                let ok = p.branch_version().is_none() && in_bounds(p);
                                cross |= !ok;
                                ok
                            })
                            .ok()?;
                        if cross {
                            return None;
                        }
                    }
                    seen.insert(r.entity_id);
                }
                ChangeOperation::Delete => {
                    if !seen.contains(&r.entity_id) {
                        if let Some(ex) = get(EntityId::new(r.entity_id))? {
                            if ex.branch_version().is_some() || !in_bounds(&ex) {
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

    fn fresh_range_rows(
        &self,
        store: &UnifiedStore,
        wire: &Wire,
        recs: &[ChangeRecord],
    ) -> Option<()> {
        let col = &wire.collection;
        let shard = self.shard_column_for(col);
        let bucket = self.time_bucket_ns_for(col);
        let ver = store.format_version();
        let bounds = wire.slot_start..wire.slot_end;
        for r in recs {
            let e = plain_row(r, ver)?;
            if r.operation == ChangeOperation::Update {
                let mut exists = false;
                store
                    .try_for_each_table_row_version(col, e.id, |_| {
                        exists = true;
                        false
                    })
                    .ok()?;
                if exists {
                    return None;
                }
            }
            if !entity_slot_in_bounds(&e, &shard, bucket, bounds.clone())
                || store.try_get(col, e.id, usize::MAX).ok()?.is_some()
            {
                return None;
            }
        }
        Some(())
    }

    fn begin_mirror_apply(
        &self,
        req: &WalReq,
        wire: &Wire,
        path: &Path,
        state: &mut RangeMirrorState,
    ) -> Option<()> {
        state.resume_epoch = None;
        state.snapshot = SnapshotInstall::NeedsReset;
        self.snapshot_installs
            .begin(Some(path), &req.collection, req.range_id, wire.slot_end)
            .ok()
    }

    fn admit_resumed(
        &self,
        req: &WalReq,
        wire: &Wire,
        path: &Path,
        mirror: &RangeMirror,
        state: &mut RangeMirrorState,
        recheck: bool,
    ) -> Option<()> {
        let (col, rid) = (&req.collection, req.range_id);
        if !recheck {
            self.snapshot_installs
                .finish(Some(path), col, rid, wire.slot_end)
                .ok()?;
        }
        state
            .applier
            .set_snapshot_watermark(req.term, req.target_lsn);
        (state.last_term, state.last_epoch) = (req.term, req.ownership_epoch);
        state.applied_tail.clear();
        state.snapshot = SnapshotInstall::Idle;
        self.record_local_range_watermark(col, rid, req.term, req.target_lsn, req.ownership_epoch);
        mirror.applied_cv.notify_all();
        Some(())
    }

    pub(crate) fn handle_recover_range_wal(
        &self,
        req: ClusterRangeWalRequest,
    ) -> ClusterRangeWalReply {
        self.recover_mirror(&req).unwrap_or_else(|| {
            tracing::debug!(target: "reddb::cluster", range_id=req.range_id, probe=req.base_digest.is_empty(), "mirror WAL recovery declined");
            WalReply::default()
        })
    }

    fn recover_mirror(&self, req: &WalReq) -> Option<WalReply> {
        let _write = self.track_write();
        self.sync_from_supervisor_log();
        let (col, rid) = (&req.collection, req.range_id);
        let key = || (col.clone(), rid);
        let cid = CollectionId::new(col).ok()?;
        let range_id = RangeId::new(rid);
        let eligible = |cat: &ShardOwnershipCatalog, recheck: bool| {
            if req.term == 0
                || req.target_lsn == 0
                || self.supervisor.is_stopped()
                || req.term != self.supervisor.current_term()
            {
                return None;
            }
            let range = cat.range(&cid, range_id)?;
            let wire = WireRangeOwnership::from_range(range);
            let ok = match range.role_of(&self.local_identity) {
                RangeRole::Replica => !recheck,
                RangeRole::NoCopy if !req.by_position => {
                    let copies = range.hot_mirror_replicas().len() + 1;
                    let rf = range.placement().replication_factor();
                    (copies + 1 == rf || (recheck && copies < rf))
                        && range.compressed_archive_replicas().is_empty()
                }
                _ => false,
            };
            (ok && wire.ownership_epoch == req.ownership_epoch
                && wire.owner_id == req.owner_id
                && u32::from(wire.slot_start) == req.slot_start
                && u32::from(wire.slot_end) == req.slot_end)
                .then_some(wire)
        };
        {
            let cat = self.catalog.read();
            eligible(&cat, false).or_else(|| eligible(&cat, true))?;
        }
        let start = Instant::now();
        let lock = self.range_write_lock(col, rid);
        let _guard = lock.lock();
        let mirror = self.range_mirrors.lock().get(&key()).cloned()?;
        let mut state = mirror.state.lock();
        let applied_lsn = state.applier.last_applied_lsn();
        let staged = applied_lsn != 0;
        let wire = eligible(&self.catalog.read(), staged)?;
        let advance = staged
            && state.last_term == req.term
            && state.last_epoch == req.ownership_epoch
            && applied_lsn < req.target_lsn;
        let recheck = staged && !advance;
        let incomplete = self.range_install_incomplete(col, rid);
        let state_ok = state.pending.is_empty()
            && if staged {
                !incomplete
                    && state.resume_epoch.is_none()
                    && matches!(state.snapshot, SnapshotInstall::Idle)
                    && (!recheck
                        || (state.last_term < req.term
                            && state.last_epoch <= req.ownership_epoch
                            && applied_lsn == req.target_lsn))
            } else {
                state.resume_epoch == Some(req.ownership_epoch)
                    && incomplete
                    && matches!(
                        state.snapshot,
                        SnapshotInstall::Idle | SnapshotInstall::NeedsReset
                    )
            };
        if !state_ok {
            return None;
        }
        let rt = self.runtime_ref().ok()?;
        let db = rt.db();
        let path = db.options().data_path.as_deref()?;
        let store = db.store();
        let _local = LocalExecGuard::enter();
        store.get_collection(col)?;
        if advance {
            let held = store.range_cursor(col, rid).ok()??;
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
            let held = store.range_cursor(col, rid).ok()??;
            let tail = held.tail?;
            let epoch_ok = held.epoch == req.ownership_epoch
                || (state.resume_predecessor == Some(held.epoch)
                    && held.epoch.checked_add(1) == Some(req.ownership_epoch));
            if recheck
                || held.term == 0
                || held.term > req.term
                || held.lsn == 0
                || held.lsn > req.target_lsn
                || !epoch_ok
            {
                return None;
            }
            if req.base_digest.is_empty() {
                return Some(ClusterRangeWalReply {
                    position_lsn: held.lsn,
                    position_hash: tail.to_vec(),
                    ..Default::default()
                });
            } else if req.base_digest != tail || req.base_lsn != held.lsn {
                return None;
            }
            let recs = if req.target_lsn == req.base_lsn && req.wal.is_empty() {
                Vec::new()
            } else if held.epoch == req.ownership_epoch && held.term == req.term {
                let r = decode_position_suffix(req)?;
                self.validate_position_rows(&store, &wire, &r)?;
                r
            } else {
                let r = decode_suffix(req)?.0;
                self.fresh_range_rows(&store, &wire, &r)?;
                r
            };
            let assigned = |cat: &ShardOwnershipCatalog| {
                eligible(cat, false).as_ref() == Some(&wire)
                    && self
                        .range_mirrors
                        .lock()
                        .get(&key())
                        .is_some_and(|a| Arc::ptr_eq(a, &mirror))
            };
            if !assigned(&self.catalog.read()) {
                return None;
            }
            state.resume_epoch = None;
            if !recs.is_empty() {
                self.begin_mirror_apply(req, &wire, path, &mut state)?;
                LogicalChangeApplier::new(req.base_lsn)
                    .apply_range_batch(&db, &recs, &range_authority(req))
                    .ok()?;
                sync_aux_records(rt, &recs);
            }
            if !assigned(&self.catalog.read()) {
                return None;
            }
            self.admit_resumed(req, &wire, path, &mirror, &mut state, false)?;
            return Some(ClusterRangeWalReply {
                rows: recs.len() as u64,
                applied: true,
                ..Default::default()
            });
        }
        let scan = || self.mirror_digest(rt, &store, &wire, req.term);
        let locked = Instant::now();
        let (rows, base) = scan()?;
        let scanned = Instant::now();
        let ms = |a: Instant, b: Instant| a.duration_since(b).as_millis() as u64;
        let (lock_ms, scan_ms) = (ms(locked, start), ms(scanned, locked));
        if req.base_digest.is_empty() {
            tracing::info!(target: "reddb::cluster", range_id=rid, lock_ms, scan_ms, "mirror WAL base probed");
            return Some(ClusterRangeWalReply {
                rows,
                digest: base,
                ..Default::default()
            });
        } else if req.base_digest != base || req.target_digest.len() != 32 {
            return None;
        }
        let (recs, inserted) = decode_suffix(req)?;
        if recheck && (!recs.is_empty() || req.target_digest != base) {
            return None;
        }
        self.fresh_range_rows(&store, &wire, &recs)?;
        let auth = range_authority(req);
        {
            let cat = self.catalog.read();
            eligible(&cat, staged)?;
            if !recheck {
                self.begin_mirror_apply(req, &wire, path, &mut state)?;
                if advance {
                    self.range_watermarks.write().remove(&key());
                }
            }
        }
        let applying = Instant::now();
        if !recheck {
            LogicalChangeApplier::new(req.base_lsn)
                .apply_fenced_batch(&db, &recs, ApplyMode::Replica, Some(&auth))
                .ok()?;
            sync_aux_records(rt, &recs);
        }
        let applied = Instant::now();
        let (final_rows, final_digest) = if recs.is_empty() {
            (rows, base)
        } else {
            scan()?
        };
        if final_rows != rows + inserted.len() as u64 || final_digest != req.target_digest {
            tracing::warn!(target: "reddb::cluster", range_id = rid, "mirror WAL verification failed, full snapshot required");
            return None;
        }
        let verified = Instant::now();
        let cursor = RangeCursor {
            epoch: req.ownership_epoch,
            term: req.term,
            lsn: req.target_lsn,
            tail: None,
        };
        store.stage_range_cursor(col, rid, Some(cursor)).ok()?;
        store.sync_control_metadata().ok()?;
        eligible(&self.catalog.read(), staged)?;
        if recheck && self.range_install_incomplete(col, rid) {
            return None;
        }
        self.admit_resumed(req, &wire, path, &mirror, &mut state, recheck)?;
        tracing::info!(target: "reddb::cluster", range_id=rid, lock_ms, scan_ms,
            prepare_ms=ms(applying, scanned), apply_ms=ms(applied, applying),
            verify_ms=ms(verified, applied), sync_ms=verified.elapsed().as_millis() as u64,
            "mirror WAL recovery completed");
        Some(ClusterRangeWalReply {
            rows: final_rows,
            digest: final_digest,
            applied: true,
            ..Default::default()
        })
    }

    pub(super) fn extract_sibling_tail_delta(
        &self,
        plan: &SiblingTailFetchPlan,
    ) -> Result<Option<SiblingTailDelta>, SiblingErr> {
        self.recovery_wal.lock().frame_sibling_tail_delta(plan)
    }

    pub(super) fn apply_sibling_tail_before_promotion(
        &self,
        plan: &SiblingTailFetchPlan,
        delta: Option<&SiblingTailDelta>,
    ) -> Result<SiblingTailFetchOutcome, SiblingErr> {
        let (col, rid, epoch) = plan.range_key();
        let rt = self.runtime_ref().map_err(|e| SiblingErr::ApplyFailed {
            reason: e.to_string(),
        })?;
        let db = rt.db();
        let lock = self.range_write_lock(col, rid);
        let _guard = position_guard(&lock);
        let mirror = self.range_mirror_state(col, rid);
        let mut state = mirror.state.lock();
        let _local = LocalExecGuard::enter();

        let (out, applied) =
            apply_sibling_tail_delta_with_records(plan, delta, &db, &state.applier)?;
        if !applied.is_empty() {
            sync_aux_records(rt, &applied);
            self.retain_applied_wal(&applied);
            let (t, l) = (out.converged_term, out.converged_lsn);
            (state.last_term, state.last_epoch) = (t, epoch);
            self.record_local_range_watermark(col, rid, t, l, epoch);
            mirror.applied_cv.notify_all();
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{mirror_row, mirrored_ranges_with_inventory, two_mirrored_ranges};
    use super::*;
    use std::slice::from_ref as one;

    const KV_DDL: &str = r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#;
    const TS_DDL: &str = "CREATE TIMESERIES cloud_metrics";

    thread_local! {
        pub(super) static SUFFIX_DECODES: Cell<usize> = const { Cell::new(0) };
    }

    fn open_rdb(p: impl Into<std::path::PathBuf>) -> RedDBRuntime {
        RedDBRuntime::with_options(crate::RedDBOptions::persistent(p)).unwrap()
    }

    fn open_ddl(p: impl Into<std::path::PathBuf>, ddl: &str) -> RedDBRuntime {
        let rt = open_rdb(p);
        rt.exec(ddl);
        rt
    }

    fn kv_mem() -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.exec(KV_DDL);
        rt
    }

    fn auth(term: u64, epoch: u64) -> RangeAuthority {
        RangeAuthority {
            range_id: 0,
            min_term: term,
            min_ownership_epoch: epoch,
        }
    }

    fn recover(p: &Coord, req: WalReq) -> WalReply {
        p.handle_recover_range_wal(req)
    }

    fn req_with(mut b: WalReq, f: impl FnOnce(&mut WalReq)) -> WalReq {
        f(&mut b);
        b
    }

    fn rec_with(base: &ChangeRecord, f: impl FnOnce(&mut ChangeRecord)) -> ChangeRecord {
        let mut r = base.clone();
        f(&mut r);
        r
    }

    fn probe() -> WalReq {
        WalReq {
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

    fn full_probe(col: &str, lsn: u64, by_pos: bool) -> WalReq {
        req_with(probe(), |r| {
            r.collection = col.into();
            r.slot_end = PRODUCTION_HASH_SLOT_COUNT.into();
            (r.target_lsn, r.by_position) = (lsn, by_pos);
        })
    }

    fn resume_req(
        b: WalReq,
        lsn: u64,
        base_d: Vec<u8>,
        tgt_d: Vec<u8>,
        rows: &[ChangeRecord],
    ) -> WalReq {
        let wal = if rows.is_empty() && b.by_position {
            Vec::new()
        } else {
            encode_change_batch_binary(rows)
        };
        WalReq {
            base_lsn: lsn,
            base_digest: base_d,
            target_digest: tgt_d,
            wal,
            ..b
        }
    }

    fn pos_resume(b: WalReq, lsn: u64, h: [u8; 32], rows: &[ChangeRecord]) -> WalReq {
        resume_req(b, lsn, h.to_vec(), Vec::new(), rows)
    }

    fn full_wire(base: &RangeOwnership, col: &str) -> Wire {
        let mut w = Wire::from_range(base);
        (w.collection, w.slot_start, w.slot_end) = (col.into(), 0, PRODUCTION_HASH_SLOT_COUNT);
        w
    }

    fn lower_rows(count: usize) -> Vec<ChangeRecord> {
        (1..1024u64)
            .filter(|id| {
                hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Integer(*id as i64)))
                    .value()
                    < 8192
            })
            .take(count)
            .zip(1..)
            .map(|(id, lsn)| rec_with(&mirror_row(id, 1), |r| r.lsn = lsn))
            .collect()
    }

    fn retain_rows(wal: &mut RecoveryWal, rows: &[ChangeRecord], from_rep: bool) {
        wal.retain(
            rows,
            Arc::new(encode_change_record_fragments(rows)),
            from_rep,
        );
    }

    fn wal_with(rows: &[ChangeRecord], from_rep: bool) -> RecoveryWal {
        let mut wal = RecoveryWal::default();
        retain_rows(&mut wal, rows, from_rep);
        wal
    }

    fn seed_rdb(
        p: &Path,
        ddl: &str,
        rows: &[ChangeRecord],
        a: Option<&RangeAuthority>,
        setup: impl FnOnce(&RedDBRuntime),
    ) -> RedDBRuntime {
        {
            let rt = open_ddl(p, ddl);
            setup(&rt);
            let ap = LogicalChangeApplier::new(0);
            match a {
                Some(a) => ap.apply_range_batch(&rt.db(), rows, a),
                None => ap.apply_fenced_batch(&rt.db(), rows, ApplyMode::Replica, None),
            }
            .unwrap();
            rt.checkpoint().unwrap();
        }
        open_rdb(p)
    }

    fn attach_mirror(
        rt: &RedDBRuntime,
        r: Option<RangeOwnership>,
        t: u64,
    ) -> (Arc<Coord>, RangeOwnership) {
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        if let Some(r) = r {
            peer.catalog.write().apply_update(r).unwrap();
        }
        peer.applied_cp_index.store(1, Ordering::Release);
        peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .unwrap();
        peer.supervisor.persist_self_vote_and_term(t).unwrap();
        (peer, lower)
    }

    fn seeded_mirror(
        p: &Path,
        ddl: &str,
        rows: &[ChangeRecord],
        r: Option<RangeOwnership>,
        term: u64,
    ) -> (RedDBRuntime, Arc<Coord>, RangeOwnership) {
        let rt = seed_rdb(p, ddl, rows, Some(&auth(1, 1)), |_| {});
        let (peer, lower) = attach_mirror(&rt, r, term);
        (rt, peer, lower)
    }

    fn owner_full_snap(
        p: &Path,
        ddl: &str,
        col: &str,
        sqls: &[&str],
    ) -> (RedDBRuntime, Arc<Coord>, Wire, Vec<ChangeRecord>) {
        let rt = open_ddl(p, ddl);
        sqls.iter().for_each(|s| {
            rt.exec(s);
        });
        let (coord, base, _) = two_mirrored_ranges(rt.clone());
        let wire = full_wire(&base, col);
        let snap = snap_rows(&coord, &rt, &wire);
        (rt, coord, wire, snap)
    }

    fn cat_update(p: &Coord, r: &RangeOwnership) {
        p.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: Wire::from_range(r),
        });
    }

    fn cat_failover(p: &Coord, r: &RangeOwnership) {
        p.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
            ranges: vec![Wire::from_range(r)],
        });
    }

    fn snap_rows(p: &Coord, rt: &RedDBRuntime, w: &Wire) -> Vec<ChangeRecord> {
        p.snapshot_rows(&rt.db().store(), w, 1).unwrap()
    }

    fn digest_pair(rt: &RedDBRuntime, rows: &[ChangeRecord], ins: &[u64]) -> (Vec<u8>, Vec<u8>) {
        digests(rt, rows, &ins.iter().copied().collect()).unwrap()
    }

    fn owner_digest_proof(
        p: &Path,
        peer: &Coord,
        w: &Wire,
        rows: &[ChangeRecord],
        ins: &[u64],
    ) -> (Vec<u8>, Vec<u8>) {
        let owner = open_ddl(p, KV_DDL);
        LogicalChangeApplier::new(0)
            .apply_fenced_batch(&owner.db(), rows, ApplyMode::Replica, None)
            .unwrap();
        let img = snap_rows(peer, &owner, w);
        digest_pair(&owner, &img, ins)
    }

    fn exec_count(rt: &RedDBRuntime, sql: &str) -> usize {
        rt.exec(sql).result.records.len()
    }

    fn has_row(rt: &RedDBRuntime, col: &str, id: u64) -> bool {
        rt.db().store().get(col, EntityId::new(id)).is_some()
    }

    fn plan_c(reps: &[SiblingReplicaState]) -> Result<SiblingTailFetchPlan, SiblingErr> {
        plan_sibling_tail_fetch("kv", 0, "node-c", reps)
    }

    fn outcome_c(
        d: Option<&str>,
        n: usize,
        t: u64,
        l: u64,
        h: Option<[u8; 32]>,
    ) -> SiblingTailFetchOutcome {
        SiblingTailFetchOutcome {
            candidate_node_id: "node-c".to_owned(),
            donor_node_id: d.map(str::to_owned),
            records_applied: n,
            converged_term: t,
            converged_lsn: l,
            tail_hash_blake3: h,
        }
    }

    fn displace_lower(p: &Coord, rt: &RedDBRuntime, lower: RangeOwnership) -> RangeOwnership {
        assert!(p.runtime.set(rt.clone()).is_ok());
        let n3 = node_identity_for_id("node-3");
        let (ow, me) = (lower.owner().clone(), p.local_identity.clone());
        let prior = lower.transfer_to(me, [ow.clone(), n3.clone()]);
        cat_update(p, &prior);
        let displaced = prior.transfer_to(ow, [n3]);
        cat_failover(p, &displaced);
        displaced
    }

    fn dml(col: &str, lsn: u64, op: ChangeOperation, id: u64, b: Option<Vec<u8>>) -> ChangeRecord {
        ChangeRecord {
            term: 1,
            lsn,
            timestamp: 1,
            operation: op,
            collection: col.into(),
            entity_id: id,
            entity_kind: "row".into(),
            entity_bytes: b,
            range_id: Some(0),
            ownership_epoch: Some(1),
            ..Default::default()
        }
    }

    fn sib(node: &str, e: u64, t: u64, l: u64, h: Option<[u8; 32]>) -> SiblingReplicaState {
        SiblingReplicaState {
            node_id: node.to_owned(),
            ownership_epoch: e,
            applied_term: t,
            applied_lsn: l,
            gap_free: true,
            tail_hash_blake3: h,
        }
    }

    #[test]
    fn unadmitted_snapshot_can_catch_up_only_from_its_exact_durable_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_ddl(dir.path().join("follower.rdb"), KV_DDL);
        let (peer, lower, _) =
            mirrored_ranges_with_inventory(rt.clone(), Some("inventory".into()), None);
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let vacant = lower.update_replicas([node_identity_for_id("node-3")]);
        cat_update(&peer, &vacant);
        peer.supervisor.persist_self_vote_and_term(1).unwrap();
        let rows = lower_rows(2);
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
        let wire = WireRangeOwnership::from_range(&vacant);
        let op = dir.path().join("owner.rdb");
        let hashes = owner_digest_proof(&op, &peer, &wire, &rows, &[rows[1].entity_id]);
        let proof = recover(&peer, probe());
        assert_eq!(proof.digest, hashes.0);
        let mut req = resume_req(probe(), 0, proof.digest, hashes.1, &rows[1..]);
        assert!(!recover(&peer, req.clone()).applied);
        req.base_lsn = 1;
        req.base_digest[0] ^= 1;
        assert!(!recover(&peer, req.clone()).applied);
        req.base_digest[0] ^= 1;
        assert!(recover(&peer, req.clone()).applied);
        assert!(!recover(&peer, req).applied);
        let store = rt.db().store();
        assert_eq!(store.get_collection("kv").unwrap().count(), 2);
        assert_eq!(store.range_cursor("kv", 0).unwrap().unwrap().lsn, 2);
        assert!(peer.promotion_watermark(&vacant, "node-1").is_none());
    }

    #[test]
    fn early_probe_and_unadmitted_replacement_leave_no_orphan_fence() {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_rdb(dir.path().join("standby.rdb"));
        let inv = Some("inventory".to_owned());
        let extra = ClusterPeerInfo::data("node-4", "127.0.0.1:5004", "127.0.0.1:8004", "");
        let other = open_rdb(dir.path().join("standby-extra.rdb"));
        let (standby, _, _) =
            mirrored_ranges_with_inventory(other.clone(), inv.clone(), Some(extra));
        let (peer, lower, _) = mirrored_ranges_with_inventory(rt.clone(), inv, None);
        let vacancy = lower.update_replicas(vec![node_identity_for_id("node-3")]);
        let wire = WireRangeOwnership::from_range(&vacancy);
        cat_update(&peer, &vacancy);
        assert!(peer.runtime.set(rt).is_ok());
        peer.supervisor.persist_self_vote_and_term(1).unwrap();
        let mut req = probe();
        req.ownership_epoch = wire.ownership_epoch;
        assert!(recover(&peer, req).digest.is_empty());
        assert!(!peer.range_mirrors.lock().contains_key(&("kv".into(), 0)));

        cat_update(&standby, &vacancy);
        assert!(standby.runtime.set(other).is_ok());
        assert_eq!(standby.peers.read().len(), 3);
        assert!(!standby.retain_displaced_base(&wire));
        assert!(!standby.range_install_incomplete("kv", 0));
        assert!(peer.retain_displaced_base(&wire));
        assert!(peer.range_install_incomplete("kv", 0));
        let re = peer.range_mirror_state("kv", 0).state.lock().resume_epoch;
        assert_eq!(re, Some(wire.ownership_epoch));
    }

    #[test]
    fn promoted_owner_retains_new_writes_apart_from_the_predecessor_tail() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::mem());
        let records = [mirror_row(1, 1), mirror_row(2, 1)];
        let live = peer.encode_for_mirrors(&records, 1);
        assert_eq!(*live, encode_change_record_fragments(&records));
        let mut req = probe();
        let parts = peer.recovery_wal.lock().suffix(&mut req, 1).unwrap();
        assert_eq!(req.base_lsn, 1);
        assert_eq!(
            *parts.fragments[0],
            encode_change_record_fragments(&records[1..])
        );
    }

    #[test]
    fn delta_after_extracts_exact_contiguous_local_owner_batches_and_rejects_gaps() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::mem());
        let (r1, r2, r3) = (mirror_row(1, 1), mirror_row(2, 1), mirror_row(3, 1));
        peer.encode_for_mirrors(one(&r1), 1);
        peer.encode_for_mirrors(&[r2, r3], 2);

        let wal = peer.recovery_wal.lock();
        assert!(wal.delta_after("kv", 0, 1, 1, 3, 3).unwrap().is_empty());
        let d = wal.delta_after("kv", 0, 1, 1, 1, 3).unwrap();
        assert_eq!((d.len(), d[0].0), (1, 2));
        let full = wal.delta_after("kv", 0, 1, 1, 0, 3).unwrap();
        assert_eq!((full.len(), full[0].0, full[1].0), (2, 1, 2));
        for (e, t, from, to) in [(2, 1, 1, 3), (1, 2, 1, 3), (1, 1, 2, 3), (1, 1, 1, 4)] {
            assert!(wal.delta_after("kv", 0, e, t, from, to).is_none());
        }
    }

    #[test]
    fn promotion_reissues_only_proven_applied_prefix_from_the_previous_epoch() {
        let (peer, _, _) = two_mirrored_ranges(RedDBRuntime::mem());
        let (old, fresh) = (mirror_row(1, 1), mirror_row(2, 2));
        peer.retain_applied_wal(one(&old));
        peer.encode_for_mirrors(one(&fresh), 1);
        let mut req = req_with(probe(), |r| (r.term, r.ownership_epoch) = (2, 2));
        let suf = peer.recovery_wal.lock().suffix(&mut req, 2).unwrap();
        assert_eq!(suf.predecessor_lsn, 1);
        let parts: Vec<_> = suf.fragments.iter().rev().map(|b| b.as_slice()).collect();
        req.wal = frame_change_record_fragments(2, &parts, 0);
        let ver = reddb_file::STORE_VERSION_CURRENT;
        let mut img = plain_row(&old, ver).unwrap();
        img.sequence_id = 123;
        img.set_xmin(82);
        let mut images = [old.with_term(2).with_range_authority(0, 2), fresh];
        images[0].entity_bytes = Some(UnifiedStore::serialize_entity(&img, ver));
        assert!(decode_suffix(&req).is_none());
        assert!(owner_suffix(&mut req, &images, 0, ver).is_none());
        assert!(owner_suffix(&mut req, &images, 2, ver).is_none());
        let mut skipped = req_with(req.clone(), |r| r.ownership_epoch = 3);
        assert!(owner_suffix(&mut skipped, &images, 1, ver).is_none());
        let mut changed = images.clone();
        img.updated_at += 1;
        changed[0].entity_bytes = Some(UnifiedStore::serialize_entity(&img, ver));
        assert!(owner_suffix(&mut req, &changed, 1, ver).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 1, ver).unwrap(),
            BTreeSet::from([1, 2])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert_eq!(rows[0].entity_bytes, images[0].entity_bytes);
        assert_eq!((rows[0].ownership_epoch, rows[0].term), (Some(2), 2));
    }

    #[test]
    fn only_whole_contiguous_retained_batches_can_resume() {
        let mut wal = wal_with(&[mirror_row(1, 1), mirror_row(2, 1)], false);
        retain_rows(&mut wal, &[mirror_row(4, 1)], false);
        let mut req = probe();
        assert!(wal.suffix(&mut req, 1).is_none());
        let parts = wal.suffix(&mut req, 2).unwrap();
        assert_eq!(req.base_lsn, 0);
        req.wal = frame_change_record_fragments(2, &[parts.fragments[0].as_slice()], 0);
        assert_eq!(decode_suffix(&req).unwrap().1, BTreeSet::from([1, 2]));
        req.target_lsn = 4;
        assert!(wal.suffix(&mut req, 2).is_none());
        assert!(wal.suffix(&mut req, 1).is_some());
        for lsn in 5..=CACHE_BATCHES as u64 + 5 {
            retain_rows(&mut wal, &[mirror_row(lsn, 1)], false);
        }
        assert_eq!(wal.total_batches, CACHE_BATCHES);
        assert!(wal.suffix(&mut req, 1).is_none());
    }

    #[test]
    fn only_the_owner_can_reissue_exact_inserts_across_a_control_election() {
        let old = mirror_row(1, 1);
        let cur = |id| mirror_row(id, 1).with_term(2);
        let images = [cur(2), cur(1)];
        let request = |row| {
            req_with(probe(), |r| {
                r.term = 2;
                r.wal = encode_change_batch_binary(&[row, cur(2)]);
            })
        };
        let ver = reddb_file::STORE_VERSION_CURRENT;
        let mut req = request(old.clone());
        assert!(decode_suffix(&req).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 0, ver).unwrap(),
            BTreeSet::from([1, 2])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert!(rows.iter().all(|row| row.term == 2));
        assert_eq!(rows[0].entity_bytes, old.entity_bytes);
        for invalid in [
            rec_with(&old, |r| r.term = 0),
            rec_with(&old, |r| r.term = 3),
            rec_with(&old, |r| r.ownership_epoch = Some(2)),
            rec_with(&old, |r| r.lsn = 3),
            rec_with(&old, |r| r.entity_bytes = cur(2).entity_bytes),
        ] {
            assert!(owner_suffix(&mut request(invalid), &images, 0, ver).is_none());
        }
        assert!(owner_suffix(&mut request(old), &images[..1], 0, ver).is_none());
    }

    #[test]
    fn owner_reissues_only_identical_insert_replays_across_a_control_election() {
        let insert = mirror_row(1, 1);
        let mut replay = rec_with(&insert, |r| {
            (r.lsn, r.operation) = (2, ChangeOperation::Update)
        });
        let request = |update| {
            req_with(probe(), |r| {
                r.term = 2;
                r.wal = encode_change_batch_binary(&[insert.clone(), update]);
            })
        };
        let ver = reddb_file::STORE_VERSION_CURRENT;
        let mut images = [insert.clone().with_term(2)];
        let mut req = request(replay.clone());
        assert!(decode_suffix(&req).is_none());
        assert_eq!(
            owner_suffix(&mut req, &images, 0, ver).unwrap(),
            BTreeSet::from([1])
        );
        let (rows, _) = decode_suffix(&req).unwrap();
        assert_eq!(
            (rows[1].operation, &rows[1].entity_bytes),
            (ChangeOperation::Update, &insert.entity_bytes)
        );

        let mut changed = plain_row(&replay, ver).unwrap();
        changed.updated_at += 1;
        replay.entity_bytes = Some(UnifiedStore::serialize_entity(&changed, ver));
        let mut req = request(replay.clone());
        assert!(owner_suffix(&mut req, &images, 0, ver).is_none());
        images[0].entity_bytes = replay.entity_bytes;
        assert!(owner_suffix(&mut req, &images, 0, ver).is_none());
        assert!(decode_suffix(&req).is_none());
    }

    #[test]
    fn position_suffix_needs_the_retained_record_and_every_batch_after_it() {
        let src: Vec<_> = (0..=5).map(|id| mirror_row(id, 1)).collect();
        let retained = |batches: &[&[u64]]| {
            let mut wal = RecoveryWal::default();
            for lsns in batches {
                let rows: Vec<_> = lsns.iter().map(|&l| src[l as usize].clone()).collect();
                retain_rows(&mut wal, &rows, false);
            }
            wal
        };
        let hash = |lsn: usize| range_position_hash(&src[lsn]);
        let to = |lsn| req_with(probe(), |r| r.target_lsn = lsn);
        let since = |w: &RecoveryWal, t, f, h: &[u8]| w.since(&to(t), f, h);
        let wal = retained(&[&[1, 2], &[3], &[4, 5]]);
        assert!(since(&wal, 5, 5, &hash(5)).unwrap().fragments.is_empty());
        assert_eq!(since(&wal, 5, 2, &hash(2)).unwrap().fragments.len(), 2);
        let mut elected = req_with(to(5), |r| r.term = 2);
        assert!(wal.since(&elected, 2, &hash(2)).unwrap().reissue);
        let mut promoted = retained(&[&[1, 2], &[3], &[4, 5]]);
        for b in promoted.ranges.values_mut().flat_map(|q| q.iter_mut()) {
            b.from_replica = true;
        }
        assert!(promoted.since(&elected, 2, &hash(2)).is_none());
        elected.ownership_epoch = 2;
        let prefix = promoted.since(&elected, 2, &hash(2)).unwrap();
        assert_eq!((prefix.predecessor_lsn, prefix.reissue), (5, true));
        elected.ownership_epoch = 3;
        assert!(promoted.since(&elected, 2, &hash(2)).is_none());
        let diff = rec_with(&src[2], |r| {
            r.metadata = Some(ChangeRecordJsonValue::String("other".into()))
        });
        for (t, f, h) in [
            (5, 2, range_position_hash(&diff)),
            (5, 4, hash(4)),
            (5, 3, hash(2)),
            (5, 0, [0; 32]),
            (3, 5, hash(5)),
        ] {
            assert!(since(&wal, t, f, &h).is_none());
        }
        let gapped = retained(&[&[1], &[3]]);
        assert!(since(&gapped, 3, 1, &hash(1)).is_none());
        assert!(since(&gapped, 3, 3, &hash(3)).unwrap().fragments.is_empty());
        let mut pred = retained(&[&[1], &[2]]);
        pred.ranges
            .get_mut(&("kv".to_owned(), 0))
            .unwrap()
            .front_mut()
            .unwrap()
            .from_replica = true;
        assert!(since(&pred, 2, 1, &hash(1)).is_none());
        assert!(since(&retained(&[&[1], &[2, 3], &[3, 4]]), 4, 1, &hash(1)).is_none());
        let mut reset = wal;
        reset.forget_range("other", 0);
        assert!(since(&reset, 5, 2, &hash(2)).is_some());
        reset.forget_range("kv", 0);
        assert!(since(&reset, 5, 2, &hash(2)).is_none());
        assert_eq!(reset.bytes, 0);
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_from_its_recorded_position() {
        let dir = tempfile::tempdir().unwrap();
        let rows = lower_rows(3);
        let held = range_position_hash(&rows[0]);
        for (target, term, epoch) in [(3, 1, 1), (1, 1, 1), (3, 2, 1), (3, 2, 2)] {
            let p = dir
                .path()
                .join(format!("position-{target}-{term}-{epoch}.rdb"));
            let (rt, peer, lower) = seeded_mirror(&p, KV_DDL, &rows[..1], None, term);
            assert_eq!(lower.epoch().value(), 1);
            let mut pos = req_with(probe(), |r| {
                r.by_position = true;
                (r.target_lsn, r.term, r.ownership_epoch) = (target, term, epoch);
            });
            if epoch == 2 {
                pos.owner_id = "node-3".into();
                assert_eq!(recover(&peer, pos.clone()).position_lsn, 0);
                let n3 = node_identity_for_id("node-3");
                cat_failover(&peer, &lower.transfer_to(n3, [peer.local_identity.clone()]));
            }
            let probed = recover(&peer, pos.clone());
            assert_eq!(probed.position_lsn, 1);
            assert_eq!(probed.position_hash, held);
            assert!(!probed.applied && probed.digest.is_empty());

            let suffix: Vec<_> = rows[1..target as usize]
                .iter()
                .cloned()
                .map(|r| r.with_term(term).with_range_authority(0, epoch))
                .collect();
            let resume = pos_resume(pos.clone(), 1, held, &suffix);
            for bad in [
                req_with(resume.clone(), |r| r.base_digest = vec![7; 32]),
                req_with(resume.clone(), |r| r.base_lsn = 2),
            ] {
                assert!(!recover(&peer, bad).applied);
            }
            assert!(peer.range_install_incomplete("kv", 0));
            assert_eq!(peer.local_range_applied_lsn("kv", 0), 0);

            let reply = recover(&peer, resume);
            assert_eq!((reply.applied, reply.rows), (true, suffix.len() as u64));
            assert!(!peer.range_install_incomplete("kv", 0));
            assert_eq!(peer.local_range_applied_lsn("kv", 0), target);
            for row in &rows[..target as usize] {
                assert!(has_row(&rt, "kv", row.entity_id));
            }
            let cur = rt.db().store().range_cursor("kv", 0).unwrap().unwrap();
            let tail = range_position_hash(suffix.last().unwrap_or(&rows[0]));
            assert_eq!((cur.epoch, cur.term, cur.lsn), (epoch, term, target));
            assert_eq!(cur.tail, Some(tail));
            assert!(recover(&peer, pos).position_hash.is_empty());
        }
    }

    #[test]
    fn elected_owner_rechecks_the_actual_suffix_before_reissuing_it() {
        let rt = kv_mem();
        rt.exec(r#"INSERT INTO "kv" (id) VALUES (2),(3),(6),(12)"#);
        let (peer, lower, _) = two_mirrored_ranges(rt.clone());
        assert!(peer.runtime.set(rt.clone()).is_ok());
        let n3 = node_identity_for_id("node-3");
        let promoted = lower.transfer_to(peer.local_identity.clone(), [n3]);
        let wire = WireRangeOwnership::from_range(&promoted);
        cat_failover(&peer, &promoted);
        let promoted = wire.to_range_ownership().unwrap();
        let cat_r = peer
            .catalog
            .read()
            .range(promoted.collection(), promoted.range_id())
            .cloned();
        assert_eq!(cat_r.as_ref(), Some(&promoted));
        let store = rt.db().store();
        let recs = snap_rows(&peer, &rt, &wire);
        assert_eq!(recs.len(), 2);
        let retained = rec_with(&recs[1], |r| r.ownership_epoch = Some(1));
        let mut req = req_with(probe(), |r| {
            (r.base_lsn, r.term, r.ownership_epoch) = (1, 2, 2);
            r.owner_id = "node-1".into();
            r.wal = encode_change_batch_binary(&[retained]);
        });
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
                assert_eq!(ids, BTreeSet::from([recs[1].entity_id]));
                assert_eq!(SUFFIX_DECODES.get(), 2);
            });
            std::thread::sleep(Duration::from_millis(20));
            drop(writer);
            attempt.join().unwrap();
        });
        assert_eq!(
            decode_suffix(&valid).unwrap().0[0].entity_bytes,
            recs[1].entity_bytes
        );
        let mut meta = crate::storage::Metadata::new();
        meta.set("rank", crate::storage::MetadataValue::Int(4));
        store
            .set_metadata("kv", EntityId::new(recs[1].entity_id), meta)
            .unwrap();
        assert!(peer.prove_position_suffix(&promoted, &mut req, 2).is_none());
    }

    #[test]
    fn reject_wrong_authority_lsn_conflicts_and_updates_to_the_base() {
        let mut req = probe();
        let (a, b) = (mirror_row(1, 1), mirror_row(2, 1));
        let replay = rec_with(&a, |r| (r.lsn, r.operation) = (2, ChangeOperation::Update));
        req.wal = encode_change_batch_binary(&[a.clone(), replay]);
        assert_eq!(decode_suffix(&req).unwrap().1, BTreeSet::from([1]));
        for bad in [
            a.clone(),
            rec_with(&b, |r| r.term = 2),
            rec_with(&b, |r| r.ownership_epoch = Some(2)),
            rec_with(&b, |r| r.collection = "other".into()),
            rec_with(&b, |r| r.range_id = Some(1)),
            rec_with(&b, |r| r.entity_id = 1),
            rec_with(&b, |r| r.operation = ChangeOperation::Delete),
            rec_with(&b, |r| r.operation = ChangeOperation::Update),
        ] {
            req.wal = encode_change_batch_binary(&[a.clone(), bad]);
            assert!(decode_suffix(&req).is_none());
        }
        req.wal.truncate(8);
        assert!(decode_suffix(&req).is_none());
        let rt = RedDBRuntime::mem();
        let img = |rows: &[ChangeRecord]| digest_pair(&rt, rows, &[]).0;
        let img1 = |r: &ChangeRecord| img(one(r));
        assert_eq!(img(&[a.clone(), b.clone()]), img(&[b.clone(), a.clone()]));
        let mut row = rec_with(&a, |r| r.metadata = Some(serde_json::json!({})));
        assert_eq!(img1(&a), img1(&row));
        row.metadata = Some(serde_json::json!({"origin": "source"}));
        assert_ne!(img1(&a), img1(&row));
        row.metadata = None;
        let ver = reddb_file::STORE_VERSION_CURRENT;
        let mut entity = plain_row(&a, ver).unwrap();
        entity.set_xmin(99);
        entity.sequence_id = 123;
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, ver));
        assert_eq!(img1(&a), img1(&row));
        entity.updated_at += 1;
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, ver));
        assert_ne!(img1(&a), img1(&row));
        entity.set_xmax(100);
        row.entity_bytes = Some(UnifiedStore::serialize_entity(&entity, ver));
        assert!(digests(&rt, &[row], &BTreeSet::new()).is_none());
        assert_ne!(img1(&a), img1(&b));
    }

    #[test]
    fn wal_digest_matches_omitted_and_empty_metadata_but_preserves_fields() {
        let rt = RedDBRuntime::mem();
        let digest =
            |m| digest_pair(&rt, &[rec_with(&mirror_row(1, 1), |r| r.metadata = m)], &[]).0;
        assert_eq!(
            digest(None),
            digest(Some(ChangeRecordJsonValue::Object(Default::default())))
        );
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
        let recs = lower_rows(2);
        let id1 = recs[1].entity_id;
        for (corrupt, disp) in [(false, false), (true, false), (false, true), (true, true)] {
            let p = dir.path().join(format!("wal-{corrupt}-{disp}.rdb"));
            let rt = seed_rdb(&p, KV_DDL, &recs[..1], None, |_| {});
            let inv = disp.then(|| "inventory".into());
            let (peer, mut lower, _) = mirrored_ranges_with_inventory(rt.clone(), inv, None);
            if disp {
                lower = displace_lower(&peer, &rt, lower);
                assert_eq!(peer.evicted_range_rows_total(), 0);
                assert_eq!(lower.role_of(&peer.local_identity), RangeRole::NoCopy);
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            } else {
                peer.applied_cp_index.store(1, Ordering::Release);
                peer.attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                    .unwrap();
            }
            let ep = lower.epoch().value();
            peer.supervisor.persist_self_vote_and_term(ep).unwrap();
            let mk = || req_with(probe(), |r| (r.ownership_epoch, r.term) = (ep, ep));
            let mut req = mk();
            let bad_owner = req_with(req.clone(), |r| r.owner_id = "node-3".into());
            assert!(recover(&peer, bad_owner).digest.is_empty());
            let base = recover(&peer, req.clone());
            assert_eq!((base.rows, base.applied), (1, false));
            let w = WireRangeOwnership::from_range(&lower);
            let op = dir.path().join(format!("owner-{corrupt}-{disp}.rdb"));
            let exp = owner_digest_proof(&op, &peer, &w, &recs, &[id1]);
            assert_eq!(base.digest, exp.0);
            let nr = recs[1].clone().with_term(ep).with_range_authority(0, ep);
            req = resume_req(req, 1, vec![0; 32], exp.1, &[nr]);
            assert!(!recover(&peer, req.clone()).applied);
            assert_eq!(recover(&peer, mk()).rows, 1);
            assert!(peer.range_install_incomplete("kv", 0));
            req.base_digest = base.digest;
            if corrupt {
                req.target_digest[0] ^= 1;
            }
            assert_eq!(recover(&peer, req.clone()).applied, !corrupt);
            if disp {
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            }
            assert_eq!(peer.range_install_incomplete("kv", 0), corrupt);
            let want_lsn = if corrupt { 0 } else { 2 };
            assert_eq!(peer.local_range_applied_lsn("kv", 0), want_lsn);
            assert!(!recover(&peer, req.clone()).applied);
            let hb = reddb_grpc_proto::supervisor::SupervisorHeartbeatRequest {
                leader_id: "node-2".into(),
                term: ep + 1,
                ..Default::default()
            };
            assert!(peer.supervisor.handle_heartbeat(hb).accepted);
            let check = req_with(mk(), |r| r.term = ep + 1);
            let gen = peer.collection_read_generation("kv");
            let proof = recover(&peer, check.clone());
            if disp && !corrupt {
                assert_eq!(proof.digest, req.target_digest);
                let lsn = check.target_lsn;
                let mut retry = resume_req(check, lsn, proof.digest.clone(), vec![0; 32], &[]);
                assert!(!recover(&peer, retry.clone()).applied);
                retry.target_digest = proof.digest;
                assert!(recover(&peer, retry.clone()).applied);
                assert!(!recover(&peer, retry).applied);
                assert!(peer.promotion_watermark(&lower, "node-1").is_none());
            } else {
                assert!(proof.digest.is_empty());
            }
            assert!(gen == peer.collection_read_generation("kv"));
            let pend = reddb_file::control_store::load_range_installs(&p).unwrap();
            assert_eq!(pend.get("kv").is_some_and(|m| m.contains_key(&0)), corrupt);
        }
    }

    #[test]
    fn dynamic_cluster_retains_displaced_owner_base_until_resume_or_vacancy_fill() {
        let dir = tempfile::tempdir().unwrap();
        let rows = lower_rows(1);
        for filled_by_4 in [false, true] {
            let p = dir
                .path()
                .join(format!("dynamic-displaced-{filled_by_4}.rdb"));
            let rt = seed_rdb(&p, KV_DDL, &rows, None, |_| {});
            let (peer, lower, _) = mirrored_ranges_with_inventory(rt.clone(), None, None);
            assert!(peer.supervisor.inventory_id().is_none());
            let lower = displace_lower(&peer, &rt, lower);
            let ep = lower.epoch().value();
            assert_eq!(peer.evicted_range_rows_total(), 0);
            assert!(peer.range_install_incomplete("kv", 0));
            let re = peer.range_mirror_state("kv", 0).state.lock().resume_epoch;
            assert_eq!(re, Some(ep));
            let wire = WireRangeOwnership::from_range(&lower);
            assert_eq!(snap_rows(&peer, &rt, &wire).len(), 1);

            if filled_by_4 {
                let n = node_identity_for_id;
                cat_update(&peer, &lower.update_replicas([n("node-3"), n("node-4")]));
                assert!(!peer.range_install_incomplete("kv", 0));
                assert!(!peer.range_mirrors.lock().contains_key(&("kv".into(), 0)));
                assert_eq!(peer.evicted_range_rows_total(), 1);
                assert_eq!(snap_rows(&peer, &rt, &wire).len(), 0);
            } else {
                peer.supervisor.persist_self_vote_and_term(ep).unwrap();
                let req = req_with(probe(), |r| {
                    (r.ownership_epoch, r.term, r.target_lsn) = (ep, ep, 1)
                });
                let b = recover(&peer, req.clone());
                assert_eq!((b.rows, b.applied, b.digest.len()), (1, false, 32));
                let r = recover(&peer, resume_req(req, 1, b.digest.clone(), b.digest, &[]));
                assert_eq!((r.applied, r.rows), (true, 1));
                assert!(!peer.range_install_incomplete("kv", 0));
                assert_eq!(peer.local_range_applied_lsn("kv", 0), 1);
                assert_eq!(peer.evicted_range_rows_total(), 0);
            }
        }
    }

    #[test]
    fn recovery_wal_fair_eviction_protects_quiet_ranges_from_hot_range() {
        let quiet = rec_with(&mirror_row(1, 1), |r| r.collection = "cloud_metrics".into());
        let quiet_tail = range_position_hash(&quiet);
        let mut wal = wal_with(one(&quiet), false);
        for lsn in 1..=(CACHE_BATCHES as u64 + 128) {
            let hot = rec_with(&mirror_row(lsn, 1), |r| r.collection = "hot_table".into());
            retain_rows(&mut wal, one(&hot), false);
        }
        assert_eq!(wal.total_batches, CACHE_BATCHES);
        let quiet_req = req_with(probe(), |r| {
            r.collection = "cloud_metrics".into();
            (r.target_lsn, r.by_position) = (1, true);
        });
        assert!(wal.since(&quiet_req, 1, &quiet_tail).is_some());
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_timeseries_via_position_and_digest_with_different_series_ids()
    {
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n);
        let sqls = [
            r#"INSERT INTO cloud_metrics (metric,value,tags,timestamp) VALUES ('cpu',42,{"host":"east","env":"prod"},1796601600000000000)"#,
            r#"INSERT INTO cloud_metrics (metric,value,tags,timestamp) VALUES ('cpu',99,{"host":"north","env":"prod"},1796601601000000000)"#,
        ];
        let (owner_rt, _, wire, mut snap) =
            owner_full_snap(&p("ts-owner.rdb"), TS_DDL, "cloud_metrics", &sqls);
        let ts_range = wire.to_range_ownership().unwrap();
        assert_eq!(snap.len(), 2);
        snap.sort_by_key(|r| r.entity_id);
        (snap[0].lsn, snap[1].lsn) = (1, 2);

        let a = auth(1, 1);
        let held = range_position_hash(&snap[0]);
        for by_pos in [true, false] {
            let mp = p(&format!("ts-mirror-{by_pos}.rdb"));
            let rt = seed_rdb(&mp, TS_DDL, &snap[..1], Some(&a), |rt| {
                let tags = HashMap::from([("host".into(), "west".into())]);
                let s = rt.db().store();
                crate::runtime::intern_timeseries_series(&s, "cloud_metrics", "cpu", &tags)
                    .unwrap();
            });
            let (peer, _) = attach_mirror(&rt, Some(ts_range.clone()), 1);
            let req = full_probe("cloud_metrics", 2, by_pos);
            let probed = recover(&peer, req.clone());
            if by_pos {
                assert_eq!(probed.position_lsn, 1);
                assert_eq!(probed.position_hash, held);
                let mut bad = held;
                bad[0] ^= 0xff;
                assert!(!recover(&peer, pos_resume(req.clone(), 1, bad, &snap[1..])).applied);
                assert!(peer.range_install_incomplete("cloud_metrics", 0));

                let reply = recover(&peer, pos_resume(req, 1, held, &snap[1..]));
                assert_eq!((reply.applied, reply.rows), (true, 1));
            } else {
                assert_eq!((probed.rows, probed.digest.len()), (1, 32));
                let (eb, et) = digest_pair(&owner_rt, &snap, &[snap[1].entity_id]);
                assert_eq!(probed.digest, eb);
                let reply = recover(&peer, resume_req(req, 1, eb, et.clone(), &snap[1..]));
                assert_eq!((reply.applied, reply.rows, reply.digest), (true, 2, et));
            }
            assert!(!peer.range_install_incomplete("cloud_metrics", 0));
            assert_eq!(peer.evicted_range_rows_total(), 0);
            assert_eq!(peer.local_range_applied_lsn("cloud_metrics", 0), 2);
            for (h, exp) in [("east", 1), ("north", 1), ("west", 0)] {
                let q = format!("SELECT metric, value FROM cloud_metrics WHERE tags.host = '{h}'");
                assert_eq!(exec_count(&rt, &q), exp);
            }
        }
    }

    #[tokio::test]
    async fn restarted_mirror_resumes_table_and_document_updates_and_deletes_by_position() {
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n);
        let ddl = r#"CREATE TABLE "items" (id INT PRIMARY KEY, val INT)"#;
        let ins = [r#"INSERT INTO "items" (id, val) VALUES (1, 10), (2, 20)"#];
        let (owner_rt, owner_coord, wire, mut init) =
            owner_full_snap(&p("dml-owner.rdb"), ddl, "items", &ins);
        let rng = wire.to_range_ownership().unwrap();
        init.sort_by_key(|r| r.entity_id);
        assert_eq!(init.len(), 2);
        (init[0].lsn, init[1].lsn) = (1, 2);
        let (r1, r2) = (init[0].entity_id, init[1].entity_id);
        for sql in [
            r#"UPDATE "items" SET val = 111 WHERE id = 1"#,
            r#"DELETE FROM "items" WHERE id = 2"#,
            r#"INSERT INTO "items" (id, val) VALUES (3, 30)"#,
        ] {
            owner_rt.exec(sql);
        }

        let store = owner_rt.db().store();
        let upd = store
            .try_get_table_row_by_logical_id("items", EntityId::new(r1))
            .unwrap()
            .expect("");
        let uid = upd.id.raw();
        assert_eq!(upd.logical_id().raw(), r1);
        assert_ne!(uid, r1);
        let row3 = snap_rows(&owner_coord, &owner_rt, &wire)
            .into_iter()
            .find(|r| r.entity_id != uid)
            .expect("");
        let bytes = UnifiedStore::serialize_entity(&upd, store.format_version());
        let suffix = vec![
            dml("items", 3, ChangeOperation::Update, uid, Some(bytes)),
            dml("items", 4, ChangeOperation::Delete, r2, None),
            ChangeRecord { lsn: 5, ..row3 },
        ];

        let mp1 = p("dml-mirror-cross.rdb");
        let (_, peer, _) = seeded_mirror(&mp1, ddl, &init, Some(rng.clone()), 1);
        let held = range_position_hash(&init[1]);
        let req = full_probe("items", 5, true);
        let probed = recover(&peer, req.clone());
        assert_eq!(probed.position_lsn, 2);
        assert_eq!(probed.position_hash, held);
        let cross: Vec<_> = suffix.iter().cloned().map(|r| r.with_term(2)).collect();
        peer.supervisor.persist_self_vote_and_term(2).unwrap();
        let creq = pos_resume(req_with(req.clone(), |r| r.term = 2), 2, held, &cross);
        assert!(!recover(&peer, creq).applied);
        assert!(peer.range_install_incomplete("items", 0));

        let mp2 = p("dml-mirror-same.rdb");
        let (m_same, p_same, _) = seeded_mirror(&mp2, ddl, &init, Some(rng), 1);
        let reply = recover(&p_same, pos_resume(req, 2, held, &suffix));
        assert_eq!((reply.applied, reply.rows), (true, 3));
        assert!(!p_same.range_install_incomplete("items", 0));
        assert_eq!(p_same.evicted_range_rows_total(), 0);
        assert_eq!(p_same.local_range_applied_lsn("items", 0), 5);

        let rows = m_same.exec(r#"SELECT id, val FROM "items" ORDER BY id"#);
        let recs = &rows.result.records;
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(recs[0].get("val"), Some(&Value::Integer(111)));
        assert_eq!(recs[1].get("id"), Some(&Value::Integer(3)));
        assert_eq!(recs[1].get("val"), Some(&Value::Integer(30)));

        let doc_ddl = "CREATE DOCUMENT notes";
        let d_ins = [r#"INSERT INTO notes DOCUMENT VALUES ({"id":"d1","text":"v1"})"#];
        let (doc_rt, doc_c, doc_w, mut d_init) =
            owner_full_snap(&p("doc-owner.rdb"), doc_ddl, "notes", &d_ins);
        assert_eq!(d_init.len(), 1);
        d_init[0].lsn = 1;
        let d1 = d_init[0].entity_id;

        doc_rt.exec(r#"INSERT INTO notes DOCUMENT VALUES ({"id":"d2","text":"v2"})"#);
        let doc2 = snap_rows(&doc_c, &doc_rt, &doc_w)
            .into_iter()
            .find(|r| r.entity_id != d1)
            .expect("");
        let d_suf = vec![
            ChangeRecord { lsn: 2, ..doc2 },
            dml("notes", 3, ChangeOperation::Delete, d1, None),
        ];
        let d_rng = doc_w.to_range_ownership().unwrap();
        let dp = p("doc-mirror.rdb");
        let (d_mir, d_peer, _) = seeded_mirror(&dp, doc_ddl, &d_init, Some(d_rng), 1);
        let dh = range_position_hash(&d_init[0]);
        let d_req = full_probe("notes", 3, true);
        let d_rep = recover(&d_peer, pos_resume(d_req, 1, dh, &d_suf));
        assert_eq!((d_rep.applied, d_rep.rows), (true, 2));
        assert_eq!(d_peer.evicted_range_rows_total(), 0);
        assert_eq!(exec_count(&d_mir, "SELECT body FROM notes"), 1);
    }

    #[test]
    fn timeseries_snapshot_and_batch_interner_preserve_all_series_and_tags_at_scale() {
        let dir = tempfile::tempdir().unwrap();
        let owner_rt = open_ddl(dir.path().join("ts-scale-owner.rdb"), TS_DDL);
        for batch in 0..20 {
            let values: Vec<_> = (0..50)
                .map(|off| {
                    let idx = batch * 50 + off;
                    let host = idx % 100;
                    let env = if host % 2 == 0 { "prod" } else { "staging" };
                    let ts = 1_796_601_600_000_000_000u64 + idx as u64 * 1_000_000;
                    format!(r#"('cpu',{idx},{{"host":"h{host}","env":"{env}"}},{ts})"#)
                })
                .collect();
            owner_rt.exec(&format!(
                "INSERT INTO cloud_metrics (metric,value,tags,timestamp) VALUES {}",
                values.join(",")
            ));
        }

        let (owner_coord, base_lower, _) = two_mirrored_ranges(owner_rt.clone());
        let w = full_wire(&base_lower, "cloud_metrics");
        let snap = snap_rows(&owner_coord, &owner_rt, &w);
        assert_eq!(snap.len(), 1_000);

        let target = open_ddl(dir.path().join("ts-scale-target.rdb"), TS_DDL);
        let a = auth(1, 1);
        let req = ClusterRangeBatchRequest {
            collection: "cloud_metrics".into(),
            range_id: 0,
            term: 1,
            ownership_epoch: 1,
            owner_id: "node-1".into(),
            snapshot_watermark_lsn: 1_000,
            ..Default::default()
        };
        let max_b = crate::transport::grpc_max_message_bytes();
        let mut chunks = 0usize;
        for b in snapshot_batches::stream(snap, req, max_b).unwrap() {
            let dec = decode_change_batch_binary(&b.unwrap().change_records_binary).unwrap();
            LogicalChangeApplier::new(chunks as u64 * 512)
                .apply_fenced_batch(&target.db(), &dec, ApplyMode::Replica, Some(&a))
                .unwrap();
            chunks += 1;
        }
        assert_eq!(chunks, 2);
        for (wc, exp) in [
            ("", 1_000),
            (" WHERE tags.host = 'h42'", 10),
            (" WHERE tags.env = 'prod'", 500),
        ] {
            let q = format!("SELECT metric FROM cloud_metrics{wc}");
            assert_eq!(exec_count(&target, &q), exp);
        }
    }

    #[test]
    fn recovery_wal_retains_large_burst_for_iterative_pre_cutover_delta_convergence() {
        let mut wal = RecoveryWal::default();
        let (ep, t, bsz, nb) = (2u64, 5u64, 100u64, 60u64);
        let ins = ChangeOperation::Insert;
        for bi in 0..nb {
            let recs: Vec<_> = (1..=bsz)
                .map(|off| {
                    let lsn = bi * bsz + off;
                    let mut r = dml("logs", lsn, ins, lsn, Some(vec![1, 2, 3, 4]));
                    (r.term, r.timestamp, r.range_id, r.ownership_epoch) =
                        (t, lsn, Some(3), Some(ep));
                    r
                })
                .collect();
            wal.retain(&recs, Arc::new(vec![0u8; 256]), false);
        }
        let sum = |d: &[(u32, Arc<Vec<u8>>)]| d.iter().map(|(c, _)| u64::from(*c)).sum::<u64>();
        let full = wal.delta_after("logs", 3, ep, t, 0, 6_000).expect("");
        assert_eq!(sum(&full), 6_000);
        assert_eq!(full.len(), 60);
        let mut total = 0u64;
        for (from, to) in [(0, 4_000), (4_000, 5_900), (5_900, 6_000)] {
            total += sum(&wal.delta_after("logs", 3, ep, t, from, to).expect(""));
        }
        assert_eq!(total, 6_000);
    }

    #[test]
    fn sibling_tail_fetch_b42_to_c41_converges_before_promotion_without_loss() {
        let dir = tempfile::tempdir().expect("");
        let (ep, t) = (3u64, 7u64);
        let recs: Vec<_> = (1..=42u64)
            .map(|l| mirror_row(l, ep).with_term(t))
            .collect();
        let a = auth(t, ep);
        let (h41, h42) = (
            range_position_hash(&recs[40]),
            range_position_hash(&recs[41]),
        );
        for coalesced in [false, true] {
            let p = dir
                .path()
                .join(format!("sibling-c-converge-{coalesced}.rdb"));
            let rt = open_ddl(p, KV_DDL);
            let ap = LogicalChangeApplier::new(0);
            ap.apply_range_batch(&rt.db(), &recs[..41], &a).expect("");
            assert_eq!(ap.last_applied_lsn(), 41);
            assert!(!has_row(&rt, "kv", 42));

            let donor_wal = if coalesced {
                wal_with(&recs[40..42], true)
            } else {
                let mut w = wal_with(&recs[40..41], true);
                retain_rows(&mut w, &recs[41..42], true);
                w
            };
            let b = sib("node-b", ep, t, 42, Some(h42));
            let c = sib("node-c", ep, t, 41, Some(h41));
            let plan = plan_c(&[b, c]).expect("");
            assert_eq!(
                plan,
                SiblingTailFetchPlan::FetchRequired {
                    collection: "kv".to_owned(),
                    range_id: 0,
                    candidate_node_id: "node-c".to_owned(),
                    donor_node_id: "node-b".to_owned(),
                    ownership_epoch: ep,
                    candidate_term: t,
                    donor_term: t,
                    from_lsn: 41,
                    through_lsn: 42,
                    expected_tail_hash_blake3: Some(h42),
                }
            );
            let out = fetch_and_apply_sibling_tail(&plan, &donor_wal, &rt.db(), &ap).expect("");
            assert_eq!(out, outcome_c(Some("node-b"), 1, t, 42, Some(h42)));
            assert_eq!(ap.last_applied_lsn(), 42);
            assert_eq!(ap.last_applied_term(), t);
            assert!(has_row(&rt, "kv", 42));

            let cur = rt.db().store().range_cursor("kv", 0).expect("").expect("");
            assert_eq!((cur.epoch, cur.term, cur.lsn), (ep, t, 42));
            assert_eq!(cur.tail, Some(h42));

            let q = rt.exec(r#"SELECT id FROM "kv" WHERE id = 42"#);
            assert_eq!(q.result.records.len(), 1);
            assert_eq!(q.result.records[0].get("id"), Some(&Value::Integer(42)));
        }
    }

    #[test]
    fn sibling_tail_fetch_already_equal_is_zero_op_fast_path() {
        let rt = kv_mem();
        let h42 = range_position_hash(&mirror_row(42, 2).with_term(5));
        let (b, c) = (
            sib("node-b", 2, 5, 42, Some(h42)),
            sib("node-c", 2, 5, 42, Some(h42)),
        );
        let plan = plan_c(&[b, c]).expect("");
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
        let ap = LogicalChangeApplier::new(42);
        let empty = RecoveryWal::default();
        let out = fetch_and_apply_sibling_tail(&plan, &empty, &rt.db(), &ap).expect("");
        assert_eq!(out, outcome_c(None, 0, 5, 42, None));
        assert_eq!(ap.last_applied_lsn(), 42);
    }

    #[test]
    fn sibling_tail_fetch_donor_gap_or_truncated_wal_fails_closed_without_corrupting_candidate() {
        let rt = kv_mem();
        let (ep, t) = (1u64, 1u64);
        let recs: Vec<_> = (1..=42u64)
            .map(|l| mirror_row(l, ep).with_term(t))
            .collect();
        let ap = LogicalChangeApplier::new(0);
        ap.apply_range_batch(&rt.db(), &recs[..40], &auth(t, ep))
            .expect("");
        let mut gapped = sib("node-b", ep, t, 42, None);
        gapped.gap_free = false;
        let c = sib("node-c", ep, t, 40, None);
        assert_eq!(
            plan_c(&[gapped, c.clone()]),
            Err(SiblingErr::ReplicaHasGap {
                node_id: "node-b".to_owned(),
                applied_lsn: 42
            })
        );
        let plan = plan_c(&[sib("node-b", ep, t, 42, None), c]).expect("");
        let trunc = wal_with(&recs[41..42], true);
        let err = fetch_and_apply_sibling_tail(&plan, &trunc, &rt.db(), &ap)
            .expect_err("truncated donor WAL must fail closed");
        assert_eq!(
            err,
            SiblingErr::DonorDeltaUnavailable {
                donor_node_id: "node-b".to_owned(),
                collection: "kv".to_owned(),
                range_id: 0,
                from_lsn: 40,
                target_lsn: 42,
            }
        );
        assert_eq!(ap.last_applied_lsn(), 40);
        assert_eq!(rt.db().store().get_collection("kv").expect("").count(), 40);
        assert!(!has_row(&rt, "kv", 42));
    }

    #[test]
    fn sibling_tail_fetch_term_regression_and_checksum_corruption_fail_closed() {
        let rt = kv_mem();
        let ep = 2u64;
        let (rec41, rec42_t3, rec42_t4) = (
            mirror_row(41, ep).with_term(3),
            mirror_row(42, ep).with_term(3),
            mirror_row(42, ep).with_term(4),
        );
        let ap = LogicalChangeApplier::new(40);
        ap.apply_range_batch(&rt.db(), one(&rec41), &auth(3, ep))
            .expect("");
        assert_eq!(ap.last_applied_lsn(), 41);
        let (b_div, c_div) = (
            sib("node-b", ep, 4, 42, None),
            sib("node-c", ep, 3, 45, None),
        );
        assert!(matches!(
            plan_c(&[b_div, c_div]),
            Err(SiblingErr::TermRegression { .. })
        ));

        let b_ok = sib("node-b", ep, 4, 42, Some(range_position_hash(&rec42_t4)));
        let c_ok = sib("node-c", ep, 3, 41, Some(range_position_hash(&rec41)));
        let plan = plan_c(&[b_ok, c_ok]).expect("");
        let stale = wal_with(&[rec42_t3], true);
        let res = fetch_and_apply_sibling_tail(&plan, &stale, &rt.db(), &ap);
        assert!(matches!(res, Err(SiblingErr::TermRegression { .. })));
        assert_eq!(ap.last_applied_lsn(), 41);
        let good = wal_with(&[rec42_t4], true);
        let delta = good.frame_sibling_tail_delta(&plan).expect("").expect("");

        let mut bad_payload = delta.clone();
        bad_payload.framed_wal[0] ^= 0xff;
        let res = apply_sibling_tail_delta(&plan, Some(&bad_payload), &rt.db(), &ap);
        assert!(matches!(res, Err(SiblingErr::ChecksumMismatch { .. })));
        let mut bad_tail = delta;
        bad_tail.tail_hash_blake3[0] ^= 0x01;
        let res = apply_sibling_tail_delta(&plan, Some(&bad_tail), &rt.db(), &ap);
        assert!(matches!(res, Err(SiblingErr::ChecksumMismatch { .. })));
        assert_eq!(ap.last_applied_lsn(), 41);
        assert!(!has_row(&rt, "kv", 42));
    }
}
