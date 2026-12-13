//! First-cut cross-range transaction and read behaviour (issue #1002, PRD #987).
//!
//! Once a collection is split into independently-owned ranges (issue #989's
//! catalog, routed by [`plan_route`](ShardOwnershipCatalog::plan_route)), a
//! single client operation can touch keys that land in *different* ranges — and,
//! in a multi-writer cluster, those ranges can be owned by *different writers*.
//! This module is the request-layer gate that decides what the first multi-writer
//! cut is allowed to do with such an operation. It deliberately refuses to
//! pretend a cross-writer operation is globally atomic or globally
//! snapshot-consistent when nothing underneath guarantees it.
//!
//! Three decisions live here, all pure reads of the [`ShardOwnershipCatalog`]:
//!
//! * **Write transactions** ([`plan_write_transaction`]). Resolve every targeted
//!   key to its owning range and group by writer. A transaction confined to a
//!   *single* writer (even one that spans several of that writer's own ranges)
//!   commits on that owner and is admitted. A transaction whose keys span ranges
//!   owned by *different* writers has no atomic-commit path in this cut, so it is
//!   rejected with [`WriteTransactionReject::CrossRange`] naming every writer
//!   involved — a clear "unsupported" contract rather than a silent partial
//!   commit.
//!
//! * **Explicit bounded read fanout** ([`plan_read_fanout`]). A best-effort read
//!   may span range owners only when the caller opts into fanout and supplies a
//!   budget. The plan collects one [`ReadLeg`] per owner and returns
//!   [`ReadFanoutTrace`] metadata so the transport can expose participating
//!   owners/ranges instead of hiding a scatter query. This is explicitly *not* a
//!   globally consistent snapshot — each leg observes its owner at whatever point
//!   it happens to be at — and the type name says so.
//!
//! * **Consistent / transactional reads** ([`plan_consistent_read`]). A read that
//!   must look globally consistent needs a safe snapshot point that covers every
//!   range it touches. The caller supplies a [`GlobalReadWatermark`]; the plan
//!   pins each leg to that range's watermark. With no snapshot the request fails
//!   with [`ConsistentReadReject::NoSafeSnapshot`]; with a snapshot that is
//!   missing a targeted range it fails with [`ConsistentReadReject::WatermarkGap`].
//!   Either way the caller learns it cannot get a consistent answer rather than
//!   getting an inconsistent one dressed up as consistent.
//!
//! Like the rest of the cluster module this is a pure decision layer with no I/O:
//! it maps a catalog plus a set of [`KeyTarget`]s to an intent, so the
//! cross-range contract is exercised deterministically. The transport that
//! actually fans the legs out and the storage that admits each write are layered
//! on top.

use std::collections::BTreeMap;

use super::identity::NodeIdentity;
use super::ownership::{CollectionId, OwnershipEpoch, RangeId, ShardOwnershipCatalog};
use super::ownership_transition::CommitWatermark;

/// One `(collection, key)` a cross-range operation touches.
///
/// A transaction or multi-key read is just a set of these; the catalog resolves
/// each to its owning range to decide whether the operation crosses writers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTarget {
    collection: CollectionId,
    key: Vec<u8>,
}

impl KeyTarget {
    pub fn new(collection: CollectionId, key: impl Into<Vec<u8>>) -> Self {
        Self {
            collection,
            key: key.into(),
        }
    }

    pub fn collection(&self) -> &CollectionId {
        &self.collection
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }
}

/// A targeted key resolved to the range that owns it — the catalog read every
/// cross-range decision is built from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTarget {
    collection: CollectionId,
    key: Vec<u8>,
    range_id: RangeId,
    owner: NodeIdentity,
    epoch: OwnershipEpoch,
}

impl ResolvedTarget {
    accessors! {
        collection: &CollectionId,
        key: &[u8],
        range_id: RangeId,
        owner: &NodeIdentity,
        epoch: OwnershipEpoch,
    }
}

/// A range a writer owns that an operation touches, with the epoch the caller
/// must fence each write under (the same epoch
/// [`admit_public_write`](ShardOwnershipCatalog::admit_public_write) checks).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeParticipant {
    collection: CollectionId,
    range_id: RangeId,
    epoch: OwnershipEpoch,
}

impl RangeParticipant {
    accessors! {
        collection: &CollectionId,
        range_id: RangeId,
        epoch: OwnershipEpoch,
    }
}

/// One writer's participation in a cross-range write transaction: the writer and
/// the distinct ranges of theirs the transaction touches. Used both as the
/// admitted single-writer plan and, in the rejection, to name each writer the
/// transaction would have had to coordinate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterParticipation {
    writer: NodeIdentity,
    ranges: Vec<RangeParticipant>,
}

impl WriterParticipation {
    pub fn writer(&self) -> &NodeIdentity {
        &self.writer
    }

    pub fn ranges(&self) -> &[RangeParticipant] {
        &self.ranges
    }
}

/// An admitted single-writer write transaction: every targeted key resolves to a
/// range owned by the *same* writer, so the transaction commits atomically on
/// that owner. Carries each participating range so the caller fences every write
/// at the right epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteTransactionPlan {
    participation: WriterParticipation,
}

impl WriteTransactionPlan {
    /// The single writer that owns every range the transaction touches.
    pub fn writer(&self) -> &NodeIdentity {
        self.participation.writer()
    }

    /// The distinct ranges (with fencing epochs) the transaction writes.
    pub fn ranges(&self) -> &[RangeParticipant] {
        self.participation.ranges()
    }
}

/// An admitted exact claim: every candidate key resolves to one writer, so that
/// owner is the only member allowed to choose the winners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactClaimPlan {
    participation: WriterParticipation,
}

impl ExactClaimPlan {
    /// The single writer that owns every candidate range.
    pub fn writer(&self) -> &NodeIdentity {
        self.participation.writer()
    }

    /// The distinct ranges (with fencing epochs) the claim may inspect.
    pub fn ranges(&self) -> &[RangeParticipant] {
        self.participation.ranges()
    }
}

/// Why a write transaction could not be planned in the first multi-writer cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteTransactionReject {
    /// The transaction named no targets — there is nothing to commit.
    Empty,
    /// A targeted key resolves to no range of its collection; routing is stale or
    /// the collection is not yet placed. The caller must refresh its catalog.
    Unroutable {
        collection: CollectionId,
        key: Vec<u8>,
    },
    /// The transaction's keys span ranges owned by **different writers**. There is
    /// no atomic cross-writer commit path in this cut, so the transaction is
    /// rejected rather than committed partially. Carries every writer involved (in
    /// identity order) so the caller sees exactly which owners it straddled.
    CrossRange { writers: Vec<WriterParticipation> },
}

fn write_writer_list(
    f: &mut std::fmt::Formatter<'_>,
    writers: &[WriterParticipation],
) -> std::fmt::Result {
    for (i, w) in writers.iter().enumerate() {
        if i > 0 {
            write!(f, ", ")?;
        }
        write!(f, "{} owns ", w.writer())?;
        for (j, r) in w.ranges().iter().enumerate() {
            if j > 0 {
                write!(f, "+")?;
            }
            write!(f, "{}/{}", r.collection(), r.range_id())?;
        }
    }
    Ok(())
}

impl std::fmt::Display for WriteTransactionReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "write transaction names no targets"),
            Self::Unroutable { collection, key } => write!(
                f,
                "no range of collection {collection} covers key {} — re-resolve routing",
                DisplayKey(key)
            ),
            Self::CrossRange { writers } => {
                write!(
                    f,
                    "cross-range write transaction spans {} writers and is unsupported: ",
                    writers.len()
                )?;
                write_writer_list(f, writers)
            }
        }
    }
}

impl std::error::Error for WriteTransactionReject {}

/// Why an exact claim could not be planned in the first cluster contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactClaimReject {
    /// The claim named no candidate keys.
    Empty,
    /// A candidate key resolves to no range of its collection.
    Unroutable {
        collection: CollectionId,
        key: Vec<u8>,
    },
    /// Candidate keys span ranges owned by different writers. Exact claim needs
    /// one authority to decide all winners, so this is explicitly unsupported in
    /// the first cluster contract.
    CrossOwner { writers: Vec<WriterParticipation> },
}

impl std::fmt::Display for ExactClaimReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "exact claim names no candidate targets"),
            Self::Unroutable { collection, key } => write!(
                f,
                "no range of collection {collection} covers claim candidate key {} — re-resolve routing",
                DisplayKey(key)
            ),
            Self::CrossOwner { writers } => {
                write!(
                    f,
                    "cross-owner exact claim spans {} writers and is unsupported in the first cluster contract: ",
                    writers.len()
                )?;
                write_writer_list(f, writers)
            }
        }
    }
}

impl std::error::Error for ExactClaimReject {}

/// One owner's leg of a read: the owner and the resolved targets to read there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadLeg {
    owner: NodeIdentity,
    targets: Vec<ResolvedTarget>,
}

impl ReadLeg {
    pub fn owner(&self) -> &NodeIdentity {
        &self.owner
    }

    pub fn targets(&self) -> &[ResolvedTarget] {
        &self.targets
    }
}

/// The explicit policy a caller supplies before a read may fan out.
///
/// The default posture is [`SingleOwnerOnly`](Self::SingleOwnerOnly): a read that
/// would cross owners is rejected before execution. To scatter, a caller must
/// choose [`ExplicitFanout`](Self::ExplicitFanout) and provide a
/// [`ReadFanoutBudget`]. That is the ADR 0055 contract in code: no hidden,
/// unbounded fanout path for cold-cache or missing-shard-key query shapes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadFanoutPolicy {
    /// Only reads that resolve to one owner are admitted.
    #[default]
    SingleOwnerOnly,
    /// Cross-owner fanout is allowed, bounded, and marked with partial-result
    /// policy for the executor/transport.
    ExplicitFanout {
        budget: ReadFanoutBudget,
        allow_partial: bool,
    },
}

impl ReadFanoutPolicy {
    pub fn single_owner_only() -> Self {
        Self::SingleOwnerOnly
    }

    pub fn explicit(budget: ReadFanoutBudget) -> Self {
        Self::ExplicitFanout {
            budget,
            allow_partial: false,
        }
    }

    pub fn allowing_partial(mut self) -> Self {
        if let Self::ExplicitFanout {
            ref mut allow_partial,
            ..
        } = self
        {
            *allow_partial = true;
        }
        self
    }
}

/// Hard caps for one explicit best-effort read fanout plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadFanoutBudget {
    max_owners: usize,
    max_ranges: usize,
    max_targets: usize,
}

impl ReadFanoutBudget {
    pub fn new(max_owners: usize, max_ranges: usize, max_targets: usize) -> Self {
        Self {
            max_owners,
            max_ranges,
            max_targets,
        }
    }

    accessors! {
        max_owners: usize,
        max_ranges: usize,
        max_targets: usize,
    }
}

impl Default for ReadFanoutBudget {
    fn default() -> Self {
        Self {
            max_owners: 8,
            max_ranges: 64,
            max_targets: 512,
        }
    }
}

/// Observable metadata for a best-effort fanout plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadFanoutTrace {
    target_count: usize,
    owner_count: usize,
    range_count: usize,
    partial_allowed: bool,
}

impl ReadFanoutTrace {
    accessors! {
        target_count: usize,
        owner_count: usize,
        range_count: usize,
        partial_allowed: bool,
    }
}

/// A simple, best-effort cross-range read split into one [`ReadLeg`] per owner.
///
/// **Not** a globally consistent snapshot: each leg observes its owner at
/// whatever point that owner is at when it answers, so two legs may reflect
/// different moments in time. For a globally consistent answer use
/// [`plan_consistent_read`](ShardOwnershipCatalog::plan_consistent_read).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadFanout {
    legs: Vec<ReadLeg>,
    trace: ReadFanoutTrace,
}

impl ReadFanout {
    /// One leg per distinct owner, in identity order.
    pub fn legs(&self) -> &[ReadLeg] {
        &self.legs
    }

    /// Observable fanout metadata the executor/transport should trace.
    pub fn trace(&self) -> ReadFanoutTrace {
        self.trace
    }

    /// Whether the read touches more than one range.
    pub fn is_cross_range(&self) -> bool {
        self.trace.range_count > 1
    }
}

/// Why a simple read fanout could not be planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFanoutReject {
    /// The read named no targets.
    Empty,
    /// A targeted key resolves to no range of its collection.
    Unroutable {
        collection: CollectionId,
        key: Vec<u8>,
    },
    /// The read would cross owners, but the caller did not explicitly opt into
    /// fanout.
    FanoutNotExplicit { owners: Vec<NodeIdentity> },
    /// The request named more targets than the fanout budget permits.
    TargetBudgetExceeded { requested: usize, max: usize },
    /// The plan would contact more owners than the fanout budget permits.
    OwnerBudgetExceeded { requested: usize, max: usize },
    /// The plan would touch more ranges than the fanout budget permits.
    RangeBudgetExceeded { requested: usize, max: usize },
}

impl std::fmt::Display for ReadFanoutReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "read fanout names no targets"),
            Self::Unroutable { collection, key } => write!(
                f,
                "no range of collection {collection} covers key {} — re-resolve routing",
                DisplayKey(key)
            ),
            Self::FanoutNotExplicit { owners } => {
                write!(
                    f,
                    "read would fan out to {} owners but fanout was not explicit: ",
                    owners.len()
                )?;
                for (i, owner) in owners.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{owner}")?;
                }
                Ok(())
            }
            Self::TargetBudgetExceeded { requested, max } => write!(
                f,
                "read fanout targets {requested} keys, exceeding budget {max}"
            ),
            Self::OwnerBudgetExceeded { requested, max } => write!(
                f,
                "read fanout would contact {requested} owners, exceeding budget {max}"
            ),
            Self::RangeBudgetExceeded { requested, max } => write!(
                f,
                "read fanout would touch {requested} ranges, exceeding budget {max}"
            ),
        }
    }
}

impl std::error::Error for ReadFanoutReject {}

/// A safe snapshot point for a globally consistent cross-range read: a commit
/// watermark per `(collection, range)` that the read pins itself to.
///
/// This is the "explicit safe snapshot/watermark path" the issue requires before
/// a cross-range read may claim to be consistent. A consistent read must find a
/// watermark here for **every** range it touches; a missing entry means the
/// snapshot does not cover that range and the read cannot be served consistently.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GlobalReadWatermark {
    marks: BTreeMap<(CollectionId, RangeId), CommitWatermark>,
}

impl GlobalReadWatermark {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pin `range`'s safe read point to `watermark` (builder form).
    pub fn with(
        mut self,
        collection: CollectionId,
        range_id: RangeId,
        watermark: CommitWatermark,
    ) -> Self {
        self.marks.insert((collection, range_id), watermark);
        self
    }

    /// Record `range`'s safe read point.
    pub fn insert(
        &mut self,
        collection: CollectionId,
        range_id: RangeId,
        watermark: CommitWatermark,
    ) {
        self.marks.insert((collection, range_id), watermark);
    }

    /// The pinned watermark for a range, or `None` if the snapshot does not cover
    /// it.
    pub fn covers(&self, collection: &CollectionId, range_id: RangeId) -> Option<CommitWatermark> {
        self.marks.get(&(collection.clone(), range_id)).copied()
    }
}

/// One owner's leg of a consistent read: each resolved target paired with the
/// safe watermark its range is pinned to for this snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsistentReadLeg {
    owner: NodeIdentity,
    targets: Vec<PinnedTarget>,
}

impl ConsistentReadLeg {
    pub fn owner(&self) -> &NodeIdentity {
        &self.owner
    }

    pub fn targets(&self) -> &[PinnedTarget] {
        &self.targets
    }
}

/// A resolved target pinned to the safe read watermark of its range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedTarget {
    target: ResolvedTarget,
    watermark: CommitWatermark,
}

impl PinnedTarget {
    pub fn target(&self) -> &ResolvedTarget {
        &self.target
    }

    pub fn watermark(&self) -> CommitWatermark {
        self.watermark
    }
}

/// A globally consistent cross-range read, pinned to a safe snapshot covering
/// every range it touches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsistentReadPlan {
    legs: Vec<ConsistentReadLeg>,
}

impl ConsistentReadPlan {
    /// One leg per distinct owner, in identity order, each pinned to its range's
    /// safe watermark.
    pub fn legs(&self) -> &[ConsistentReadLeg] {
        &self.legs
    }
}

/// Why a consistent cross-range read could not be planned.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConsistentReadReject {
    /// The read named no targets.
    #[error("consistent read names no targets")]
    Empty,
    /// A targeted key resolves to no range of its collection.
    #[error(
        "no range of collection {collection} covers key {} — re-resolve routing",
        DisplayKey(key)
    )]
    Unroutable {
        collection: CollectionId,
        key: Vec<u8>,
    },
    /// No safe snapshot was supplied. A cross-range read cannot be served
    /// consistently without a global watermark, so the request fails clearly
    /// rather than silently degrading to a best-effort fanout.
    #[error(
        "consistent cross-range read requires a global safe snapshot/watermark, none supplied"
    )]
    NoSafeSnapshot,
    /// The supplied snapshot does not cover a targeted range, so the read cannot
    /// be pinned to a single safe point across all of its ranges.
    #[error(
        "safe snapshot does not cover {collection}/{range_id}; cannot serve a consistent read"
    )]
    WatermarkGap {
        collection: CollectionId,
        range_id: RangeId,
    },
}

/// Hex-ish key rendering for error messages — keys are arbitrary bytes.
struct DisplayKey<'a>(&'a [u8]);

impl std::fmt::Display for DisplayKey<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "0x")?;
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl ShardOwnershipCatalog {
    /// Resolve every target to its owning range, preserving caller order.
    /// `Err` on the first key no range covers.
    fn resolve_targets(
        &self,
        targets: &[KeyTarget],
    ) -> Result<Vec<ResolvedTarget>, (CollectionId, Vec<u8>)> {
        let mut resolved = Vec::with_capacity(targets.len());
        for t in targets {
            match self.route_shard_key(t.collection(), t.key()) {
                Some(range) => resolved.push(ResolvedTarget {
                    collection: t.collection().clone(),
                    key: t.key().to_vec(),
                    range_id: range.range_id(),
                    owner: range.owner().clone(),
                    epoch: range.epoch(),
                }),
                None => return Err((t.collection().clone(), t.key().to_vec())),
            }
        }
        Ok(resolved)
    }

    fn plan_single_writer(
        &self,
        targets: &[KeyTarget],
    ) -> Result<WriterParticipation, SingleWriterReject> {
        if targets.is_empty() {
            return Err(SingleWriterReject::Empty);
        }
        let resolved = self
            .resolve_targets(targets)
            .map_err(|(collection, key)| SingleWriterReject::Unroutable { collection, key })?;
        let mut writers: Vec<WriterParticipation> = group_by_owner(&resolved)
            .into_iter()
            .map(|(writer, ranges)| WriterParticipation { writer, ranges })
            .collect();
        if writers.len() == 1 {
            Ok(writers.pop().expect("exactly one writer"))
        } else {
            Err(SingleWriterReject::MultipleWriters(writers))
        }
    }

    /// Plan a write transaction over `targets` in the first multi-writer cut
    /// (issue #1002).
    pub fn plan_write_transaction(
        &self,
        targets: &[KeyTarget],
    ) -> Result<WriteTransactionPlan, WriteTransactionReject> {
        self.plan_single_writer(targets)
            .map(|participation| WriteTransactionPlan { participation })
            .map_err(|err| match err {
                SingleWriterReject::Empty => WriteTransactionReject::Empty,
                SingleWriterReject::Unroutable { collection, key } => {
                    WriteTransactionReject::Unroutable { collection, key }
                }
                SingleWriterReject::MultipleWriters(writers) => {
                    WriteTransactionReject::CrossRange { writers }
                }
            })
    }

    /// Plan an exact claim over `targets` in the first cluster contract.
    pub fn plan_exact_claim(
        &self,
        targets: &[KeyTarget],
    ) -> Result<ExactClaimPlan, ExactClaimReject> {
        self.plan_single_writer(targets)
            .map(|participation| ExactClaimPlan { participation })
            .map_err(|err| match err {
                SingleWriterReject::Empty => ExactClaimReject::Empty,
                SingleWriterReject::Unroutable { collection, key } => {
                    ExactClaimReject::Unroutable { collection, key }
                }
                SingleWriterReject::MultipleWriters(writers) => {
                    ExactClaimReject::CrossOwner { writers }
                }
            })
    }

    /// Plan a simple, best-effort read over `targets` (issue #1002, ADR 0055).
    ///
    /// A read that resolves to one owner is admitted under
    /// [`ReadFanoutPolicy::SingleOwnerOnly`]. A read that would contact multiple
    /// owners must use [`ReadFanoutPolicy::ExplicitFanout`] and fit inside the
    /// supplied budget. The returned [`ReadFanoutTrace`] records target, owner,
    /// range, and partial-result policy so a later executor can surface fanout
    /// rather than making it invisible.
    pub fn plan_read_fanout(
        &self,
        targets: &[KeyTarget],
        policy: ReadFanoutPolicy,
    ) -> Result<ReadFanout, ReadFanoutReject> {
        if targets.is_empty() {
            return Err(ReadFanoutReject::Empty);
        }
        if let ReadFanoutPolicy::ExplicitFanout { budget, .. } = policy {
            if targets.len() > budget.max_targets() {
                return Err(ReadFanoutReject::TargetBudgetExceeded {
                    requested: targets.len(),
                    max: budget.max_targets(),
                });
            }
        }
        let resolved = self
            .resolve_targets(targets)
            .map_err(|(collection, key)| ReadFanoutReject::Unroutable { collection, key })?;

        let owners = distinct_owners(&resolved);
        let owner_count = owners.len();
        let range_count = distinct_range_count(&resolved);
        let partial_allowed = match policy {
            ReadFanoutPolicy::SingleOwnerOnly => {
                if owner_count > 1 {
                    return Err(ReadFanoutReject::FanoutNotExplicit { owners });
                }
                false
            }
            ReadFanoutPolicy::ExplicitFanout {
                budget,
                allow_partial,
            } => {
                if owner_count > budget.max_owners() {
                    return Err(ReadFanoutReject::OwnerBudgetExceeded {
                        requested: owner_count,
                        max: budget.max_owners(),
                    });
                }
                if range_count > budget.max_ranges() {
                    return Err(ReadFanoutReject::RangeBudgetExceeded {
                        requested: range_count,
                        max: budget.max_ranges(),
                    });
                }
                allow_partial
            }
        };

        Ok(ReadFanout {
            legs: group_items_by_owner(resolved, |t| t.owner().clone())
                .into_iter()
                .map(|(owner, targets)| ReadLeg { owner, targets })
                .collect(),
            trace: ReadFanoutTrace {
                target_count: targets.len(),
                owner_count,
                range_count,
                partial_allowed,
            },
        })
    }

    /// Plan a globally consistent cross-range read over `targets`, pinned to
    /// `snapshot` (issue #1002).
    pub fn plan_consistent_read(
        &self,
        targets: &[KeyTarget],
        snapshot: Option<&GlobalReadWatermark>,
    ) -> Result<ConsistentReadPlan, ConsistentReadReject> {
        if targets.is_empty() {
            return Err(ConsistentReadReject::Empty);
        }
        let resolved = self
            .resolve_targets(targets)
            .map_err(|(collection, key)| ConsistentReadReject::Unroutable { collection, key })?;

        let snapshot = snapshot.ok_or(ConsistentReadReject::NoSafeSnapshot)?;

        let mut pinned = Vec::with_capacity(resolved.len());
        for target in resolved {
            let watermark = snapshot
                .covers(target.collection(), target.range_id())
                .ok_or_else(|| ConsistentReadReject::WatermarkGap {
                    collection: target.collection().clone(),
                    range_id: target.range_id(),
                })?;
            pinned.push(PinnedTarget { target, watermark });
        }

        Ok(ConsistentReadPlan {
            legs: group_items_by_owner(pinned, |p| p.target().owner().clone())
                .into_iter()
                .map(|(owner, targets)| ConsistentReadLeg { owner, targets })
                .collect(),
        })
    }
}

enum SingleWriterReject {
    Empty,
    Unroutable {
        collection: CollectionId,
        key: Vec<u8>,
    },
    MultipleWriters(Vec<WriterParticipation>),
}

/// Group resolved targets by owner into `(writer, distinct ranges)` pairs, in
/// identity order. Ranges within a writer are deduplicated and ordered by id.
fn group_by_owner(resolved: &[ResolvedTarget]) -> Vec<(NodeIdentity, Vec<RangeParticipant>)> {
    let mut by_owner: BTreeMap<NodeIdentity, BTreeMap<RangeId, RangeParticipant>> = BTreeMap::new();
    for t in resolved {
        by_owner
            .entry(t.owner().clone())
            .or_default()
            .entry(t.range_id())
            .or_insert_with(|| RangeParticipant {
                collection: t.collection().clone(),
                range_id: t.range_id(),
                epoch: t.epoch(),
            });
    }
    by_owner
        .into_iter()
        .map(|(owner, ranges)| (owner, ranges.into_values().collect()))
        .collect()
}

fn group_items_by_owner<T>(
    items: Vec<T>,
    owner_of: impl Fn(&T) -> NodeIdentity,
) -> BTreeMap<NodeIdentity, Vec<T>> {
    let mut by_owner: BTreeMap<NodeIdentity, Vec<T>> = BTreeMap::new();
    for item in items {
        by_owner.entry(owner_of(&item)).or_default().push(item);
    }
    by_owner
}

fn distinct_owners(resolved: &[ResolvedTarget]) -> Vec<NodeIdentity> {
    resolved
        .iter()
        .map(|target| target.owner().clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn distinct_range_count(resolved: &[ResolvedTarget]) -> usize {
    resolved
        .iter()
        .map(|target| (target.collection().clone(), target.range_id()))
        .collect::<std::collections::BTreeSet<_>>()
        .len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ownership::{PlacementMetadata, RangeBound, RangeBounds, ShardKeyMode};

    fn collection(name: &str) -> CollectionId {
        CollectionId::new(name).unwrap()
    }

    fn ident(cn: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(cn).unwrap()
    }

    fn bounds(lower: &[u8], upper: &[u8]) -> RangeBounds {
        RangeBounds::new(RangeBound::key(lower), RangeBound::key(upper)).unwrap()
    }

    fn catalog_with_owners(
        first_owner: &str,
        second_owner: &str,
    ) -> (ShardOwnershipCatalog, CollectionId) {
        let orders = collection("orders");
        let mut catalog = ShardOwnershipCatalog::new();
        for (id, bnds, owner) in [
            (1, bounds(b"a", b"m"), first_owner),
            (
                2,
                RangeBounds::new(RangeBound::key(b"m"), RangeBound::Max).unwrap(),
                second_owner,
            ),
        ] {
            catalog
                .apply_update(super::super::ownership::RangeOwnership::establish(
                    orders.clone(),
                    RangeId::new(id),
                    ShardKeyMode::Ordered,
                    bnds,
                    ident(owner),
                    [ident("CN=replica-1")],
                    PlacementMetadata::with_replication_factor(3),
                ))
                .unwrap();
        }
        (catalog, orders)
    }

    fn target(coll: &CollectionId, key: &[u8]) -> KeyTarget {
        KeyTarget::new(coll.clone(), key.to_vec())
    }

    #[test]
    fn write_transactions_and_exact_claims_enforce_single_writer_boundary() {
        let (same_cat, orders) = catalog_with_owners("CN=node-a", "CN=node-a");
        let multi_range = same_cat
            .plan_write_transaction(&[target(&orders, b"alice"), target(&orders, b"zeb")])
            .unwrap();
        assert_eq!(multi_range.writer(), &ident("CN=node-a"));
        assert_eq!(
            multi_range
                .ranges()
                .iter()
                .map(|r| r.range_id().value())
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(multi_range.ranges()[0].epoch(), OwnershipEpoch::initial());

        let (split_cat, orders) = catalog_with_owners("CN=node-a", "CN=node-b");
        let single_tx = split_cat
            .plan_write_transaction(&[target(&orders, b"alice"), target(&orders, b"bob")])
            .unwrap();
        assert_eq!(
            (
                single_tx.writer(),
                single_tx.ranges().len(),
                single_tx.ranges()[0].range_id()
            ),
            (&ident("CN=node-a"), 1, RangeId::new(1))
        );

        let single_claim = split_cat
            .plan_exact_claim(&[target(&orders, b"alice"), target(&orders, b"bob")])
            .unwrap();
        assert_eq!(
            (
                single_claim.writer(),
                single_claim.ranges().len(),
                single_claim.ranges()[0].range_id()
            ),
            (&ident("CN=node-a"), 1, RangeId::new(1))
        );

        // Cross-writer write tx & exact claim rejected with readable writer-naming messages.
        let tx_err = split_cat
            .plan_write_transaction(&[target(&orders, b"alice"), target(&orders, b"zeb")])
            .unwrap_err();
        match &tx_err {
            WriteTransactionReject::CrossRange { writers } => {
                assert_eq!(writers.len(), 2);
                assert_eq!(
                    (writers[0].writer(), writers[0].ranges()[0].range_id()),
                    (&ident("CN=node-a"), RangeId::new(1))
                );
                assert_eq!(
                    (writers[1].writer(), writers[1].ranges()[0].range_id()),
                    (&ident("CN=node-b"), RangeId::new(2))
                );
            }
            other => panic!("expected CrossRange, got {other:?}"),
        }
        let msg = tx_err.to_string();
        assert!(
            msg.contains("cross-range write transaction")
                && msg.contains("CN=node-a")
                && msg.contains("CN=node-b")
        );

        let claim_err = split_cat
            .plan_exact_claim(&[target(&orders, b"alice"), target(&orders, b"zeb")])
            .unwrap_err();
        match &claim_err {
            ExactClaimReject::CrossOwner { writers } => {
                assert_eq!(writers.len(), 2);
                assert_eq!(
                    (writers[0].writer(), writers[1].writer()),
                    (&ident("CN=node-a"), &ident("CN=node-b"))
                );
            }
            other => panic!("expected CrossOwner, got {other:?}"),
        }
        let cmsg = claim_err.to_string();
        assert!(
            cmsg.contains("cross-owner exact claim") && cmsg.contains("first cluster contract")
        );

        // Empty & unroutable rejections.
        let empty = ShardOwnershipCatalog::new();
        assert_eq!(
            empty.plan_write_transaction(&[]),
            Err(WriteTransactionReject::Empty)
        );
        assert_eq!(
            empty.plan_write_transaction(&[target(&orders, b"x")]),
            Err(WriteTransactionReject::Unroutable {
                collection: orders,
                key: b"x".to_vec()
            })
        );
    }

    #[test]
    fn read_fanout_policy_legs_trace_and_budget_enforcement() {
        let (catalog, orders) = catalog_with_owners("CN=node-a", "CN=node-b");

        // Explicit fanout collects per-owner legs + trace.
        let fanout = catalog
            .plan_read_fanout(
                &[
                    target(&orders, b"alice"),
                    target(&orders, b"zeb"),
                    target(&orders, b"bob"),
                ],
                ReadFanoutPolicy::explicit(ReadFanoutBudget::default()).allowing_partial(),
            )
            .unwrap();
        assert!(fanout.is_cross_range() && fanout.trace().partial_allowed());
        assert_eq!(
            (
                fanout.legs().len(),
                fanout.trace().target_count(),
                fanout.trace().owner_count(),
                fanout.trace().range_count()
            ),
            (2, 3, 2, 2)
        );
        assert_eq!(
            (fanout.legs()[0].owner(), fanout.legs()[0].targets().len()),
            (&ident("CN=node-a"), 2)
        );
        assert_eq!(
            (
                fanout.legs()[1].owner(),
                fanout.legs()[1].targets().len(),
                fanout.legs()[1].targets()[0].key()
            ),
            (&ident("CN=node-b"), 1, &b"zeb"[..])
        );

        // Single-owner single-range & single-owner multi-range reads admitted under SingleOwnerOnly.
        let local = catalog
            .plan_read_fanout(
                &[target(&orders, b"alice"), target(&orders, b"bob")],
                ReadFanoutPolicy::single_owner_only(),
            )
            .unwrap();
        assert!(!local.is_cross_range() && !local.trace().partial_allowed());
        assert_eq!(
            (
                local.legs().len(),
                local.trace().owner_count(),
                local.trace().range_count()
            ),
            (1, 1, 1)
        );

        let (same_cat, _) = catalog_with_owners("CN=node-a", "CN=node-a");
        let same_multi = same_cat
            .plan_read_fanout(
                &[target(&orders, b"alice"), target(&orders, b"zeb")],
                ReadFanoutPolicy::single_owner_only(),
            )
            .unwrap();
        assert!(same_multi.is_cross_range());
        assert_eq!(
            (
                same_multi.trace().owner_count(),
                same_multi.trace().range_count()
            ),
            (1, 2)
        );

        // Implicit cross-owner fanout, budget caps, and unroutable rejections.
        assert_eq!(
            catalog.plan_read_fanout(
                &[target(&orders, b"alice"), target(&orders, b"zeb")],
                ReadFanoutPolicy::single_owner_only()
            ),
            Err(ReadFanoutReject::FanoutNotExplicit {
                owners: vec![ident("CN=node-a"), ident("CN=node-b")]
            })
        );
        assert_eq!(
            catalog.plan_read_fanout(
                &[target(&orders, b"alice"), target(&orders, b"zeb")],
                ReadFanoutPolicy::explicit(ReadFanoutBudget::new(1, 2, 8))
            ),
            Err(ReadFanoutReject::OwnerBudgetExceeded {
                requested: 2,
                max: 1
            })
        );
        assert_eq!(
            catalog.plan_read_fanout(
                &[target(&orders, b"alice"), target(&orders, b"zeb")],
                ReadFanoutPolicy::explicit(ReadFanoutBudget::new(2, 1, 8))
            ),
            Err(ReadFanoutReject::RangeBudgetExceeded {
                requested: 2,
                max: 1
            })
        );
        assert_eq!(
            catalog.plan_read_fanout(
                &[target(&orders, b"alice"), target(&orders, b"bob")],
                ReadFanoutPolicy::explicit(ReadFanoutBudget::new(2, 2, 1))
            ),
            Err(ReadFanoutReject::TargetBudgetExceeded {
                requested: 2,
                max: 1
            })
        );
        assert!(matches!(
            ShardOwnershipCatalog::new().plan_read_fanout(&[target(&orders, b"x")], ReadFanoutPolicy::single_owner_only()),
            Err(ReadFanoutReject::Unroutable { collection, .. }) if collection == orders
        ));
    }

    #[test]
    fn consistent_read_requires_complete_global_snapshot_and_pins_watermarks() {
        let (catalog, orders) = catalog_with_owners("CN=node-a", "CN=node-b");
        let pair = [target(&orders, b"alice"), target(&orders, b"zeb")];

        assert_eq!(
            ShardOwnershipCatalog::new().plan_consistent_read(&[], None),
            Err(ConsistentReadReject::Empty)
        );
        assert_eq!(
            catalog.plan_consistent_read(&pair, None),
            Err(ConsistentReadReject::NoSafeSnapshot)
        );

        let partial = GlobalReadWatermark::new().with(
            orders.clone(),
            RangeId::new(1),
            CommitWatermark::new(1, 100),
        );
        assert_eq!(
            catalog.plan_consistent_read(&pair, Some(&partial)),
            Err(ConsistentReadReject::WatermarkGap {
                collection: orders.clone(),
                range_id: RangeId::new(2)
            })
        );

        let full = partial.with(orders, RangeId::new(2), CommitWatermark::new(1, 250));
        let plan = catalog.plan_consistent_read(&pair, Some(&full)).unwrap();
        assert_eq!(plan.legs().len(), 2);
        assert_eq!(
            (
                plan.legs()[0].owner(),
                plan.legs()[0].targets()[0].watermark()
            ),
            (&ident("CN=node-a"), CommitWatermark::new(1, 100))
        );
        assert_eq!(
            (
                plan.legs()[1].owner(),
                plan.legs()[1].targets()[0].watermark()
            ),
            (&ident("CN=node-b"), CommitWatermark::new(1, 250))
        );
    }
}
