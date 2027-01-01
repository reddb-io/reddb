#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Pure, zero-IO Google F1 online schema change state machine and invariant verifier.
//!
//! # Safety Model (Google F1 Two-Version Invariant)
//!
//! At every point in time across all live leased data nodes in a cluster:
//! 1. At most **two** adjacent schema versions coexist (`max_version - min_version <= 1`).
//! 2. Every pair of states observed on live leased nodes is F1-compatible:
//!    - During `Add`: `Absent -> DeleteOnly -> WriteOnly -> Backfill -> Public`.
//!    - During `Drop`: `Public -> WriteOnly -> DeleteOnly -> Absent`.
//!    - During `Rollback`: `Backfill -> WriteOnly -> DeleteOnly -> Absent`.
//!
//! No phase transition may advance until the lease barrier is satisfied:
//! - **Fast path**: every known data peer has acknowledged `job.schema_version`.
//! - **Partition fallback**: every currently live peer has acknowledged `job.schema_version` AND
//!   `now_ms >= job.lease_barrier_deadline_ms`, guaranteeing any partitioned peer's lease has
//!   expired so it cannot serve writes under a stale schema version.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// Ordered F1 lifecycle state of a schema element (column or secondary index).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaElementState {
    Absent = 0,
    DeleteOnly = 1,
    WriteOnly = 2,
    Backfill = 3,
    Public = 4,
}

impl SchemaElementState {
    /// Monotonic numeric rank (`0..=4`) of this F1 schema element state.
    #[inline]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Absent => 0,
            Self::DeleteOnly => 1,
            Self::WriteOnly => 2,
            Self::Backfill => 3,
            Self::Public => 4,
        }
    }

    /// Returns `true` iff `self` and `other` differ by at most one rank step.
    #[inline]
    pub const fn is_adjacent(self, other: Self) -> bool {
        self.rank().abs_diff(other.rank()) <= 1
    }

    /// Returns `true` iff two live leased nodes may safely coexist in `self` and `other`
    /// under Google F1 schema-change semantics.
    ///
    /// Adjacent states are always compatible. Additionally, `(Public, WriteOnly)` is
    /// F1-compatible during a `Drop` transition (`Public -> WriteOnly`), because `Backfill`
    /// carries the exact same read/write mutation semantics as `WriteOnly` (inserts and deletes
    /// are maintained; queries do not read the element).
    #[inline]
    pub const fn is_f1_compatible(self, other: Self) -> bool {
        self.is_adjacent(other)
            || matches!(
                (self, other),
                (Self::Public, Self::WriteOnly) | (Self::WriteOnly, Self::Public)
            )
    }

    /// Stable snake_case label for logs, metrics, and operator JSON responses.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::DeleteOnly => "delete_only",
            Self::WriteOnly => "write_only",
            Self::Backfill => "backfill",
            Self::Public => "public",
        }
    }
}

impl fmt::Display for SchemaElementState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const _: () = assert!(SchemaElementState::Absent.rank() == 0);
const _: () = assert!(SchemaElementState::DeleteOnly.rank() == 1);
const _: () = assert!(SchemaElementState::WriteOnly.rank() == 2);
const _: () = assert!(SchemaElementState::Backfill.rank() == 3);
const _: () = assert!(SchemaElementState::Public.rank() == 4);
const _: () = assert!(SchemaElementState::Absent.is_adjacent(SchemaElementState::DeleteOnly));
const _: () = assert!(!SchemaElementState::Absent.is_adjacent(SchemaElementState::WriteOnly));
const _: () = assert!(!SchemaElementState::DeleteOnly.is_adjacent(SchemaElementState::Public));

/// Direction of an online schema change job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaChangeDirection {
    Add,
    Drop,
}

impl SchemaChangeDirection {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Add => "add",
            Self::Drop => "drop",
        }
    }

    /// Starting element state before the first F1 phase transition.
    #[inline]
    pub const fn initial_state(self) -> SchemaElementState {
        match self {
            Self::Add => SchemaElementState::Absent,
            Self::Drop => SchemaElementState::Public,
        }
    }

    /// Desired terminal element state upon successful completion.
    #[inline]
    pub const fn target_state(self) -> SchemaElementState {
        match self {
            Self::Add => SchemaElementState::Public,
            Self::Drop => SchemaElementState::Absent,
        }
    }
}

impl fmt::Display for SchemaChangeDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Logical DDL operation executed by an online schema change job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SchemaChangeKind {
    AddColumn {
        column_name: String,
        data_type_sql: String,
        nullable: bool,
        default_sql: Option<String>,
        raw_sql: String,
    },
    DropColumn {
        column_name: String,
        raw_sql: String,
    },
    CreateIndex {
        index_name: String,
        columns: Vec<String>,
        method: String,
        unique: bool,
        predicate_sql: Option<String>,
        raw_sql: String,
    },
    DropIndex {
        index_name: String,
        raw_sql: String,
    },
}

impl SchemaChangeKind {
    /// Original DDL statement associated with this change.
    pub fn raw_sql(&self) -> &str {
        match self {
            Self::AddColumn { raw_sql, .. }
            | Self::DropColumn { raw_sql, .. }
            | Self::CreateIndex { raw_sql, .. }
            | Self::DropIndex { raw_sql, .. } => raw_sql.as_str(),
        }
    }

    /// Name of the column or index being added or dropped.
    pub fn element_name(&self) -> &str {
        match self {
            Self::AddColumn { column_name, .. } | Self::DropColumn { column_name, .. } => {
                column_name.as_str()
            }
            Self::CreateIndex { index_name, .. } | Self::DropIndex { index_name, .. } => {
                index_name.as_str()
            }
        }
    }

    /// Stable snake_case identifier for this schema change kind.
    pub const fn kind_name(&self) -> &'static str {
        match self {
            Self::AddColumn { .. } => "add_column",
            Self::DropColumn { .. } => "drop_column",
            Self::CreateIndex { .. } => "create_index",
            Self::DropIndex { .. } => "drop_index",
        }
    }

    /// Direction implied by this schema change kind.
    pub const fn expected_direction(&self) -> SchemaChangeDirection {
        match self {
            Self::AddColumn { .. } | Self::CreateIndex { .. } => SchemaChangeDirection::Add,
            Self::DropColumn { .. } | Self::DropIndex { .. } => SchemaChangeDirection::Drop,
        }
    }

    /// Whether the `Backfill` phase must scan and backfill existing rows across ranges.
    pub fn requires_backfill(&self) -> bool {
        match self {
            Self::CreateIndex { .. } => true,
            Self::AddColumn { default_sql, .. } => default_sql.is_some(),
            Self::DropColumn { .. } | Self::DropIndex { .. } => false,
        }
    }
}

/// Execution lifecycle status of an online schema change job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaChangeJobStatus {
    Pending,
    Running,
    Cancelling,
    Completed,
    Cancelled,
    Failed,
}

impl SchemaChangeJobStatus {
    /// Returns `true` iff the job will never perform further transitions.
    #[inline]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Cancelling => "cancelling",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for SchemaChangeJobStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Durable resumable backfill progress checkpoint for a single collection range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeBackfillCheckpoint {
    pub range_id: u64,
    pub owner_epoch: u64,
    pub last_entity_id: u64,
    pub rows_scanned: u64,
    pub rows_backfilled: u64,
    pub done: bool,
}

impl RangeBackfillCheckpoint {
    /// Constructs a fresh zero-progress checkpoint for `range_id` at `owner_epoch`.
    pub const fn initial(range_id: u64, owner_epoch: u64) -> Self {
        Self {
            range_id,
            owner_epoch,
            last_entity_id: 0,
            rows_scanned: 0,
            rows_backfilled: 0,
            done: false,
        }
    }
}

/// Durable control-plane state of a single online schema change job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaChangeJob {
    pub job_id: String,
    pub collection: String,
    pub kind: SchemaChangeKind,
    pub direction: SchemaChangeDirection,
    pub schema_version: u64,
    pub state: SchemaElementState,
    pub status: SchemaChangeJobStatus,
    pub lease_barrier_epoch: u64,
    pub phase_started_at_ms: u64,
    pub lease_barrier_deadline_ms: u64,
    pub backfill: BTreeMap<u64, RangeBackfillCheckpoint>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub error: Option<String>,
}

impl SchemaChangeJob {
    /// Returns `true` iff this job has reached a terminal status.
    #[inline]
    pub const fn is_terminal(&self) -> bool {
        self.status.is_terminal()
    }

    /// Returns `true` iff every range in `expected_range_ids` has a completed checkpoint.
    pub fn all_ranges_backfilled(&self, expected_range_ids: &[u64]) -> bool {
        expected_range_ids
            .iter()
            .all(|range_id| self.backfill.get(range_id).is_some_and(|cp| cp.done))
    }

    /// Aggregates `(rows_scanned, rows_backfilled)` across all recorded range checkpoints.
    pub fn backfill_totals(&self) -> (u64, u64) {
        self.backfill
            .values()
            .fold((0u64, 0u64), |(scanned, backfilled), cp| {
                (
                    scanned.saturating_add(cp.rows_scanned),
                    backfilled.saturating_add(cp.rows_backfilled),
                )
            })
    }
}

/// Next state in the Google F1 `Add` progression:
/// `Absent -> DeleteOnly -> WriteOnly -> Backfill -> Public -> None`.
pub const fn next_add_state(state: SchemaElementState) -> Option<SchemaElementState> {
    match state {
        SchemaElementState::Absent => Some(SchemaElementState::DeleteOnly),
        SchemaElementState::DeleteOnly => Some(SchemaElementState::WriteOnly),
        SchemaElementState::WriteOnly => Some(SchemaElementState::Backfill),
        SchemaElementState::Backfill => Some(SchemaElementState::Public),
        SchemaElementState::Public => None,
    }
}

/// Next state in the Google F1 `Drop` progression:
/// `Public -> WriteOnly -> DeleteOnly -> Absent -> None`.
pub const fn next_drop_state(state: SchemaElementState) -> Option<SchemaElementState> {
    match state {
        SchemaElementState::Public => Some(SchemaElementState::WriteOnly),
        SchemaElementState::WriteOnly => Some(SchemaElementState::DeleteOnly),
        SchemaElementState::DeleteOnly => Some(SchemaElementState::Absent),
        SchemaElementState::Backfill | SchemaElementState::Absent => None,
    }
}

/// Next state when safely rolling back a cancelled or failed `Add` schema change:
/// `Backfill -> WriteOnly -> DeleteOnly -> Absent -> None`.
pub const fn next_rollback_state(state: SchemaElementState) -> Option<SchemaElementState> {
    match state {
        SchemaElementState::Backfill => Some(SchemaElementState::WriteOnly),
        SchemaElementState::WriteOnly => Some(SchemaElementState::DeleteOnly),
        SchemaElementState::DeleteOnly => Some(SchemaElementState::Absent),
        SchemaElementState::Public | SchemaElementState::Absent => None,
    }
}

/// Computes the lease-expiry barrier deadline for a phase starting at `phase_started_at_ms`.
///
/// Any peer partitioned before `phase_started_at_ms` is guaranteed to have its cluster lease
/// expired by `phase_started_at_ms + lease_window_ms + lease_safety_margin_ms`.
#[inline]
pub const fn compute_lease_barrier_deadline_ms(
    phase_started_at_ms: u64,
    lease_window_ms: u64,
    lease_safety_margin_ms: u64,
) -> u64 {
    phase_started_at_ms
        .saturating_add(lease_window_ms)
        .saturating_add(lease_safety_margin_ms)
}

/// Evaluates whether the F1 lease barrier for `job.schema_version` is satisfied.
///
/// Rules:
/// 1. Every peer in `live_peers` MUST have acknowledged `>= job.schema_version`. A live peer
///    can actively renew its lease, so we must never advance while it lags behind.
/// 2. **Fast path**: if every peer in `all_data_peers` has acknowledged `>= job.schema_version`,
///    return `true` immediately without waiting for the lease deadline.
/// 3. **Partition fallback**: if one or more peers in `all_data_peers` are unreachable (not in
///    `live_peers`) and have not acknowledged `job.schema_version`, return `true` iff
///    `now_ms >= job.lease_barrier_deadline_ms` so their leases are guaranteed expired.
pub fn lease_barrier_satisfied(
    job: &SchemaChangeJob,
    now_ms: u64,
    all_data_peers: &[String],
    live_peers: &[String],
    acked_peers: &BTreeMap<String, u64>,
) -> bool {
    let peer_acked = |peer_id: &String| -> bool {
        acked_peers
            .get(peer_id)
            .is_some_and(|&ver| ver >= job.schema_version)
    };
    if !live_peers.iter().all(peer_acked) {
        return false;
    }
    if all_data_peers.iter().all(peer_acked) {
        return true;
    }
    now_ms >= job.lease_barrier_deadline_ms
}

/// Violation detected by [`verify_f1_two_version_invariant`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum F1InvariantViolation {
    VersionSpreadExceeded {
        min_node: String,
        min_version: u64,
        max_node: String,
        max_version: u64,
    },
    IncompatibleStates {
        left_node: String,
        left_version: u64,
        left_state: SchemaElementState,
        right_node: String,
        right_version: u64,
        right_state: SchemaElementState,
    },
}

impl fmt::Display for F1InvariantViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::VersionSpreadExceeded {
                min_node,
                min_version,
                max_node,
                max_version,
            } => write!(
                f,
                "F1 two-version invariant violated: node '{min_node}' at v{min_version} and node '{max_node}' at v{max_version} exceed version spread of 1"
            ),
            Self::IncompatibleStates {
                left_node,
                left_version,
                left_state,
                right_node,
                right_version,
                right_state,
            } => write!(
                f,
                "F1 state compatibility violated: node '{left_node}' at (v{left_version}, {left_state}) is incompatible with node '{right_node}' at (v{right_version}, {right_state})"
            ),
        }
    }
}

impl std::error::Error for F1InvariantViolation {}

/// Verifies the Google F1 two-version invariant across all live leased nodes.
///
/// Enforces:
/// 1. `max_version - min_version <= 1`.
/// 2. Every pair of observed live nodes holds F1-compatible [`SchemaElementState`] values
///    (and if two nodes report the exact same version, they must agree on the state).
pub fn verify_f1_two_version_invariant(
    observed: &BTreeMap<String, (u64, SchemaElementState)>,
) -> Result<(), F1InvariantViolation> {
    if observed.len() <= 1 {
        return Ok(());
    }

    let mut min_entry: Option<(&String, u64)> = None;
    let mut max_entry: Option<(&String, u64)> = None;
    for (node, &(version, _)) in observed {
        if min_entry.is_none_or(|(_, min_v)| version < min_v) {
            min_entry = Some((node, version));
        }
        if max_entry.is_none_or(|(_, max_v)| version > max_v) {
            max_entry = Some((node, version));
        }
    }
    if let (Some((min_node, min_version)), Some((max_node, max_version))) = (min_entry, max_entry) {
        if max_version.saturating_sub(min_version) > 1 {
            return Err(F1InvariantViolation::VersionSpreadExceeded {
                min_node: min_node.clone(),
                min_version,
                max_node: max_node.clone(),
                max_version,
            });
        }
    }

    for (idx, (left_node, &(left_version, left_state))) in observed.iter().enumerate() {
        for (right_node, &(right_version, right_state)) in observed.iter().skip(idx + 1) {
            let same_version_mismatch = left_version == right_version && left_state != right_state;
            if same_version_mismatch || !left_state.is_f1_compatible(right_state) {
                return Err(F1InvariantViolation::IncompatibleStates {
                    left_node: left_node.clone(),
                    left_version,
                    left_state,
                    right_node: right_node.clone(),
                    right_version,
                    right_state,
                });
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_job(
        schema_version: u64,
        state: SchemaElementState,
        deadline_ms: u64,
    ) -> SchemaChangeJob {
        SchemaChangeJob {
            job_id: "osc-1".to_owned(),
            collection: "orders".to_owned(),
            kind: SchemaChangeKind::CreateIndex {
                index_name: "idx_orders_email".to_owned(),
                columns: vec!["email".to_owned()],
                method: "btree".to_owned(),
                unique: true,
                predicate_sql: None,
                raw_sql: "CREATE UNIQUE INDEX idx_orders_email ON orders (email)".to_owned(),
            },
            direction: SchemaChangeDirection::Add,
            schema_version,
            state,
            status: SchemaChangeJobStatus::Running,
            lease_barrier_epoch: schema_version,
            phase_started_at_ms: 1_000,
            lease_barrier_deadline_ms: deadline_ms,
            backfill: BTreeMap::new(),
            created_at_ms: 1_000,
            updated_at_ms: 1_000,
            error: None,
        }
    }

    #[test]
    fn add_state_progression_walks_exact_f1_chain() {
        let mut current = SchemaElementState::Absent;
        let mut seen = vec![current];
        while let Some(next) = next_add_state(current) {
            assert!(current.is_adjacent(next));
            assert!(current.is_f1_compatible(next));
            seen.push(next);
            current = next;
        }
        assert_eq!(
            seen,
            vec![
                SchemaElementState::Absent,
                SchemaElementState::DeleteOnly,
                SchemaElementState::WriteOnly,
                SchemaElementState::Backfill,
                SchemaElementState::Public,
            ]
        );
        assert_eq!(next_add_state(SchemaElementState::Public), None);
    }

    #[test]
    fn drop_state_progression_walks_exact_f1_reverse_chain() {
        let mut current = SchemaElementState::Public;
        let mut seen = vec![current];
        while let Some(next) = next_drop_state(current) {
            assert!(current.is_f1_compatible(next));
            seen.push(next);
            current = next;
        }
        assert_eq!(
            seen,
            vec![
                SchemaElementState::Public,
                SchemaElementState::WriteOnly,
                SchemaElementState::DeleteOnly,
                SchemaElementState::Absent,
            ]
        );
        assert_eq!(next_drop_state(SchemaElementState::Absent), None);
        assert_eq!(next_drop_state(SchemaElementState::Backfill), None);
    }

    #[test]
    fn rollback_state_progression_walks_backfill_to_absent() {
        let mut current = SchemaElementState::Backfill;
        let mut seen = vec![current];
        while let Some(next) = next_rollback_state(current) {
            assert!(current.is_adjacent(next));
            assert!(current.is_f1_compatible(next));
            seen.push(next);
            current = next;
        }
        assert_eq!(
            seen,
            vec![
                SchemaElementState::Backfill,
                SchemaElementState::WriteOnly,
                SchemaElementState::DeleteOnly,
                SchemaElementState::Absent,
            ]
        );
        assert_eq!(next_rollback_state(SchemaElementState::Absent), None);
        assert_eq!(next_rollback_state(SchemaElementState::Public), None);
    }

    #[test]
    fn lease_barrier_fast_path_passes_immediately_when_all_peers_ack() {
        let deadline = compute_lease_barrier_deadline_ms(1_000, 10_000, 2_000);
        assert_eq!(deadline, 13_000);
        let job = sample_job(2, SchemaElementState::WriteOnly, deadline);
        let all_peers = vec!["n1".to_owned(), "n2".to_owned(), "n3".to_owned()];
        let live_peers = all_peers.clone();
        let mut acked = BTreeMap::new();
        acked.insert("n1".to_owned(), 2);
        acked.insert("n2".to_owned(), 2);
        assert!(!lease_barrier_satisfied(
            &job,
            1_100,
            &all_peers,
            &live_peers,
            &acked
        ));
        // Even past deadline, an unacked LIVE peer blocks transition because it may renew its lease.
        assert!(!lease_barrier_satisfied(
            &job,
            deadline + 5_000,
            &all_peers,
            &live_peers,
            &acked
        ));
        acked.insert("n3".to_owned(), 2);
        // Once all peers ack, barrier passes immediately even well before deadline.
        assert!(lease_barrier_satisfied(
            &job,
            1_100,
            &all_peers,
            &live_peers,
            &acked
        ));
    }

    #[test]
    fn lease_barrier_waits_for_deadline_when_peer_is_partitioned() {
        let deadline = compute_lease_barrier_deadline_ms(1_000, 10_000, 2_000);
        let job = sample_job(2, SchemaElementState::WriteOnly, deadline);
        let all_peers = vec!["n1".to_owned(), "n2".to_owned(), "n3".to_owned()];
        // n3 is partitioned / unreachable, so only n1 and n2 are live.
        let live_peers = vec!["n1".to_owned(), "n2".to_owned()];
        let mut acked = BTreeMap::new();
        acked.insert("n1".to_owned(), 2);
        acked.insert("n2".to_owned(), 2);
        acked.insert("n3".to_owned(), 1);

        // Before deadline: n3 could still hold a valid pre-partition lease at v1!
        assert!(!lease_barrier_satisfied(
            &job,
            deadline - 1,
            &all_peers,
            &live_peers,
            &acked
        ));
        // At deadline: n3's lease is guaranteed expired, so barrier is satisfied.
        assert!(lease_barrier_satisfied(
            &job,
            deadline,
            &all_peers,
            &live_peers,
            &acked
        ));
    }

    #[test]
    fn compute_lease_barrier_deadline_saturates_on_overflow() {
        assert_eq!(
            compute_lease_barrier_deadline_ms(u64::MAX - 5, 100, 50),
            u64::MAX
        );
    }

    #[test]
    fn verify_f1_two_version_invariant_accepts_adjacent_and_drop_pairs() {
        let mut obs = BTreeMap::new();
        obs.insert("n1".to_owned(), (1, SchemaElementState::DeleteOnly));
        obs.insert("n2".to_owned(), (2, SchemaElementState::WriteOnly));
        assert!(verify_f1_two_version_invariant(&obs).is_ok());

        let mut drop_obs = BTreeMap::new();
        drop_obs.insert("n1".to_owned(), (4, SchemaElementState::Public));
        drop_obs.insert("n2".to_owned(), (5, SchemaElementState::WriteOnly));
        assert!(verify_f1_two_version_invariant(&drop_obs).is_ok());
    }

    #[test]
    fn verify_f1_two_version_invariant_detects_version_spread_and_incompatible_states() {
        let mut wide = BTreeMap::new();
        wide.insert("n1".to_owned(), (1, SchemaElementState::DeleteOnly));
        wide.insert("n2".to_owned(), (3, SchemaElementState::Backfill));
        assert!(matches!(
            verify_f1_two_version_invariant(&wide),
            Err(F1InvariantViolation::VersionSpreadExceeded {
                min_version: 1,
                max_version: 3,
                ..
            })
        ));

        let mut incompatible = BTreeMap::new();
        incompatible.insert("n1".to_owned(), (1, SchemaElementState::Absent));
        incompatible.insert("n2".to_owned(), (2, SchemaElementState::WriteOnly));
        assert!(matches!(
            verify_f1_two_version_invariant(&incompatible),
            Err(F1InvariantViolation::IncompatibleStates {
                left_state: SchemaElementState::Absent,
                right_state: SchemaElementState::WriteOnly,
                ..
            })
        ));

        let mut delete_and_public = BTreeMap::new();
        delete_and_public.insert("n1".to_owned(), (1, SchemaElementState::DeleteOnly));
        delete_and_public.insert("n2".to_owned(), (2, SchemaElementState::Public));
        assert!(matches!(
            verify_f1_two_version_invariant(&delete_and_public),
            Err(F1InvariantViolation::IncompatibleStates { .. })
        ));

        let mut same_ver_conflict = BTreeMap::new();
        same_ver_conflict.insert("n1".to_owned(), (2, SchemaElementState::DeleteOnly));
        same_ver_conflict.insert("n2".to_owned(), (2, SchemaElementState::WriteOnly));
        assert!(matches!(
            verify_f1_two_version_invariant(&same_ver_conflict),
            Err(F1InvariantViolation::IncompatibleStates { .. })
        ));
    }

    #[test]
    fn job_status_and_serde_roundtrip() {
        assert!(!SchemaChangeJobStatus::Pending.is_terminal());
        assert!(!SchemaChangeJobStatus::Running.is_terminal());
        assert!(!SchemaChangeJobStatus::Cancelling.is_terminal());
        assert!(SchemaChangeJobStatus::Completed.is_terminal());
        assert!(SchemaChangeJobStatus::Cancelled.is_terminal());
        assert!(SchemaChangeJobStatus::Failed.is_terminal());

        let mut job = sample_job(3, SchemaElementState::Backfill, 13_000);
        job.backfill.insert(
            7,
            RangeBackfillCheckpoint {
                range_id: 7,
                owner_epoch: 2,
                last_entity_id: 500,
                rows_scanned: 500,
                rows_backfilled: 498,
                done: true,
            },
        );
        assert!(job.all_ranges_backfilled(&[7]));
        assert!(!job.all_ranges_backfilled(&[7, 8]));
        assert_eq!(job.backfill_totals(), (500, 498));

        let encoded = serde_json::to_string(&job).expect("serialize SchemaChangeJob");
        let decoded: SchemaChangeJob =
            serde_json::from_str(&encoded).expect("deserialize SchemaChangeJob");
        assert_eq!(decoded, job);
    }
}
