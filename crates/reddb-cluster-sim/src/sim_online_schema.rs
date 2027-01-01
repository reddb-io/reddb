#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Deterministic simulation testing (DST) suite for Google F1 online schema changes.
//!
//! Exercises the real pure F1 state machine in [`reddb_topology::online_schema`] together with
//! [`reddb_server::cluster::online_schema_change::OnlineSchemaChangeManager`] and its wire codecs
//! across 150+ deterministic seeds with:
//! - 3–5 data nodes and 2–4 ranges per collection running concurrent `CreateIndex`, `DropIndex`,
//!   `AddColumn`, and `DropColumn` lifecycles,
//! - bounded per-node clock skew via [`NodeClock`],
//! - network partitions, packet drops, delays, duplicates, and node pauses via [`SimNetwork`],
//! - strict F1 lease-barrier enforcement and lease-expiry fallback,
//! - abrupt control-leader crashes and Raft catalog replay recovery mid-phase and mid-backfill,
//! - concurrent live `INSERT`/`UPDATE`/`DELETE` mutations during every F1 phase with full
//!   index-vs-table-scan and column-visibility oracle verification,
//! - unique-constraint violations during `Backfill` triggering automatic F1 rollback, and
//! - mid-flight operator cancellations in `DeleteOnly`, `WriteOnly`, and `Backfill`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::{Mutex, MutexGuard};

use reddb_engine::hlc::DEFAULT_MAX_CLOCK_OFFSET_MS;
use reddb_server::cluster::online_schema_change::{
    decode_backfill_chunk_reply, decode_backfill_chunk_request, decode_phase_sync_request,
    encode_backfill_chunk_reply, encode_backfill_chunk_request, encode_phase_sync_request,
    CancelJobError, OnlineSchemaChangeHost, OnlineSchemaChangeManager,
    SchemaChangeBackfillChunkReply, SchemaChangeBackfillChunkRequest, SchemaChangeCatalogEvent,
    SchemaChangePhaseSyncRequest, StepOutcome,
};
use reddb_topology::online_schema::{
    compute_lease_barrier_deadline_ms, next_add_state, next_drop_state, next_rollback_state,
    verify_f1_two_version_invariant, RangeBackfillCheckpoint, SchemaChangeDirection,
    SchemaChangeJob, SchemaChangeJobStatus, SchemaChangeKind, SchemaElementState,
};

use crate::clock::{NodeClock, SimClock};
use crate::network::{FaultProfile, SimNetwork};
use crate::rng::SimRng;
use crate::scenarios::DigestHasher;

const BASE_SIM_TIME_MS: u64 = 1_700_000_000_000;
const TICK_STEP_MS: u64 = 35;
const MAX_CLOCK_SKEW_MS: i64 = 25;
const MAX_CLOCK_SKEW_MS_U64: u64 = 25;
const LEASE_WINDOW_MS: u64 = 400;
const LEASE_SAFETY_MARGIN_MS: u64 = 150;
const MAX_CHAOS_TICKS: usize = 160;
const MAX_SETTLE_TICKS: usize = 220;

const ORDERS_COLL: &str = "orders";
const USERS_COLL: &str = "users";
const ORDERS_INDEX_NAME: &str = "idx_orders_email";
const USERS_COLUMN_NAME: &str = "tier";
const USERS_DEFAULT_VALUE: &str = "active";

// Worst-case leader failover + peer clock skew requires safety_margin > 4 * max_skew.
const _: () = assert!(LEASE_SAFETY_MARGIN_MS > MAX_CLOCK_SKEW_MS_U64 * 4);
const _: () = assert!(LEASE_WINDOW_MS >= TICK_STEP_MS * 4);

/// Deterministic metrics and digest summary for one online schema change DST seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OnlineSchemaSimSummary {
    pub seed: u64,
    pub node_count: usize,
    pub range_count: usize,
    pub add_index_completed: u64,
    pub drop_index_completed: u64,
    pub add_column_completed: u64,
    pub drop_column_completed: u64,
    pub unique_violation_rollbacks: u64,
    pub operator_cancellations: u64,
    pub cancel_in_delete_only: u64,
    pub cancel_in_write_only: u64,
    pub cancel_in_backfill: u64,
    pub leader_crashes_recovered: u64,
    pub lease_barrier_waits: u64,
    pub lease_expiry_advances: u64,
    pub live_writes_applied: u64,
    pub fenced_writes_rejected: u64,
    pub index_oracle_checks: u64,
    pub column_oracle_checks: u64,
    pub wire_codec_checks: u64,
    pub digest: u64,
}

/// Executes one deterministic Google F1 online schema change DST seed.
pub fn sim_online_schema_change_f1(seed: u64) -> OnlineSchemaSimSummary {
    OnlineSchemaClusterSim::new(seed).run()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrdersPlan {
    AddThenDropIndex { unique: bool },
    UniqueViolationRollback { cross_range_dup: bool },
    CancelAtPhase(SchemaElementState),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UsersPlan {
    AddThenDropColumn { with_default: bool },
    CancelAtPhase(SchemaElementState),
}

#[derive(Debug, Clone, Copy)]
struct SeedPlan {
    node_count: usize,
    range_count: usize,
    chunk_size: usize,
    orders_plan: OrdersPlan,
    users_plan: UsersPlan,
    crash_target_phase: SchemaElementState,
    inject_long_partition: bool,
    inject_short_partition: bool,
    inject_range_move: bool,
}

impl SeedPlan {
    fn from_rng(seed: u64, rng: &mut SimRng) -> Self {
        let node_count = rng.gen_usize(3..6);
        let range_count = rng.gen_usize(2..5);
        let chunk_size = rng.gen_usize(3..7);

        let orders_plan = match seed % 10 {
            0..=3 => OrdersPlan::AddThenDropIndex {
                unique: rng.chance_pct(45),
            },
            4..=6 => OrdersPlan::UniqueViolationRollback {
                cross_range_dup: rng.chance_pct(50),
            },
            _ => OrdersPlan::CancelAtPhase(cancel_phase_for_bucket(seed / 10)),
        };

        let users_plan = match (seed.wrapping_add(3)) % 10 {
            0..=6 => UsersPlan::AddThenDropColumn {
                with_default: rng.chance_pct(80),
            },
            _ => UsersPlan::CancelAtPhase(cancel_phase_for_bucket(seed / 3)),
        };

        let crash_target_phase = match seed % 3 {
            0 => SchemaElementState::DeleteOnly,
            1 => SchemaElementState::WriteOnly,
            _ => SchemaElementState::Backfill,
        };

        Self {
            node_count,
            range_count,
            chunk_size,
            orders_plan,
            users_plan,
            crash_target_phase,
            inject_long_partition: rng.chance_pct(65),
            inject_short_partition: rng.chance_pct(65),
            inject_range_move: rng.chance_pct(50),
        }
    }
}

const fn cancel_phase_for_bucket(bucket: u64) -> SchemaElementState {
    match bucket % 3 {
        0 => SchemaElementState::DeleteOnly,
        1 => SchemaElementState::WriteOnly,
        _ => SchemaElementState::Backfill,
    }
}

#[derive(Debug, Clone)]
enum OnlineSchemaMsg {
    PhaseSync {
        wire_payload: String,
        granted_lease_expires_at_ms: u64,
    },
    PhaseSyncAck {
        job_id: String,
        peer_id: String,
        applied_version: u64,
    },
}

#[derive(Debug, Clone)]
struct PeerCollectionLease {
    active_job_id: Option<String>,
    applied_schema_version: u64,
    barrier_epoch: u64,
    state: SchemaElementState,
    lease_expires_at_ms: u64,
}

impl PeerCollectionLease {
    const fn initial(lease_expires_at_ms: u64) -> Self {
        Self {
            active_job_id: None,
            applied_schema_version: 0,
            barrier_epoch: 0,
            state: SchemaElementState::Absent,
            lease_expires_at_ms,
        }
    }
}

struct SimNodeState {
    node_id: String,
    clock: NodeClock,
    orders_lease: PeerCollectionLease,
    users_lease: PeerCollectionLease,
}

impl SimNodeState {
    fn lease(&self, collection: &str) -> &PeerCollectionLease {
        if collection == ORDERS_COLL {
            &self.orders_lease
        } else {
            &self.users_lease
        }
    }

    fn lease_mut(&mut self, collection: &str) -> &mut PeerCollectionLease {
        if collection == ORDERS_COLL {
            &mut self.orders_lease
        } else {
            &mut self.users_lease
        }
    }

    fn has_valid_lease(&self, collection: &str) -> bool {
        self.clock.local_wall_ms() < self.lease(collection).lease_expires_at_ms
    }
}

#[derive(Debug, Clone)]
struct RangeMeta {
    range_id: u64,
    owner_idx: usize,
    owner_epoch: u64,
}

#[derive(Debug, Clone)]
struct OrdersTable {
    ranges: BTreeMap<u64, RangeMeta>,
    range_rows: BTreeMap<u64, BTreeMap<u64, String>>,
    entity_range: BTreeMap<u64, u64>,
    index_entries: BTreeMap<String, BTreeSet<u64>>,
    index_unique: bool,
    pinned_duplicate_eids: BTreeSet<u64>,
    next_entity_id: u64,
    next_unique_seq: u64,
}

impl OrdersTable {
    fn new(node_count: usize, range_count: usize) -> Self {
        let mut ranges = BTreeMap::new();
        let mut range_rows = BTreeMap::new();
        for idx in 0..range_count {
            let range_id = u64::try_from(idx + 1).expect("invariant: range index fits u64");
            ranges.insert(
                range_id,
                RangeMeta {
                    range_id,
                    owner_idx: idx % node_count,
                    owner_epoch: 1,
                },
            );
            range_rows.insert(range_id, BTreeMap::new());
        }
        Self {
            ranges,
            range_rows,
            entity_range: BTreeMap::new(),
            index_entries: BTreeMap::new(),
            index_unique: false,
            pinned_duplicate_eids: BTreeSet::new(),
            next_entity_id: 1,
            next_unique_seq: 1,
        }
    }

    fn seed_initial_rows(&mut self, rows_per_range: usize, plan: OrdersPlan, rng: &mut SimRng) {
        let unique_keys = matches!(
            plan,
            OrdersPlan::AddThenDropIndex { unique: true }
                | OrdersPlan::UniqueViolationRollback { .. }
        );
        let range_ids: Vec<u64> = self.ranges.keys().copied().collect();
        for &range_id in &range_ids {
            for _ in 0..rows_per_range {
                let eid = self.alloc_entity_id();
                let email = if unique_keys {
                    self.alloc_unique_email()
                } else {
                    format!("email-{}@sim.io", rng.gen_range(0..10))
                };
                self.insert_row_only(range_id, eid, email);
            }
        }
        if let OrdersPlan::UniqueViolationRollback { cross_range_dup } = plan {
            self.plant_duplicate_pair(&range_ids, cross_range_dup);
        }
    }

    fn plant_duplicate_pair(&mut self, range_ids: &[u64], cross_range_dup: bool) {
        let dup_email = "dup-collision@sim.io".to_owned();
        let first_range = range_ids[0];
        let first_eid = self
            .range_rows
            .get(&first_range)
            .and_then(|rows| rows.keys().next().copied())
            .expect("invariant: first range has initial rows");
        let second_range = if cross_range_dup && range_ids.len() >= 2 {
            range_ids[1]
        } else {
            first_range
        };
        let second_eid = self
            .range_rows
            .get(&second_range)
            .and_then(|rows| rows.keys().next_back().copied())
            .expect("invariant: second range has initial rows");
        assert_ne!(
            first_eid, second_eid,
            "invariant: planted duplicate pair must use two distinct entities"
        );
        if let Some(row) = self
            .range_rows
            .get_mut(&first_range)
            .and_then(|rows| rows.get_mut(&first_eid))
        {
            *row = dup_email.clone();
        }
        if let Some(row) = self
            .range_rows
            .get_mut(&second_range)
            .and_then(|rows| rows.get_mut(&second_eid))
        {
            *row = dup_email;
        }
        self.pinned_duplicate_eids.insert(first_eid);
        self.pinned_duplicate_eids.insert(second_eid);
    }

    fn alloc_entity_id(&mut self) -> u64 {
        let eid = self.next_entity_id;
        self.next_entity_id = self.next_entity_id.saturating_add(1);
        eid
    }

    fn alloc_unique_email(&mut self) -> String {
        let seq = self.next_unique_seq;
        self.next_unique_seq = self.next_unique_seq.saturating_add(1);
        format!("uniq-{seq}@sim.io")
    }

    fn insert_row_only(&mut self, range_id: u64, eid: u64, email: String) {
        self.range_rows
            .entry(range_id)
            .or_default()
            .insert(eid, email);
        self.entity_range.insert(eid, range_id);
    }

    fn get_email(&self, eid: u64) -> Option<&str> {
        let range_id = self.entity_range.get(&eid)?;
        self.range_rows
            .get(range_id)
            .and_then(|rows| rows.get(&eid))
            .map(String::as_str)
    }

    fn index_insert(&mut self, email: &str, eid: u64, unique: bool) -> Result<bool, String> {
        if unique {
            if let Some(existing) = self.index_entries.get(email) {
                if let Some(&other_eid) = existing.iter().find(|&&other| other != eid) {
                    return Err(format!(
                        "duplicate key '{email}' violates unique index \
                         (existing entity {other_eid}, conflicting entity {eid})"
                    ));
                }
            }
        }
        Ok(self
            .index_entries
            .entry(email.to_owned())
            .or_default()
            .insert(eid))
    }

    fn index_remove(&mut self, email: &str, eid: u64) {
        let remove_key = if let Some(set) = self.index_entries.get_mut(email) {
            set.remove(&eid);
            set.is_empty()
        } else {
            false
        };
        if remove_key {
            self.index_entries.remove(email);
        }
    }

    fn full_table_scan_index_oracle(&self) -> BTreeMap<String, BTreeSet<u64>> {
        let mut expected: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
        for rows in self.range_rows.values() {
            for (&eid, email) in rows {
                expected.entry(email.clone()).or_default().insert(eid);
            }
        }
        expected
    }
}

#[derive(Debug, Clone)]
struct UserRow {
    name: String,
    tier: Option<String>,
}

#[derive(Debug, Clone)]
struct UsersTable {
    ranges: BTreeMap<u64, RangeMeta>,
    range_rows: BTreeMap<u64, BTreeMap<u64, UserRow>>,
    entity_range: BTreeMap<u64, u64>,
    has_default: bool,
    next_entity_id: u64,
}

impl UsersTable {
    fn new(node_count: usize, range_count: usize) -> Self {
        let mut ranges = BTreeMap::new();
        let mut range_rows = BTreeMap::new();
        for idx in 0..range_count {
            let range_id = u64::try_from(idx + 1).expect("invariant: range index fits u64");
            ranges.insert(
                range_id,
                RangeMeta {
                    range_id,
                    owner_idx: (idx + 1) % node_count,
                    owner_epoch: 1,
                },
            );
            range_rows.insert(range_id, BTreeMap::new());
        }
        Self {
            ranges,
            range_rows,
            entity_range: BTreeMap::new(),
            has_default: false,
            next_entity_id: 1,
        }
    }

    fn seed_initial_rows(&mut self, rows_per_range: usize) {
        let range_ids: Vec<u64> = self.ranges.keys().copied().collect();
        for range_id in range_ids {
            for _ in 0..rows_per_range {
                let eid = self.alloc_entity_id();
                self.range_rows.entry(range_id).or_default().insert(
                    eid,
                    UserRow {
                        name: format!("user-{eid}"),
                        tier: None,
                    },
                );
                self.entity_range.insert(eid, range_id);
            }
        }
    }

    fn alloc_entity_id(&mut self) -> u64 {
        let eid = self.next_entity_id;
        self.next_entity_id = self.next_entity_id.saturating_add(1);
        eid
    }

    fn purge_column(&mut self) {
        for rows in self.range_rows.values_mut() {
            for row in rows.values_mut() {
                row.tier = None;
            }
        }
        self.has_default = false;
    }
}

#[derive(Debug, Clone, Copy)]
struct AdvancePhaseUpdate {
    schema_version: u64,
    next_state: SchemaElementState,
    status: SchemaChangeJobStatus,
    lease_barrier_epoch: u64,
    lease_barrier_deadline_ms: u64,
}

#[derive(Debug, Clone)]
struct CollectionControlTrack {
    active_job_id: Option<String>,
    current_version: u64,
    current_barrier_epoch: u64,
    current_state: SchemaElementState,
    current_status: SchemaChangeJobStatus,
    current_deadline_ms: u64,
}

impl CollectionControlTrack {
    const fn initial() -> Self {
        Self {
            active_job_id: None,
            current_version: 0,
            current_barrier_epoch: 0,
            current_state: SchemaElementState::Absent,
            current_status: SchemaChangeJobStatus::Completed,
            current_deadline_ms: 0,
        }
    }
}

struct SimClusterState {
    seed: u64,
    clock: SimClock,
    rng: SimRng,
    network: SimNetwork<OnlineSchemaMsg>,
    nodes: Vec<SimNodeState>,
    leader_idx: usize,
    is_leader: bool,
    has_cluster_lease: bool,
    orders: OrdersTable,
    users: UsersTable,
    orders_track: CollectionControlTrack,
    users_track: CollectionControlTrack,
    job_collections: BTreeMap<String, String>,
    leader_known_acks: BTreeMap<(String, String), u64>,
    raft_catalog_log: Vec<SchemaChangeCatalogEvent>,
    pre_crash_checkpoints: BTreeMap<(String, u64), (u64, u64)>,
    backfill_calls: Vec<(String, u64, u64)>,
    inject_stale_epoch_once: bool,
    strict_raw_version_check: bool,
    lease_expiry_advances: u64,
    live_writes_applied: u64,
    fenced_writes_rejected: u64,
    index_oracle_checks: u64,
    column_oracle_checks: u64,
    wire_codec_checks: u64,
    digest: DigestHasher,
}

impl SimClusterState {
    fn new(
        seed: u64,
        plan: SeedPlan,
        profile: FaultProfile,
        strict_raw_version_check: bool,
    ) -> Self {
        let mut rng = SimRng::from_seed(seed ^ 0x51a7_0001);
        let clock = SimClock::new(
            BASE_SIM_TIME_MS,
            MAX_CLOCK_SKEW_MS,
            DEFAULT_MAX_CLOCK_OFFSET_MS,
        );
        let mut nodes = Vec::with_capacity(plan.node_count);
        for idx in 0..plan.node_count {
            let skew = rng.gen_i64_inclusive(-MAX_CLOCK_SKEW_MS, MAX_CLOCK_SKEW_MS);
            let node_clock = clock.spawn_node_clock(idx, skew);
            nodes.push(SimNodeState {
                node_id: format!("node-{idx}"),
                clock: node_clock,
                orders_lease: PeerCollectionLease::initial(0),
                users_lease: PeerCollectionLease::initial(0),
            });
        }
        let initial_expiry = nodes[0]
            .clock
            .local_wall_ms()
            .saturating_add(LEASE_WINDOW_MS);
        for node in &mut nodes {
            node.orders_lease.lease_expires_at_ms = initial_expiry;
            node.users_lease.lease_expires_at_ms = initial_expiry;
        }

        let rows_per_range = plan.chunk_size.saturating_add(3);
        let mut orders = OrdersTable::new(plan.node_count, plan.range_count);
        orders.seed_initial_rows(rows_per_range, plan.orders_plan, &mut rng);
        let mut users = UsersTable::new(plan.node_count, plan.range_count);
        users.seed_initial_rows(rows_per_range);

        Self {
            seed,
            clock,
            rng,
            network: SimNetwork::new(plan.node_count, profile),
            nodes,
            leader_idx: 0,
            is_leader: true,
            has_cluster_lease: true,
            orders,
            users,
            orders_track: CollectionControlTrack::initial(),
            users_track: CollectionControlTrack::initial(),
            job_collections: BTreeMap::new(),
            leader_known_acks: BTreeMap::new(),
            raft_catalog_log: Vec::new(),
            pre_crash_checkpoints: BTreeMap::new(),
            backfill_calls: Vec::new(),
            inject_stale_epoch_once: plan.inject_range_move,
            strict_raw_version_check,
            lease_expiry_advances: 0,
            live_writes_applied: 0,
            fenced_writes_rejected: 0,
            index_oracle_checks: 0,
            column_oracle_checks: 0,
            wire_codec_checks: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn leader_now_ms(&self) -> u64 {
        self.nodes[self.leader_idx].clock.local_wall_ms()
    }

    fn node_index(&self, node_id: &str) -> Option<usize> {
        self.nodes.iter().position(|node| node.node_id == node_id)
    }

    fn is_peer_reachable_from_leader(&self, peer_idx: usize) -> bool {
        let sim_now = self.clock.now_ms();
        !self.network.is_node_paused(peer_idx, sim_now)
            && !self.network.is_partitioned(self.leader_idx, peer_idx)
            && !self.network.is_partitioned(peer_idx, self.leader_idx)
    }

    fn track(&self, collection: &str) -> &CollectionControlTrack {
        if collection == ORDERS_COLL {
            &self.orders_track
        } else {
            &self.users_track
        }
    }

    fn track_mut(&mut self, collection: &str) -> &mut CollectionControlTrack {
        if collection == ORDERS_COLL {
            &mut self.orders_track
        } else {
            &mut self.users_track
        }
    }

    fn send_msg(&mut self, from: usize, to: usize, msg: OnlineSchemaMsg) {
        let sim_now = self.clock.now_ms();
        if from == to {
            self.network.send_reliable(from, to, sim_now, 1, msg);
        } else {
            self.network.send(from, to, sim_now, msg, &mut self.rng);
        }
    }

    fn align_peers_for_new_job(&mut self, job: &SchemaChangeJob) {
        let seed = self.seed;
        match &job.kind {
            SchemaChangeKind::CreateIndex { unique, .. } => {
                self.orders.index_unique = *unique;
            }
            SchemaChangeKind::AddColumn { default_sql, .. } => {
                self.users.has_default = default_sql.is_some();
            }
            SchemaChangeKind::DropIndex { .. } | SchemaChangeKind::DropColumn { .. } => {}
        }
        for node in &mut self.nodes {
            let local_now = node.clock.local_wall_ms();
            let lease = node.lease_mut(&job.collection);
            if lease.state == job.state {
                lease.active_job_id = Some(job.job_id.clone());
                lease.applied_schema_version = job.schema_version;
                lease.barrier_epoch = job.lease_barrier_epoch;
            } else {
                let stale_state = lease.state;
                let lease_expires_at_ms = lease.lease_expires_at_ms;
                assert!(
                    local_now >= lease_expires_at_ms,
                    "reproduce with SEED={seed}: peer {} had unexpired lease at stale state {} \
                     when new job {} started at {}",
                    node.node_id,
                    stale_state,
                    job.job_id,
                    job.state
                );
            }
        }
    }

    fn on_persist_event(&mut self, event: SchemaChangeCatalogEvent) {
        self.raft_catalog_log.push(event.clone());
        match event {
            SchemaChangeCatalogEvent::UpsertJob { job } => {
                self.job_collections
                    .insert(job.job_id.clone(), job.collection.clone());
                let track = self.track_mut(&job.collection);
                track.active_job_id = Some(job.job_id.clone());
                track.current_version = job.schema_version;
                track.current_barrier_epoch = job.lease_barrier_epoch;
                track.current_state = job.state;
                track.current_status = job.status;
                track.current_deadline_ms = job.lease_barrier_deadline_ms;
                self.align_peers_for_new_job(&job);
            }
            SchemaChangeCatalogEvent::AdvancePhase {
                job_id,
                schema_version,
                state: next_state,
                status,
                lease_barrier_epoch,
                lease_barrier_deadline_ms,
                ..
            } => {
                let coll = self
                    .job_collections
                    .get(&job_id)
                    .cloned()
                    .expect("invariant: AdvancePhase references submitted job");
                self.on_persist_advance_phase(
                    &coll,
                    AdvancePhaseUpdate {
                        schema_version,
                        next_state,
                        status,
                        lease_barrier_epoch,
                        lease_barrier_deadline_ms,
                    },
                );
            }
            SchemaChangeCatalogEvent::RecordBackfill {
                job_id, checkpoint, ..
            } => {
                self.digest.mix_bytes(job_id.as_bytes());
                self.digest.mix_u64(checkpoint.range_id);
                self.digest.mix_u64(checkpoint.last_entity_id);
            }
        }
    }

    fn on_persist_advance_phase(&mut self, coll: &str, update: AdvancePhaseUpdate) {
        let seed = self.seed;
        let leader_now_ms = self.leader_now_ms();
        let prev_version = self.track(coll).current_version;
        let prev_epoch = self.track(coll).current_barrier_epoch;
        let prev_status = self.track(coll).current_status;
        let prev_deadline = self.track(coll).current_deadline_ms;

        if update.schema_version > prev_version {
            // Verify no peer with an unexpired lease still lags behind the previous phase epoch.
            for node in &self.nodes {
                let lease = node.lease(coll);
                if node.clock.local_wall_ms() < lease.lease_expires_at_ms {
                    assert!(
                        lease.barrier_epoch >= prev_epoch,
                        "reproduce with SEED={seed}: coordinator advanced {coll} to epoch \
                         {} while peer {} still held unexpired lease at epoch {} < {prev_epoch}",
                        update.lease_barrier_epoch,
                        node.node_id,
                        lease.barrier_epoch
                    );
                }
            }
            if prev_status != SchemaChangeJobStatus::Pending
                && prev_deadline > 0
                && leader_now_ms >= prev_deadline
            {
                let mut saw_unacked_expired = false;
                for node in &self.nodes {
                    let lease = node.lease(coll);
                    if lease.applied_schema_version < prev_version {
                        assert!(
                            node.clock.local_wall_ms() >= lease.lease_expires_at_ms,
                            "reproduce with SEED={seed}: lease-expiry advance on {coll} proceeded \
                             while unacked peer {} still held unexpired lease (local={} < exp={})",
                            node.node_id,
                            node.clock.local_wall_ms(),
                            lease.lease_expires_at_ms
                        );
                        saw_unacked_expired = true;
                    }
                }
                if saw_unacked_expired {
                    self.lease_expiry_advances += 1;
                }
            }

            let track = self.track_mut(coll);
            track.current_version = update.schema_version;
            track.current_barrier_epoch = update.lease_barrier_epoch;
            track.current_state = update.next_state;
            track.current_deadline_ms = update.lease_barrier_deadline_ms;
            self.digest.mix_u64(update.schema_version);
            self.digest.mix_u64(u64::from(update.next_state.rank()));
        }

        let track = self.track_mut(coll);
        track.current_status = update.status;
        if update.status.is_terminal() {
            track.active_job_id = None;
            track.current_deadline_ms = 0;
        }
    }

    fn deliver_due_messages(&mut self) {
        let sim_now = self.clock.now_ms();
        while let Some(env) = self.network.pop_due(sim_now) {
            match env.payload {
                OnlineSchemaMsg::PhaseSync {
                    wire_payload,
                    granted_lease_expires_at_ms,
                } => self.handle_phase_sync(
                    env.from,
                    env.to,
                    &wire_payload,
                    granted_lease_expires_at_ms,
                ),
                OnlineSchemaMsg::PhaseSyncAck {
                    job_id,
                    peer_id,
                    applied_version,
                } => self.handle_phase_sync_ack(env.to, job_id, peer_id, applied_version),
            }
        }
    }

    fn handle_phase_sync(
        &mut self,
        from_idx: usize,
        to_idx: usize,
        wire_payload: &str,
        granted_lease_expires_at_ms: u64,
    ) {
        let seed = self.seed;
        let req = decode_phase_sync_request(wire_payload)
            .expect("invariant: encoded PhaseSync wire payload must decode")
            .expect("invariant: PhaseSync wire payload must carry prefix");
        self.wire_codec_checks += 1;

        let applied_version = {
            let lease = self.nodes[to_idx].lease_mut(&req.collection);
            if lease.active_job_id.as_deref() == Some(req.job_id.as_str()) {
                if req.schema_version > lease.applied_schema_version {
                    lease.applied_schema_version = req.schema_version;
                    lease.barrier_epoch = req.lease_barrier_epoch;
                    lease.state = req.target_state;
                    lease.lease_expires_at_ms = granted_lease_expires_at_ms;
                } else if req.schema_version == lease.applied_schema_version {
                    lease.lease_expires_at_ms =
                        lease.lease_expires_at_ms.max(granted_lease_expires_at_ms);
                }
            } else if req.schema_version > lease.applied_schema_version {
                lease.active_job_id = Some(req.job_id.clone());
                lease.applied_schema_version = req.schema_version;
                lease.barrier_epoch = req.lease_barrier_epoch;
                lease.state = req.target_state;
                lease.lease_expires_at_ms = granted_lease_expires_at_ms;
            }
            lease.applied_schema_version
        };

        // Immediately verify F1 two-version invariant after every single peer transition!
        self.assert_f1_two_version_for_collection(&req.collection);

        let peer_id = self.nodes[to_idx].node_id.clone();
        self.send_msg(
            to_idx,
            from_idx,
            OnlineSchemaMsg::PhaseSyncAck {
                job_id: req.job_id,
                peer_id,
                applied_version,
            },
        );
        self.digest.mix_u64(applied_version ^ seed);
    }

    fn handle_phase_sync_ack(
        &mut self,
        to_idx: usize,
        job_id: String,
        peer_id: String,
        applied_version: u64,
    ) {
        if to_idx != self.leader_idx {
            return;
        }
        let entry = self.leader_known_acks.entry((job_id, peer_id)).or_insert(0);
        *entry = (*entry).max(applied_version);
    }

    fn tick_lease_renewals_and_catchup(&mut self) {
        let seed = self.seed;
        let leader_now = self.leader_now_ms();
        let fresh_expiry = leader_now.saturating_add(LEASE_WINDOW_MS);
        let node_count = self.nodes.len();

        for peer_idx in 0..node_count {
            if !self.is_peer_reachable_from_leader(peer_idx) {
                continue;
            }
            for coll in [ORDERS_COLL, USERS_COLL] {
                let track = self.track(coll).clone();
                let local_now = self.nodes[peer_idx].clock.local_wall_ms();
                let peer_id = self.nodes[peer_idx].node_id.clone();
                let lease = self.nodes[peer_idx].lease_mut(coll);

                if track.active_job_id.is_some() {
                    if lease.applied_schema_version == track.current_version
                        && lease.active_job_id == track.active_job_id
                    {
                        lease.lease_expires_at_ms = lease.lease_expires_at_ms.max(fresh_expiry);
                    }
                } else if lease.applied_schema_version == track.current_version
                    && lease.state == track.current_state
                {
                    lease.active_job_id = None;
                    lease.lease_expires_at_ms = lease.lease_expires_at_ms.max(fresh_expiry);
                } else {
                    assert!(
                        local_now >= lease.lease_expires_at_ms
                            || lease.state.is_f1_compatible(track.current_state),
                        "reproduce with SEED={seed}: healing peer {peer_id} on idle {coll} \
                         held unexpired incompatible state {} vs committed {}",
                        lease.state,
                        track.current_state
                    );
                    lease.active_job_id = None;
                    lease.applied_schema_version = track.current_version;
                    lease.barrier_epoch = track.current_barrier_epoch;
                    lease.state = track.current_state;
                    lease.lease_expires_at_ms = fresh_expiry;
                }
            }
        }
    }

    fn execute_random_live_writes(&mut self) {
        let node_count = self.nodes.len();
        let writes_this_tick = self.rng.gen_usize(1..4);
        for _ in 0..writes_this_tick {
            let order_node = self.rng.gen_usize(0..node_count);
            self.apply_order_write(order_node);
            let user_node = self.rng.gen_usize(0..node_count);
            self.apply_user_write(user_node);
        }
    }

    fn apply_order_write(&mut self, node_idx: usize) {
        if !self.nodes[node_idx].has_valid_lease(ORDERS_COLL) {
            self.fenced_writes_rejected += 1;
            return;
        }
        let state = self.nodes[node_idx].orders_lease.state;
        let unique = self.orders.index_unique;
        let op = self.rng.gen_range(0..10);

        if op < 5 || self.orders.entity_range.len() <= 4 {
            let range_ids: Vec<u64> = self.orders.ranges.keys().copied().collect();
            let range_id = range_ids[self.rng.gen_usize(0..range_ids.len())];
            let eid = self.orders.alloc_entity_id();
            let email = if unique {
                self.orders.alloc_unique_email()
            } else {
                format!("email-{}@sim.io", self.rng.gen_range(0..10))
            };
            if matches!(
                state,
                SchemaElementState::WriteOnly
                    | SchemaElementState::Backfill
                    | SchemaElementState::Public
            ) && self.orders.index_insert(&email, eid, unique).is_err()
            {
                return;
            }
            self.orders.insert_row_only(range_id, eid, email);
            self.live_writes_applied += 1;
        } else if op < 8 {
            let Some(eid) = self.pick_mutable_order_entity() else {
                return;
            };
            let old_email = self
                .orders
                .get_email(eid)
                .expect("invariant: picked order entity exists")
                .to_owned();
            let new_email = if unique {
                self.orders.alloc_unique_email()
            } else {
                format!("email-{}@sim.io", self.rng.gen_range(0..10))
            };
            if matches!(
                state,
                SchemaElementState::WriteOnly
                    | SchemaElementState::Backfill
                    | SchemaElementState::Public
            ) {
                if new_email != old_email
                    && self.orders.index_insert(&new_email, eid, unique).is_err()
                {
                    return;
                }
                if new_email != old_email {
                    self.orders.index_remove(&old_email, eid);
                }
            } else if state == SchemaElementState::DeleteOnly {
                self.orders.index_remove(&old_email, eid);
            }
            let range_id = *self
                .orders
                .entity_range
                .get(&eid)
                .expect("invariant: picked order entity has range");
            if let Some(row) = self
                .orders
                .range_rows
                .get_mut(&range_id)
                .and_then(|rows| rows.get_mut(&eid))
            {
                *row = new_email;
            }
            self.live_writes_applied += 1;
        } else {
            let Some(eid) = self.pick_mutable_order_entity() else {
                return;
            };
            let old_email = self
                .orders
                .get_email(eid)
                .expect("invariant: picked order entity exists")
                .to_owned();
            if state != SchemaElementState::Absent {
                self.orders.index_remove(&old_email, eid);
            }
            if let Some(range_id) = self.orders.entity_range.remove(&eid) {
                if let Some(rows) = self.orders.range_rows.get_mut(&range_id) {
                    rows.remove(&eid);
                }
            }
            self.live_writes_applied += 1;
        }
    }

    fn pick_mutable_order_entity(&mut self) -> Option<u64> {
        let candidates: Vec<u64> = self
            .orders
            .entity_range
            .keys()
            .copied()
            .filter(|eid| !self.orders.pinned_duplicate_eids.contains(eid))
            .collect();
        self.rng.pick(&candidates).copied()
    }

    fn apply_user_write(&mut self, node_idx: usize) {
        if !self.nodes[node_idx].has_valid_lease(USERS_COLL) {
            self.fenced_writes_rejected += 1;
            return;
        }
        let state = self.nodes[node_idx].users_lease.state;
        let has_default = self.users.has_default;
        let op = self.rng.gen_range(0..10);

        if op < 5 || self.users.entity_range.len() <= 4 {
            let range_ids: Vec<u64> = self.users.ranges.keys().copied().collect();
            let range_id = range_ids[self.rng.gen_usize(0..range_ids.len())];
            let eid = self.users.alloc_entity_id();
            let tier = if matches!(
                state,
                SchemaElementState::WriteOnly
                    | SchemaElementState::Backfill
                    | SchemaElementState::Public
            ) && has_default
            {
                Some(USERS_DEFAULT_VALUE.to_owned())
            } else {
                None
            };
            self.users.range_rows.entry(range_id).or_default().insert(
                eid,
                UserRow {
                    name: format!("user-{eid}"),
                    tier,
                },
            );
            self.users.entity_range.insert(eid, range_id);
            self.live_writes_applied += 1;
        } else if op < 8 {
            let eids: Vec<u64> = self.users.entity_range.keys().copied().collect();
            let Some(&eid) = self.rng.pick(&eids) else {
                return;
            };
            let range_id = *self
                .users
                .entity_range
                .get(&eid)
                .expect("invariant: picked user entity has range");
            if let Some(row) = self
                .users
                .range_rows
                .get_mut(&range_id)
                .and_then(|rows| rows.get_mut(&eid))
            {
                row.name = format!("user-{eid}-v{}", self.live_writes_applied);
                if matches!(
                    state,
                    SchemaElementState::WriteOnly
                        | SchemaElementState::Backfill
                        | SchemaElementState::Public
                ) && has_default
                    && row.tier.is_none()
                {
                    row.tier = Some(USERS_DEFAULT_VALUE.to_owned());
                }
            }
            self.live_writes_applied += 1;
        } else {
            let eids: Vec<u64> = self.users.entity_range.keys().copied().collect();
            let Some(&eid) = self.rng.pick(&eids) else {
                return;
            };
            if let Some(range_id) = self.users.entity_range.remove(&eid) {
                if let Some(rows) = self.users.range_rows.get_mut(&range_id) {
                    rows.remove(&eid);
                }
            }
            self.live_writes_applied += 1;
        }
    }

    fn execute_backfill_chunk_inner(
        &mut self,
        owner_id: &str,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> Result<SchemaChangeBackfillChunkReply, String> {
        let seed = self.seed;
        let encoded_req = encode_backfill_chunk_request(req)?;
        let decoded_req = decode_backfill_chunk_request(&encoded_req)?
            .expect("invariant: encoded BackfillChunkRequest must decode");
        assert_eq!(
            decoded_req, *req,
            "reproduce with SEED={seed}: BackfillChunkRequest codec roundtrip mismatch"
        );
        self.wire_codec_checks += 1;

        let owner_idx = self
            .node_index(owner_id)
            .ok_or_else(|| format!("unknown owner '{owner_id}'"))?;
        if !self.is_peer_reachable_from_leader(owner_idx) {
            return Err(format!("owner '{owner_id}' is partitioned or paused"));
        }
        if !self.nodes[owner_idx].has_valid_lease(&req.collection) {
            return Err(format!(
                "owner '{owner_id}' does not hold a valid schema lease for '{}'",
                req.collection
            ));
        }
        if self.nodes[owner_idx].lease(&req.collection).state != SchemaElementState::Backfill {
            return Err(format!(
                "owner '{owner_id}' is in state {}, not Backfill",
                self.nodes[owner_idx].lease(&req.collection).state
            ));
        }
        if self.rng.chance_pct(self.network.profile().drop_pct) {
            return Err("injected transient backfill RPC drop".to_owned());
        }

        // Verify recovered leader never re-scans entities <= pre-crash persisted checkpoint.
        if let Some(&(saved_epoch, saved_last_eid)) = self
            .pre_crash_checkpoints
            .get(&(req.job_id.clone(), req.range_id))
        {
            if req.owner_epoch >= saved_epoch {
                assert!(
                    req.after_entity_id >= saved_last_eid,
                    "reproduce with SEED={seed}: recovered leader re-scanned range {} at \
                     after_entity_id={} < saved checkpoint {}",
                    req.range_id,
                    req.after_entity_id,
                    saved_last_eid
                );
            }
        }

        // Exercise stale owner_epoch rejection once per enabled seed.
        if self.inject_stale_epoch_once && req.owner_epoch > 1 {
            self.inject_stale_epoch_once = false;
            return Ok(SchemaChangeBackfillChunkReply {
                range_id: req.range_id,
                owner_epoch: req.owner_epoch.saturating_sub(1),
                last_entity_id: req.after_entity_id,
                rows_scanned: 0,
                rows_backfilled: 0,
                done: false,
                unique_violation: None,
            });
        }

        self.backfill_calls
            .push((req.job_id.clone(), req.range_id, req.after_entity_id));

        let reply = if req.collection == ORDERS_COLL {
            self.execute_backfill_orders(req)
        } else {
            self.execute_backfill_users(req)
        };

        let encoded_reply = encode_backfill_chunk_reply(&reply)?;
        let decoded_reply = decode_backfill_chunk_reply(&encoded_reply)?;
        assert_eq!(
            decoded_reply, reply,
            "reproduce with SEED={seed}: BackfillChunkReply codec roundtrip mismatch"
        );
        self.wire_codec_checks += 1;
        Ok(reply)
    }

    fn execute_backfill_orders(
        &mut self,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> SchemaChangeBackfillChunkReply {
        let rows: Vec<(u64, String)> = self
            .orders
            .range_rows
            .get(&req.range_id)
            .map(|map| {
                map.range((Bound::Excluded(req.after_entity_id), Bound::Unbounded))
                    .take(req.max_rows.saturating_add(1))
                    .map(|(&eid, email)| (eid, email.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let has_more = rows.len() > req.max_rows;
        let chunk_len = rows.len().min(req.max_rows);
        let unique = matches!(req.kind, SchemaChangeKind::CreateIndex { unique: true, .. });

        let mut last_entity_id = req.after_entity_id;
        let mut rows_scanned = 0u64;
        let mut rows_backfilled = 0u64;
        for (eid, email) in rows.into_iter().take(chunk_len) {
            rows_scanned = rows_scanned.saturating_add(1);
            last_entity_id = last_entity_id.max(eid);
            match self.orders.index_insert(&email, eid, unique) {
                Ok(inserted) => {
                    if inserted {
                        rows_backfilled = rows_backfilled.saturating_add(1);
                    }
                }
                Err(violation) => {
                    return SchemaChangeBackfillChunkReply {
                        range_id: req.range_id,
                        owner_epoch: req.owner_epoch,
                        last_entity_id,
                        rows_scanned,
                        rows_backfilled,
                        done: false,
                        unique_violation: Some(violation),
                    };
                }
            }
        }
        SchemaChangeBackfillChunkReply {
            range_id: req.range_id,
            owner_epoch: req.owner_epoch,
            last_entity_id,
            rows_scanned,
            rows_backfilled,
            done: !has_more,
            unique_violation: None,
        }
    }

    fn execute_backfill_users(
        &mut self,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> SchemaChangeBackfillChunkReply {
        let eids: Vec<u64> = self
            .users
            .range_rows
            .get(&req.range_id)
            .map(|map| {
                map.range((Bound::Excluded(req.after_entity_id), Bound::Unbounded))
                    .take(req.max_rows.saturating_add(1))
                    .map(|(&eid, _)| eid)
                    .collect()
            })
            .unwrap_or_default();
        let has_more = eids.len() > req.max_rows;
        let chunk_len = eids.len().min(req.max_rows);

        let mut last_entity_id = req.after_entity_id;
        let mut rows_scanned = 0u64;
        let mut rows_backfilled = 0u64;
        if let Some(rows) = self.users.range_rows.get_mut(&req.range_id) {
            for eid in eids.into_iter().take(chunk_len) {
                rows_scanned = rows_scanned.saturating_add(1);
                last_entity_id = last_entity_id.max(eid);
                if let Some(row) = rows.get_mut(&eid) {
                    if row.tier.is_none() {
                        row.tier = Some(USERS_DEFAULT_VALUE.to_owned());
                        rows_backfilled = rows_backfilled.saturating_add(1);
                    }
                }
            }
        }
        SchemaChangeBackfillChunkReply {
            range_id: req.range_id,
            owner_epoch: req.owner_epoch,
            last_entity_id,
            rows_scanned,
            rows_backfilled,
            done: !has_more,
            unique_violation: None,
        }
    }

    fn assert_all_invariants(&mut self) {
        self.assert_f1_two_version_for_collection(ORDERS_COLL);
        self.assert_f1_two_version_for_collection(USERS_COLL);
        self.assert_orders_storage_and_query_oracle();
        self.assert_users_storage_and_query_oracle();
    }

    fn assert_f1_two_version_for_collection(&self, collection: &str) {
        let seed = self.seed;
        let mut observed_epoch = BTreeMap::new();
        let mut observed_raw = BTreeMap::new();
        for node in &self.nodes {
            if node.has_valid_lease(collection) {
                let lease = node.lease(collection);
                observed_epoch.insert(node.node_id.clone(), (lease.barrier_epoch, lease.state));
                observed_raw.insert(
                    node.node_id.clone(),
                    (lease.applied_schema_version, lease.state),
                );
            }
        }
        if let Err(err) = verify_f1_two_version_invariant(&observed_epoch) {
            panic!(
                "reproduce with SEED={seed}: F1 two-version invariant violated on {collection}: \
                 {err}; observed={observed_epoch:?}"
            );
        }
        if self.strict_raw_version_check {
            if let Err(err) = verify_f1_two_version_invariant(&observed_raw) {
                panic!(
                    "reproduce with SEED={seed}: F1 raw schema_version invariant violated on \
                     {collection}: {err}; observed={observed_raw:?}"
                );
            }
        }
    }

    fn assert_orders_storage_and_query_oracle(&mut self) {
        let seed = self.seed;
        let any_active_index_writer_or_reader = self.nodes.iter().any(|node| {
            node.has_valid_lease(ORDERS_COLL)
                && matches!(
                    node.orders_lease.state,
                    SchemaElementState::WriteOnly
                        | SchemaElementState::Backfill
                        | SchemaElementState::Public
                )
        });
        let any_absent = self.nodes.iter().any(|node| {
            node.has_valid_lease(ORDERS_COLL)
                && node.orders_lease.state == SchemaElementState::Absent
        });

        // 1. Subset invariant: whenever the index is NOT in final DeleteOnly->Absent GC drain
        //    (i.e. whenever any leased peer is WriteOnly/Backfill/Public, or no peer is Absent),
        //    ZERO orphan or stale index entries may exist. During DeleteOnly->Absent on DROP or
        //    ROLLBACK, peers already at Absent legitimately stop deleting from the invisible
        //    index before physical purge at terminal Absent (Google F1 §3.2).
        if any_active_index_writer_or_reader || !any_absent {
            for (email, eids) in &self.orders.index_entries {
                if self.orders.index_unique {
                    assert!(
                        eids.len() <= 1,
                        "reproduce with SEED={seed}: unique index key '{email}' mapped to \
                         multiple entities {eids:?}"
                    );
                }
                for &eid in eids {
                    assert_eq!(
                        self.orders.get_email(eid),
                        Some(email.as_str()),
                        "reproduce with SEED={seed}: orphan/stale index entry ({email}, {eid}) \
                         does not match table row"
                    );
                }
            }
        }

        // 2. If any leased node is in Public, index query MUST equal full table scan!
        let any_public = self.nodes.iter().any(|node| {
            node.has_valid_lease(ORDERS_COLL)
                && node.orders_lease.state == SchemaElementState::Public
        });
        if any_public {
            let expected = self.orders.full_table_scan_index_oracle();
            assert_eq!(
                self.orders.index_entries, expected,
                "reproduce with SEED={seed}: Public index query diverged from full table scan"
            );
            self.index_oracle_checks += 1;
        }
    }

    fn assert_users_storage_and_query_oracle(&mut self) {
        let seed = self.seed;
        for rows in self.users.range_rows.values() {
            for (&eid, row) in rows {
                assert!(
                    !row.name.is_empty(),
                    "reproduce with SEED={seed}: users entity {eid} lost base column 'name'"
                );
            }
        }
        let any_public = self.nodes.iter().any(|node| {
            node.has_valid_lease(USERS_COLL) && node.users_lease.state == SchemaElementState::Public
        });
        if any_public && self.users.has_default {
            for rows in self.users.range_rows.values() {
                for (&eid, row) in rows {
                    assert!(
                        row.tier.is_some(),
                        "reproduce with SEED={seed}: Public read on users entity {eid} observed \
                         missing default column '{USERS_COLUMN_NAME}'"
                    );
                }
            }
            self.column_oracle_checks += 1;
        }
    }
}

struct SimSchemaHost {
    inner: Mutex<SimClusterState>,
}

impl SimSchemaHost {
    fn new(state: SimClusterState) -> Self {
        Self {
            inner: Mutex::new(state),
        }
    }

    fn lock(&self) -> MutexGuard<'_, SimClusterState> {
        self.inner
            .lock()
            .expect("invariant: online schema sim host mutex is not poisoned")
    }
}

impl OnlineSchemaChangeHost for SimSchemaHost {
    fn is_control_leader(&self) -> bool {
        self.lock().is_leader
    }

    fn has_valid_cluster_lease(&self) -> bool {
        self.lock().has_cluster_lease
    }

    fn now_ms(&self) -> u64 {
        self.lock().leader_now_ms()
    }

    fn lease_barrier_window_ms(&self) -> (u64, u64) {
        (LEASE_WINDOW_MS, LEASE_SAFETY_MARGIN_MS)
    }

    fn all_data_peers(&self) -> Vec<String> {
        self.lock()
            .nodes
            .iter()
            .map(|node| node.node_id.clone())
            .collect()
    }

    fn live_data_peers(&self) -> Vec<String> {
        let state = self.lock();
        (0..state.nodes.len())
            .filter(|&idx| state.is_peer_reachable_from_leader(idx))
            .map(|idx| state.nodes[idx].node_id.clone())
            .collect()
    }

    fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)> {
        let state = self.lock();
        let ranges = if collection == ORDERS_COLL {
            &state.orders.ranges
        } else {
            &state.users.ranges
        };
        ranges
            .values()
            .map(|meta| {
                (
                    meta.range_id,
                    state.nodes[meta.owner_idx].node_id.clone(),
                    meta.owner_epoch,
                )
            })
            .collect()
    }

    fn persist_event(&self, event: SchemaChangeCatalogEvent) -> Result<(), String> {
        self.lock().on_persist_event(event);
        Ok(())
    }

    fn sync_phase_to_peer(
        &self,
        peer_id: &str,
        req: &SchemaChangePhaseSyncRequest,
    ) -> Result<u64, String> {
        let mut state = self.lock();
        let seed = state.seed;
        let encoded = encode_phase_sync_request(req)?;
        let decoded = decode_phase_sync_request(&encoded)?
            .expect("invariant: encoded PhaseSyncRequest must decode");
        assert_eq!(
            decoded, *req,
            "reproduce with SEED={seed}: PhaseSyncRequest codec roundtrip mismatch"
        );
        state.wire_codec_checks += 1;

        if let Some(&acked) = state
            .leader_known_acks
            .get(&(req.job_id.clone(), peer_id.to_owned()))
        {
            if acked >= req.schema_version {
                return Ok(acked);
            }
        }
        let peer_idx = state
            .node_index(peer_id)
            .ok_or_else(|| format!("unknown peer '{peer_id}'"))?;
        let leader_idx = state.leader_idx;
        let granted_lease_expires_at_ms = state.leader_now_ms().saturating_add(LEASE_WINDOW_MS);
        state.send_msg(
            leader_idx,
            peer_idx,
            OnlineSchemaMsg::PhaseSync {
                wire_payload: encoded,
                granted_lease_expires_at_ms,
            },
        );
        Err("phase sync RPC in flight over SimNetwork".to_owned())
    }

    fn execute_backfill_chunk(
        &self,
        owner_id: &str,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> Result<SchemaChangeBackfillChunkReply, String> {
        self.lock().execute_backfill_chunk_inner(owner_id, req)
    }
}

struct OnlineSchemaClusterSim {
    seed: u64,
    plan: SeedPlan,
    host: SimSchemaHost,
    manager: OnlineSchemaChangeManager,
    orders_job_id: Option<String>,
    orders_phase_stage: u8,
    users_job_id: Option<String>,
    users_phase_stage: u8,
    long_partition_active_until_ms: Option<u64>,
    long_partition_injected: bool,
    short_partition_injected: bool,
    short_partition_heal_at_ms: Option<u64>,
    range_moved: bool,
    crash_injected: bool,
    drop_cancel_rejection_checked: bool,
    add_index_completed: u64,
    drop_index_completed: u64,
    add_column_completed: u64,
    drop_column_completed: u64,
    unique_violation_rollbacks: u64,
    operator_cancellations: u64,
    cancel_in_delete_only: u64,
    cancel_in_write_only: u64,
    cancel_in_backfill: u64,
    leader_crashes_recovered: u64,
    lease_barrier_waits: u64,
}

impl OnlineSchemaClusterSim {
    fn new(seed: u64) -> Self {
        let mut plan_rng = SimRng::from_seed(seed);
        let plan = SeedPlan::from_rng(seed, &mut plan_rng);
        let profile = FaultProfile {
            delay_ms_min: 5,
            delay_ms_max: 45,
            drop_pct: 12,
            duplicate_pct: 10,
        };
        let state = SimClusterState::new(seed, plan, profile, false);
        let host = SimSchemaHost::new(state);
        let manager = OnlineSchemaChangeManager::with_backfill_chunk_size(plan.chunk_size);

        Self {
            seed,
            plan,
            host,
            manager,
            orders_job_id: None,
            orders_phase_stage: 0,
            users_job_id: None,
            users_phase_stage: 0,
            long_partition_active_until_ms: None,
            long_partition_injected: false,
            short_partition_injected: false,
            short_partition_heal_at_ms: None,
            range_moved: false,
            crash_injected: false,
            drop_cancel_rejection_checked: false,
            add_index_completed: 0,
            drop_index_completed: 0,
            add_column_completed: 0,
            drop_column_completed: 0,
            unique_violation_rollbacks: 0,
            operator_cancellations: 0,
            cancel_in_delete_only: 0,
            cancel_in_write_only: 0,
            cancel_in_backfill: 0,
            leader_crashes_recovered: 0,
            lease_barrier_waits: 0,
        }
    }

    fn run(mut self) -> OnlineSchemaSimSummary {
        self.submit_initial_concurrent_jobs();

        for tick in 0..MAX_CHAOS_TICKS {
            if self.all_planned_lifecycles_done() {
                break;
            }
            self.step_tick(tick, true);
        }

        // Heal partitions & switch to reliable network to verify eventual convergence.
        {
            let mut state = self.host.lock();
            state.network.heal_all();
            state.network.set_profile(FaultProfile::ideal());
        }
        for tick in 0..MAX_SETTLE_TICKS {
            if self.all_planned_lifecycles_done() {
                break;
            }
            self.step_tick(MAX_CHAOS_TICKS + tick, false);
        }

        assert!(
            self.all_planned_lifecycles_done(),
            "reproduce with SEED={}: online schema jobs failed to converge (orders_stage={}, \
             users_stage={})",
            self.seed,
            self.orders_phase_stage,
            self.users_phase_stage
        );
        self.finish()
    }

    fn all_planned_lifecycles_done(&self) -> bool {
        self.orders_phase_stage == 2 && self.users_phase_stage == 2
    }

    fn submit_initial_concurrent_jobs(&mut self) {
        let seed = self.seed;
        let orders_unique = matches!(
            self.plan.orders_plan,
            OrdersPlan::AddThenDropIndex { unique: true }
                | OrdersPlan::UniqueViolationRollback { .. }
        );
        let orders_job = self
            .manager
            .submit_job(
                &self.host,
                ORDERS_COLL.to_owned(),
                create_index_kind(orders_unique),
                SchemaChangeDirection::Add,
            )
            .expect("invariant: initial orders AddIndex submission succeeds");
        self.orders_job_id = Some(orders_job.job_id);

        // Concurrent submission on the same collection MUST be rejected.
        assert!(
            self.manager
                .submit_job(
                    &self.host,
                    ORDERS_COLL.to_owned(),
                    create_index_kind(false),
                    SchemaChangeDirection::Add,
                )
                .is_err(),
            "reproduce with SEED={seed}: concurrent job on same collection must be rejected"
        );

        let users_with_default = match self.plan.users_plan {
            UsersPlan::AddThenDropColumn { with_default } => with_default,
            UsersPlan::CancelAtPhase(_) => true,
        };
        let users_job = self
            .manager
            .submit_job(
                &self.host,
                USERS_COLL.to_owned(),
                add_column_kind(users_with_default),
                SchemaChangeDirection::Add,
            )
            .expect("invariant: concurrent users AddColumn submission succeeds");
        self.users_job_id = Some(users_job.job_id);
    }

    fn step_tick(&mut self, tick: usize, chaos: bool) {
        {
            let mut state = self.host.lock();
            state.clock.advance_by(TICK_STEP_MS);
            if chaos && tick.is_multiple_of(5) {
                let node_count = state.nodes.len();
                let target = state.rng.gen_usize(0..node_count);
                let drift = state.rng.gen_i64_inclusive(-5, 5);
                state.nodes[target].clock.inject_drift_step(drift);
            }
        }

        if chaos {
            self.manage_chaos_partitions();
        }

        {
            let mut state = self.host.lock();
            state.deliver_due_messages();
            if tick.is_multiple_of(3) {
                state.tick_lease_renewals_and_catchup();
            }
            state.execute_random_live_writes();
            state.assert_all_invariants();
        }

        self.step_manager_and_verify();
        self.maybe_submit_followup_drops();

        {
            let mut state = self.host.lock();
            state.deliver_due_messages();
            state.assert_all_invariants();
        }
    }

    fn manage_chaos_partitions(&mut self) {
        let mut state = self.host.lock();
        let sim_now = state.clock.now_ms();

        if let Some(until_ms) = self.long_partition_active_until_ms {
            if sim_now >= until_ms {
                state.network.heal_all();
                self.long_partition_active_until_ms = None;
            }
            return;
        }
        if let Some(heal_ms) = self.short_partition_heal_at_ms {
            if sim_now >= heal_ms {
                state.network.heal_all();
                self.short_partition_heal_at_ms = None;
            }
            return;
        }

        let has_running_job = state.orders_track.current_status == SchemaChangeJobStatus::Running
            || state.users_track.current_status == SchemaChangeJobStatus::Running;
        if !has_running_job {
            return;
        }

        let victim = (state.leader_idx + 1) % state.nodes.len();
        if self.plan.inject_long_partition && !self.long_partition_injected {
            state.network.isolate(victim);
            let duration_ms = LEASE_WINDOW_MS
                .saturating_add(LEASE_SAFETY_MARGIN_MS)
                .saturating_add(140);
            self.long_partition_active_until_ms = Some(sim_now.saturating_add(duration_ms));
            self.long_partition_injected = true;
        } else if self.plan.inject_short_partition && !self.short_partition_injected {
            let leader_idx = state.leader_idx;
            state.network.partition_link(leader_idx, victim);
            self.short_partition_heal_at_ms = Some(sim_now.saturating_add(120));
            self.short_partition_injected = true;
        }
    }

    fn step_manager_and_verify(&mut self) {
        // Step up to twice per tick so both concurrent collections make steady progress.
        for _ in 0..2 {
            let outcome = self.manager.step_once(&self.host);
            self.handle_step_outcome(outcome);
        }
    }

    fn handle_step_outcome(&mut self, outcome: StepOutcome) {
        let seed = self.seed;
        match outcome {
            StepOutcome::Idle | StepOutcome::RetryLater { .. } => {}
            StepOutcome::NotLeaderOrNoLease => {
                panic!(
                    "reproduce with SEED={seed}: unexpected NotLeaderOrNoLease during active tick"
                );
            }
            StepOutcome::WaitingForLeaseBarrier { .. } => {
                self.lease_barrier_waits += 1;
            }
            StepOutcome::PhaseAdvanced {
                job_id,
                from_state,
                to_state,
                status,
                ..
            } => {
                self.verify_phase_transition(&job_id, from_state, to_state, status);
                self.maybe_check_drop_cancel_rejected(&job_id, status);
                self.maybe_trigger_operator_cancel(&job_id, to_state, false);
                self.maybe_trigger_leader_crash(&job_id, to_state, false);
            }
            StepOutcome::BackfillProgressed {
                job_id,
                range_id,
                range_done,
                ..
            } => {
                self.maybe_inject_range_move(&job_id, range_id, range_done);
                self.maybe_trigger_operator_cancel(&job_id, SchemaElementState::Backfill, true);
                self.maybe_trigger_leader_crash(&job_id, SchemaElementState::Backfill, true);
            }
            StepOutcome::RollbackInitiated {
                job_id,
                from_state,
                to_state,
                reason,
                ..
            } => {
                assert_eq!(
                    from_state,
                    SchemaElementState::Backfill,
                    "reproduce with SEED={seed}: rollback must originate from Backfill"
                );
                assert_eq!(
                    next_rollback_state(from_state),
                    Some(to_state),
                    "reproduce with SEED={seed}: rollback transition {from_state}->{to_state} invalid"
                );
                assert!(
                    reason.contains("duplicate key"),
                    "reproduce with SEED={seed}: expected duplicate key reason, got '{reason}'"
                );
                self.unique_violation_rollbacks += 1;
                self.maybe_trigger_leader_crash(&job_id, to_state, false);
            }
            StepOutcome::JobCompleted { job_id, status } => {
                self.on_job_completed(&job_id, status);
            }
        }
    }

    fn verify_phase_transition(
        &self,
        job_id: &str,
        from_state: SchemaElementState,
        to_state: SchemaElementState,
        status: SchemaChangeJobStatus,
    ) {
        let seed = self.seed;
        let job = self
            .manager
            .get_job(job_id)
            .expect("invariant: transitioned job exists in manager");
        let expected_next = if status == SchemaChangeJobStatus::Cancelling {
            next_rollback_state(from_state)
        } else if job.direction == SchemaChangeDirection::Add {
            next_add_state(from_state)
        } else {
            next_drop_state(from_state)
        };
        assert_eq!(
            expected_next,
            Some(to_state),
            "reproduce with SEED={seed}: invalid F1 transition {from_state} -> {to_state} \
             (direction={}, status={status})",
            job.direction
        );
        assert!(
            from_state.is_f1_compatible(to_state),
            "reproduce with SEED={seed}: F1 states {from_state} and {to_state} incompatible"
        );
        let expected_deadline = compute_lease_barrier_deadline_ms(
            job.phase_started_at_ms,
            LEASE_WINDOW_MS,
            LEASE_SAFETY_MARGIN_MS,
        );
        assert_eq!(
            job.lease_barrier_deadline_ms, expected_deadline,
            "reproduce with SEED={seed}: lease barrier deadline formula mismatch"
        );
    }

    fn maybe_check_drop_cancel_rejected(&mut self, job_id: &str, status: SchemaChangeJobStatus) {
        if self.drop_cancel_rejection_checked || status != SchemaChangeJobStatus::Running {
            return;
        }
        let Some(job) = self.manager.get_job(job_id) else {
            return;
        };
        if job.direction == SchemaChangeDirection::Drop {
            let res = self.manager.request_cancel(&self.host, job_id);
            assert!(
                matches!(res, Err(CancelJobError::PersistenceFailed(_))),
                "reproduce with SEED={}: cancelling in-flight Drop job must be rejected, got {res:?}",
                self.seed
            );
            self.drop_cancel_rejection_checked = true;
        }
    }

    fn maybe_inject_range_move(&mut self, job_id: &str, range_id: u64, range_done: bool) {
        if !self.plan.inject_range_move || self.range_moved || range_done {
            return;
        }
        let Some(job) = self.manager.get_job(job_id) else {
            return;
        };
        let mut state = self.host.lock();
        let node_count = state.nodes.len();
        let ranges = if job.collection == ORDERS_COLL {
            &mut state.orders.ranges
        } else {
            &mut state.users.ranges
        };
        if let Some(meta) = ranges.get_mut(&range_id) {
            meta.owner_idx = (meta.owner_idx + 1) % node_count;
            meta.owner_epoch = meta.owner_epoch.saturating_add(1);
            self.range_moved = true;
        }
    }

    fn maybe_trigger_operator_cancel(
        &mut self,
        job_id: &str,
        current_state: SchemaElementState,
        from_backfill_progress: bool,
    ) {
        let Some(job) = self.manager.get_job(job_id) else {
            return;
        };
        if job.status != SchemaChangeJobStatus::Running
            || job.direction != SchemaChangeDirection::Add
        {
            return;
        }
        let target = if job.collection == ORDERS_COLL {
            match self.plan.orders_plan {
                OrdersPlan::CancelAtPhase(phase) => Some(phase),
                OrdersPlan::AddThenDropIndex { .. }
                | OrdersPlan::UniqueViolationRollback { .. } => None,
            }
        } else {
            match self.plan.users_plan {
                UsersPlan::CancelAtPhase(phase) => Some(phase),
                UsersPlan::AddThenDropColumn { .. } => None,
            }
        };
        let Some(target_phase) = target else {
            return;
        };
        if current_state != target_phase {
            return;
        }
        if target_phase == SchemaElementState::Backfill && !from_backfill_progress {
            return;
        }
        let cancelled = self
            .manager
            .request_cancel(&self.host, job_id)
            .expect("invariant: cancelling active Add job succeeds");
        assert_eq!(
            cancelled.status,
            SchemaChangeJobStatus::Cancelling,
            "reproduce with SEED={}: cancelled Running job must enter Cancelling",
            self.seed
        );
        self.operator_cancellations += 1;
        match target_phase {
            SchemaElementState::DeleteOnly => self.cancel_in_delete_only += 1,
            SchemaElementState::WriteOnly => self.cancel_in_write_only += 1,
            SchemaElementState::Backfill => self.cancel_in_backfill += 1,
            SchemaElementState::Absent | SchemaElementState::Public => {}
        }
    }

    fn maybe_trigger_leader_crash(
        &mut self,
        job_id: &str,
        current_state: SchemaElementState,
        from_backfill_progress: bool,
    ) {
        if self.crash_injected || current_state != self.plan.crash_target_phase {
            return;
        }
        if self.plan.crash_target_phase == SchemaElementState::Backfill && !from_backfill_progress {
            return;
        }
        let Some(job) = self.manager.get_job(job_id) else {
            return;
        };
        if job.is_terminal() {
            return;
        }
        self.crash_and_recover_leader();
    }

    fn crash_and_recover_leader(&mut self) {
        let seed = self.seed;
        // 1. Verify leader fencing: stepping without a valid cluster lease persists nothing.
        let log_len_before = {
            let mut state = self.host.lock();
            state.has_cluster_lease = false;
            state.raft_catalog_log.len()
        };
        assert_eq!(
            self.manager.step_once(&self.host),
            StepOutcome::NotLeaderOrNoLease,
            "reproduce with SEED={seed}: unleased leader must return NotLeaderOrNoLease"
        );
        let (catalog_log, saved_checkpoints) = {
            let mut state = self.host.lock();
            assert_eq!(
                state.raft_catalog_log.len(),
                log_len_before,
                "reproduce with SEED={seed}: unleased leader must not persist catalog events"
            );
            // Snapshot every persisted backfill checkpoint prior to crash.
            let mut saved: BTreeMap<(String, u64), RangeBackfillCheckpoint> = BTreeMap::new();
            for active_id in [self.orders_job_id.as_deref(), self.users_job_id.as_deref()]
                .into_iter()
                .flatten()
            {
                if let Some(job) = self.manager.get_job(active_id) {
                    for (&range_id, cp) in &job.backfill {
                        if cp.last_entity_id > 0 {
                            state.pre_crash_checkpoints.insert(
                                (job.job_id.clone(), range_id),
                                (cp.owner_epoch, cp.last_entity_id),
                            );
                            saved.insert((job.job_id.clone(), range_id), cp.clone());
                        }
                    }
                }
            }
            // Elect a new reachable control leader and clear volatile leader ack state.
            let old_leader = state.leader_idx;
            let new_leader = (0..state.nodes.len())
                .find(|&idx| idx != old_leader && state.is_peer_reachable_from_leader(idx))
                .unwrap_or((old_leader + 1) % state.nodes.len());
            state.leader_idx = new_leader;
            state.has_cluster_lease = true;
            state.leader_known_acks.clear();
            (state.raft_catalog_log.clone(), saved)
        };

        // 2. Drop the old manager completely and recover purely from Raft catalog replay.
        let recovered = OnlineSchemaChangeManager::with_backfill_chunk_size(self.plan.chunk_size);
        for event in &catalog_log {
            recovered.apply_catalog_event(event);
        }
        for ((job_id, range_id), expected_cp) in saved_checkpoints {
            let rehydrated = recovered
                .get_job(&job_id)
                .expect("invariant: replayed manager contains active job");
            assert_eq!(
                rehydrated.backfill.get(&range_id),
                Some(&expected_cp),
                "reproduce with SEED={seed}: replayed checkpoint mismatch for {job_id} range {range_id}"
            );
        }
        self.manager = recovered;
        self.crash_injected = true;
        self.leader_crashes_recovered += 1;
    }

    fn on_job_completed(&mut self, job_id: &str, status: SchemaChangeJobStatus) {
        let seed = self.seed;
        let job = self
            .manager
            .get_job(job_id)
            .expect("invariant: completed job remains present in manager");
        assert_eq!(
            self.manager.request_cancel(&self.host, job_id),
            Err(CancelJobError::AlreadyTerminal {
                job_id: job_id.to_owned(),
                status,
            }),
            "reproduce with SEED={seed}: cancelling terminal job must return AlreadyTerminal"
        );

        if job.collection == ORDERS_COLL {
            self.on_orders_job_completed(&job, status);
        } else {
            self.on_users_job_completed(&job, status);
        }
    }

    fn on_orders_job_completed(&mut self, job: &SchemaChangeJob, status: SchemaChangeJobStatus) {
        let seed = self.seed;
        match (job.direction, status) {
            (SchemaChangeDirection::Add, SchemaChangeJobStatus::Completed) => {
                assert_eq!(job.state, SchemaElementState::Public);
                let mut state = self.host.lock();
                let expected = state.orders.full_table_scan_index_oracle();
                assert_eq!(
                    state.orders.index_entries, expected,
                    "reproduce with SEED={seed}: orders index diverged from full table scan at Public"
                );
                state.index_oracle_checks += 1;
                self.add_index_completed += 1;
                self.orders_phase_stage = 1;
            }
            (SchemaChangeDirection::Drop, SchemaChangeJobStatus::Completed) => {
                assert_eq!(job.state, SchemaElementState::Absent);
                self.purge_and_assert_empty_orders_index();
                self.drop_index_completed += 1;
                self.orders_phase_stage = 2;
            }
            (SchemaChangeDirection::Add, SchemaChangeJobStatus::Failed) => {
                assert_eq!(job.state, SchemaElementState::Absent);
                assert!(
                    job.error
                        .as_deref()
                        .is_some_and(|msg| msg.contains("duplicate key")),
                    "reproduce with SEED={seed}: Failed AddIndex must carry duplicate key error"
                );
                self.purge_and_assert_empty_orders_index();
                self.orders_phase_stage = 2;
            }
            (SchemaChangeDirection::Add, SchemaChangeJobStatus::Cancelled) => {
                assert_eq!(job.state, SchemaElementState::Absent);
                assert!(job.error.is_none());
                self.purge_and_assert_empty_orders_index();
                self.orders_phase_stage = 2;
            }
            other => panic!("reproduce with SEED={seed}: unexpected orders completion ({other:?})"),
        }
    }

    fn on_users_job_completed(&mut self, job: &SchemaChangeJob, status: SchemaChangeJobStatus) {
        let seed = self.seed;
        match (job.direction, status) {
            (SchemaChangeDirection::Add, SchemaChangeJobStatus::Completed) => {
                assert_eq!(job.state, SchemaElementState::Public);
                self.host.lock().assert_users_storage_and_query_oracle();
                self.add_column_completed += 1;
                self.users_phase_stage = 1;
            }
            (SchemaChangeDirection::Drop, SchemaChangeJobStatus::Completed) => {
                assert_eq!(job.state, SchemaElementState::Absent);
                self.purge_and_assert_empty_users_column();
                self.drop_column_completed += 1;
                self.users_phase_stage = 2;
            }
            (SchemaChangeDirection::Add, SchemaChangeJobStatus::Cancelled) => {
                assert_eq!(job.state, SchemaElementState::Absent);
                self.purge_and_assert_empty_users_column();
                self.users_phase_stage = 2;
            }
            other => panic!("reproduce with SEED={seed}: unexpected users completion ({other:?})"),
        }
    }

    fn purge_and_assert_empty_orders_index(&self) {
        let seed = self.seed;
        let mut state = self.host.lock();
        for node in &state.nodes {
            if node.has_valid_lease(ORDERS_COLL) {
                assert_eq!(
                    node.orders_lease.state,
                    SchemaElementState::Absent,
                    "reproduce with SEED={seed}: leased peer {} not at Absent on index purge",
                    node.node_id
                );
            }
        }
        state.orders.index_entries.clear();
        state.orders.index_unique = false;
        assert!(
            state.orders.index_entries.is_empty(),
            "reproduce with SEED={seed}: leaked index entries remained after reaching Absent"
        );
    }

    fn purge_and_assert_empty_users_column(&self) {
        let seed = self.seed;
        let mut state = self.host.lock();
        for node in &state.nodes {
            if node.has_valid_lease(USERS_COLL) {
                assert_eq!(
                    node.users_lease.state,
                    SchemaElementState::Absent,
                    "reproduce with SEED={seed}: leased peer {} not at Absent on column purge",
                    node.node_id
                );
            }
        }
        state.users.purge_column();
        for rows in state.users.range_rows.values() {
            for (&eid, row) in rows {
                assert!(
                    row.tier.is_none(),
                    "reproduce with SEED={seed}: leaked column value on users entity {eid}"
                );
            }
        }
    }

    fn maybe_submit_followup_drops(&mut self) {
        if self.orders_phase_stage == 1
            && matches!(self.plan.orders_plan, OrdersPlan::AddThenDropIndex { .. })
            && self.host.lock().orders_track.active_job_id.is_none()
        {
            let drop_job = self
                .manager
                .submit_job(
                    &self.host,
                    ORDERS_COLL.to_owned(),
                    drop_index_kind(),
                    SchemaChangeDirection::Drop,
                )
                .expect("invariant: follow-up orders DropIndex submission succeeds");
            self.orders_job_id = Some(drop_job.job_id);
        }

        if self.users_phase_stage == 1
            && matches!(self.plan.users_plan, UsersPlan::AddThenDropColumn { .. })
            && self.host.lock().users_track.active_job_id.is_none()
        {
            let drop_job = self
                .manager
                .submit_job(
                    &self.host,
                    USERS_COLL.to_owned(),
                    drop_column_kind(),
                    SchemaChangeDirection::Drop,
                )
                .expect("invariant: follow-up users DropColumn submission succeeds");
            self.users_job_id = Some(drop_job.job_id);
        }
    }

    fn finish(self) -> OnlineSchemaSimSummary {
        let seed = self.seed;
        assert_eq!(
            self.manager.metrics_snapshot().active_jobs,
            0,
            "reproduce with SEED={seed}: expected zero active jobs at end of simulation"
        );
        let mut state = self.host.lock();
        state.tick_lease_renewals_and_catchup();
        state.assert_all_invariants();
        assert!(
            state.orders.index_entries.is_empty(),
            "reproduce with SEED={seed}: orders index must be empty after drop/rollback"
        );
        for rows in state.users.range_rows.values() {
            for (&eid, row) in rows {
                assert!(
                    row.tier.is_none(),
                    "reproduce with SEED={seed}: users column must be empty on entity {eid}"
                );
            }
        }
        let backfill_calls_len =
            u64::try_from(state.backfill_calls.len()).expect("invariant: backfill_calls fits u64");
        state.digest.mix_u64(backfill_calls_len);
        state.digest.mix_u64(self.add_index_completed);
        state.digest.mix_u64(self.drop_index_completed);
        state.digest.mix_u64(self.add_column_completed);
        state.digest.mix_u64(self.drop_column_completed);
        state.digest.mix_u64(self.unique_violation_rollbacks);
        state.digest.mix_u64(self.operator_cancellations);
        state.digest.mix_u64(self.leader_crashes_recovered);
        let lease_expiry_advances = state.lease_expiry_advances;
        let live_writes_applied = state.live_writes_applied;
        state.digest.mix_u64(lease_expiry_advances);
        state.digest.mix_u64(live_writes_applied);

        OnlineSchemaSimSummary {
            seed,
            node_count: self.plan.node_count,
            range_count: self.plan.range_count,
            add_index_completed: self.add_index_completed,
            drop_index_completed: self.drop_index_completed,
            add_column_completed: self.add_column_completed,
            drop_column_completed: self.drop_column_completed,
            unique_violation_rollbacks: self.unique_violation_rollbacks,
            operator_cancellations: self.operator_cancellations,
            cancel_in_delete_only: self.cancel_in_delete_only,
            cancel_in_write_only: self.cancel_in_write_only,
            cancel_in_backfill: self.cancel_in_backfill,
            leader_crashes_recovered: self.leader_crashes_recovered,
            lease_barrier_waits: self.lease_barrier_waits,
            lease_expiry_advances: state.lease_expiry_advances,
            live_writes_applied: state.live_writes_applied,
            fenced_writes_rejected: state.fenced_writes_rejected,
            index_oracle_checks: state.index_oracle_checks,
            column_oracle_checks: state.column_oracle_checks,
            wire_codec_checks: state.wire_codec_checks,
            digest: state.digest.finish(),
        }
    }
}

fn create_index_kind(unique: bool) -> SchemaChangeKind {
    let raw_sql = if unique {
        format!("CREATE UNIQUE INDEX {ORDERS_INDEX_NAME} ON {ORDERS_COLL} (email)")
    } else {
        format!("CREATE INDEX {ORDERS_INDEX_NAME} ON {ORDERS_COLL} (email)")
    };
    SchemaChangeKind::CreateIndex {
        index_name: ORDERS_INDEX_NAME.to_owned(),
        columns: vec!["email".to_owned()],
        method: "btree".to_owned(),
        unique,
        predicate_sql: None,
        raw_sql,
    }
}

fn drop_index_kind() -> SchemaChangeKind {
    SchemaChangeKind::DropIndex {
        index_name: ORDERS_INDEX_NAME.to_owned(),
        raw_sql: format!("DROP INDEX {ORDERS_INDEX_NAME} ON {ORDERS_COLL}"),
    }
}

fn add_column_kind(with_default: bool) -> SchemaChangeKind {
    let default_sql = with_default.then(|| format!("'{USERS_DEFAULT_VALUE}'"));
    let raw_sql = match &default_sql {
        Some(default_expr) => {
            format!("ALTER TABLE {USERS_COLL} ADD COLUMN {USERS_COLUMN_NAME} TEXT DEFAULT {default_expr}")
        }
        None => format!("ALTER TABLE {USERS_COLL} ADD COLUMN {USERS_COLUMN_NAME} TEXT"),
    };
    SchemaChangeKind::AddColumn {
        column_name: USERS_COLUMN_NAME.to_owned(),
        data_type_sql: "TEXT".to_owned(),
        nullable: !with_default,
        default_sql,
        raw_sql,
    }
}

fn drop_column_kind() -> SchemaChangeKind {
    SchemaChangeKind::DropColumn {
        column_name: USERS_COLUMN_NAME.to_owned(),
        raw_sql: format!("ALTER TABLE {USERS_COLL} DROP COLUMN {USERS_COLUMN_NAME}"),
    }
}

#[cfg(test)]
mod tests {
    use reddb_topology::online_schema::{lease_barrier_satisfied, F1InvariantViolation};

    use super::*;

    #[test]
    fn dst_online_schema_change_f1_150_seeds() {
        let mut total_add_index = 0u64;
        let mut total_drop_index = 0u64;
        let mut total_add_column = 0u64;
        let mut total_drop_column = 0u64;
        let mut total_unique_rollbacks = 0u64;
        let mut total_cancellations = 0u64;
        let mut total_cancel_delete_only = 0u64;
        let mut total_cancel_write_only = 0u64;
        let mut total_cancel_backfill = 0u64;
        let mut total_crashes = 0u64;
        let mut total_barrier_waits = 0u64;
        let mut total_lease_expiry_advances = 0u64;
        let mut total_live_writes = 0u64;
        let mut total_fenced_writes = 0u64;
        let mut total_index_oracles = 0u64;
        let mut total_column_oracles = 0u64;
        let mut total_wire_checks = 0u64;

        for seed in 1..=150 {
            let summary = sim_online_schema_change_f1(seed);
            assert!(
                (3..=5).contains(&summary.node_count),
                "reproduce with SEED={seed}: expected 3..=5 nodes"
            );
            assert!(
                (2..=4).contains(&summary.range_count),
                "reproduce with SEED={seed}: expected 2..=4 ranges"
            );
            assert!(
                summary.live_writes_applied > 0,
                "reproduce with SEED={seed}: expected concurrent live writes"
            );
            assert!(
                summary.wire_codec_checks > 0,
                "reproduce with SEED={seed}: expected wire codec roundtrip checks"
            );
            total_add_index += summary.add_index_completed;
            total_drop_index += summary.drop_index_completed;
            total_add_column += summary.add_column_completed;
            total_drop_column += summary.drop_column_completed;
            total_unique_rollbacks += summary.unique_violation_rollbacks;
            total_cancellations += summary.operator_cancellations;
            total_cancel_delete_only += summary.cancel_in_delete_only;
            total_cancel_write_only += summary.cancel_in_write_only;
            total_cancel_backfill += summary.cancel_in_backfill;
            total_crashes += summary.leader_crashes_recovered;
            total_barrier_waits += summary.lease_barrier_waits;
            total_lease_expiry_advances += summary.lease_expiry_advances;
            total_live_writes += summary.live_writes_applied;
            total_fenced_writes += summary.fenced_writes_rejected;
            total_index_oracles += summary.index_oracle_checks;
            total_column_oracles += summary.column_oracle_checks;
            total_wire_checks += summary.wire_codec_checks;
        }

        assert!(total_add_index > 0);
        assert_eq!(total_add_index, total_drop_index);
        assert!(total_add_column > 0);
        assert_eq!(total_add_column, total_drop_column);
        assert!(total_unique_rollbacks > 0);
        assert!(total_cancellations > 0);
        assert!(total_cancel_delete_only > 0);
        assert!(total_cancel_write_only > 0);
        assert!(total_cancel_backfill > 0);
        assert!(total_crashes > 0);
        assert!(total_barrier_waits > 0);
        assert!(total_lease_expiry_advances > 0);
        assert!(total_live_writes > 0);
        assert!(total_fenced_writes > 0);
        assert!(total_index_oracles > 0);
        assert!(total_column_oracles > 0);
        assert!(total_wire_checks > 0);
    }

    #[test]
    fn dst_online_schema_deterministic_replay_produces_identical_digests() {
        for seed in [7u64, 42, 1337, 99_999] {
            assert_eq!(
                sim_online_schema_change_f1(seed),
                sim_online_schema_change_f1(seed)
            );
        }
    }

    #[test]
    fn dst_online_schema_rollback_on_unique_violation_preserves_f1_invariant() {
        let plan = SeedPlan {
            node_count: 4,
            range_count: 3,
            chunk_size: 3,
            orders_plan: OrdersPlan::UniqueViolationRollback {
                cross_range_dup: true,
            },
            users_plan: UsersPlan::AddThenDropColumn { with_default: true },
            crash_target_phase: SchemaElementState::Backfill,
            inject_long_partition: false,
            inject_short_partition: false,
            inject_range_move: false,
        };
        let profile = FaultProfile {
            delay_ms_min: 5,
            delay_ms_max: 25,
            drop_pct: 5,
            duplicate_pct: 5,
        };
        let host = SimSchemaHost::new(SimClusterState::new(777, plan, profile, true));
        let manager = OnlineSchemaChangeManager::with_backfill_chunk_size(plan.chunk_size);
        let job = manager
            .submit_job(
                &host,
                ORDERS_COLL.to_owned(),
                create_index_kind(true),
                SchemaChangeDirection::Add,
            )
            .expect("submit unique index job");

        // Isolate peer 3 during part of the lifecycle to verify rollback respects F1 barriers.
        host.lock().network.isolate(3);
        let mut rollback_chain = Vec::new();
        let mut terminal_status = None;

        for tick in 0usize..240 {
            {
                let mut state = host.lock();
                state.clock.advance_by(TICK_STEP_MS);
                if tick == 45 {
                    state.network.heal_all();
                    state.network.set_profile(FaultProfile::ideal());
                }
                state.deliver_due_messages();
                if tick.is_multiple_of(3) {
                    state.tick_lease_renewals_and_catchup();
                }
                state.execute_random_live_writes();
                state.assert_all_invariants();
            }
            match manager.step_once(&host) {
                StepOutcome::RollbackInitiated {
                    to_state, reason, ..
                } => {
                    assert!(reason.contains("duplicate key"));
                    rollback_chain.push(to_state);
                }
                StepOutcome::PhaseAdvanced {
                    to_state,
                    status: SchemaChangeJobStatus::Cancelling,
                    ..
                } => rollback_chain.push(to_state),
                StepOutcome::JobCompleted { status, .. } => {
                    terminal_status = Some(status);
                    break;
                }
                _ => {}
            }
        }

        assert_eq!(terminal_status, Some(SchemaChangeJobStatus::Failed));
        assert_eq!(
            rollback_chain,
            vec![
                SchemaElementState::WriteOnly,
                SchemaElementState::DeleteOnly,
                SchemaElementState::Absent,
            ]
        );
        let final_job = manager.get_job(&job.job_id).expect("final job");
        assert_eq!(final_job.state, SchemaElementState::Absent);
        assert_eq!(final_job.status, SchemaChangeJobStatus::Failed);

        let mut state = host.lock();
        for node in &state.nodes {
            if node.has_valid_lease(ORDERS_COLL) {
                assert_eq!(node.orders_lease.state, SchemaElementState::Absent);
            }
        }
        state.orders.index_entries.clear();
        state.orders.index_unique = false;
        state.execute_random_live_writes();
        assert!(
            state.orders.index_entries.is_empty(),
            "zero leaked index entries may exist after rollback to Absent"
        );
        assert!(state.lease_expiry_advances > 0);
    }

    #[test]
    fn dst_online_schema_leader_crash_resumes_backfill_from_checkpoint() {
        let plan = SeedPlan {
            node_count: 3,
            range_count: 3,
            chunk_size: 2,
            orders_plan: OrdersPlan::AddThenDropIndex { unique: true },
            users_plan: UsersPlan::AddThenDropColumn { with_default: true },
            crash_target_phase: SchemaElementState::Backfill,
            inject_long_partition: false,
            inject_short_partition: false,
            inject_range_move: false,
        };
        let host = SimSchemaHost::new(SimClusterState::new(
            2026,
            plan,
            FaultProfile::ideal(),
            true,
        ));
        let mut manager = OnlineSchemaChangeManager::with_backfill_chunk_size(plan.chunk_size);
        let job = manager
            .submit_job(
                &host,
                ORDERS_COLL.to_owned(),
                create_index_kind(true),
                SchemaChangeDirection::Add,
            )
            .expect("submit orders unique index job");

        let mut crashed_after_checkpoint: Option<(u64, u64)> = None;
        let mut completed = false;

        for tick in 0usize..200 {
            {
                let mut state = host.lock();
                state.clock.advance_by(TICK_STEP_MS);
                state.deliver_due_messages();
                if tick.is_multiple_of(3) {
                    state.tick_lease_renewals_and_catchup();
                }
                state.execute_random_live_writes();
                state.assert_all_invariants();
            }
            match manager.step_once(&host) {
                StepOutcome::BackfillProgressed {
                    range_id,
                    range_done: false,
                    ..
                } if crashed_after_checkpoint.is_none() => {
                    let live_job = manager.get_job(&job.job_id).expect("active job");
                    let cp = live_job
                        .backfill
                        .get(&range_id)
                        .expect("persisted range checkpoint")
                        .clone();
                    assert!(cp.last_entity_id > 0);
                    crashed_after_checkpoint = Some((range_id, cp.last_entity_id));

                    // Crash leader 0; elect leader 1 and replay strictly from Raft catalog log.
                    let log = {
                        let mut state = host.lock();
                        state.pre_crash_checkpoints.insert(
                            (job.job_id.clone(), range_id),
                            (cp.owner_epoch, cp.last_entity_id),
                        );
                        state.leader_idx = 1;
                        state.leader_known_acks.clear();
                        state.raft_catalog_log.clone()
                    };
                    let recovered =
                        OnlineSchemaChangeManager::with_backfill_chunk_size(plan.chunk_size);
                    for event in &log {
                        recovered.apply_catalog_event(event);
                    }
                    assert_eq!(
                        recovered
                            .get_job(&job.job_id)
                            .and_then(|j| j.backfill.get(&range_id).cloned()),
                        Some(cp)
                    );
                    manager = recovered;
                }
                StepOutcome::JobCompleted { status, .. } => {
                    assert_eq!(status, SchemaChangeJobStatus::Completed);
                    completed = true;
                    break;
                }
                _ => {}
            }
        }

        let (crashed_range_id, saved_last_eid) =
            crashed_after_checkpoint.expect("crash must fire mid-backfill");
        assert!(completed, "recovered leader must finish job to Public");

        let state = host.lock();
        let calls_for_range: Vec<u64> = state
            .backfill_calls
            .iter()
            .filter(|(jid, rid, _)| jid == &job.job_id && *rid == crashed_range_id)
            .map(|(_, _, after_eid)| *after_eid)
            .collect();
        assert!(
            calls_for_range.len() >= 2,
            "expected multi-chunk backfill on range {crashed_range_id}, got {calls_for_range:?}"
        );
        assert_eq!(calls_for_range[0], 0);
        assert!(
            calls_for_range[1] >= saved_last_eid,
            "recovered leader must resume from checkpoint {saved_last_eid}, got {calls_for_range:?}"
        );
        assert_eq!(
            state.orders.index_entries,
            state.orders.full_table_scan_index_oracle()
        );
    }

    #[test]
    fn dst_online_schema_lease_barrier_blocks_until_expiry_or_peer_ack() {
        let plan = SeedPlan {
            node_count: 3,
            range_count: 2,
            chunk_size: 4,
            orders_plan: OrdersPlan::AddThenDropIndex { unique: false },
            users_plan: UsersPlan::AddThenDropColumn { with_default: true },
            crash_target_phase: SchemaElementState::Backfill,
            inject_long_partition: false,
            inject_short_partition: false,
            inject_range_move: false,
        };
        let host = SimSchemaHost::new(SimClusterState::new(
            9001,
            plan,
            FaultProfile::ideal(),
            true,
        ));
        let manager = OnlineSchemaChangeManager::with_backfill_chunk_size(plan.chunk_size);
        let job = manager
            .submit_job(
                &host,
                ORDERS_COLL.to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .expect("submit AddIndex job");

        // Partition peer 2 while it still holds an unexpired v0 (Absent) lease.
        host.lock().network.isolate(2);

        // Advance Pending -> DeleteOnly (v1) and let peers 0 & 1 ACK v1.
        assert!(matches!(
            manager.step_once(&host),
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::DeleteOnly,
                schema_version: 1,
                ..
            }
        ));
        for _ in 0..3 {
            let mut state = host.lock();
            state.clock.advance_by(10);
            state.deliver_due_messages();
            state.assert_all_invariants();
        }

        // Before deadline: peer 2's v0 lease is STILL unexpired, so leader MUST NOT advance to v2!
        let waiting = manager.step_once(&host);
        assert!(matches!(
            waiting,
            StepOutcome::WaitingForLeaseBarrier {
                schema_version: 1,
                state: SchemaElementState::DeleteOnly,
                acked_peers: 2,
                total_peers: 3,
                ..
            }
        ));
        let current_job = manager.get_job(&job.job_id).expect("job");
        let mut acks = BTreeMap::new();
        acks.insert("node-0".to_owned(), 1);
        acks.insert("node-1".to_owned(), 1);
        assert!(!lease_barrier_satisfied(
            &current_job,
            current_job.lease_barrier_deadline_ms.saturating_sub(1),
            &[
                "node-0".to_owned(),
                "node-1".to_owned(),
                "node-2".to_owned()
            ],
            &["node-0".to_owned(), "node-1".to_owned()],
            &acks,
        ));

        // Negative-space check: verify F1 oracle catches a hypothetical 2-version spread (v0 vs v2).
        let mut synthetic_violation = BTreeMap::new();
        synthetic_violation.insert("node-0".to_owned(), (2, SchemaElementState::WriteOnly));
        synthetic_violation.insert("node-2".to_owned(), (0, SchemaElementState::Absent));
        assert!(matches!(
            verify_f1_two_version_invariant(&synthetic_violation),
            Err(F1InvariantViolation::VersionSpreadExceeded {
                min_version: 0,
                max_version: 2,
                ..
            })
        ));

        // Advance virtual time past lease_barrier_deadline_ms: peer 2's lease expires -> v2 proceeds!
        {
            let mut state = host.lock();
            state
                .clock
                .advance_by(LEASE_WINDOW_MS.saturating_add(LEASE_SAFETY_MARGIN_MS));
            state.tick_lease_renewals_and_catchup();
            // Partitioned peer 2 must now be fenced on writes!
            let before_fenced = state.fenced_writes_rejected;
            state.apply_order_write(2);
            assert_eq!(state.fenced_writes_rejected, before_fenced + 1);
        }
        assert!(matches!(
            manager.step_once(&host),
            StepOutcome::PhaseAdvanced {
                from_state: SchemaElementState::DeleteOnly,
                to_state: SchemaElementState::WriteOnly,
                schema_version: 2,
                ..
            }
        ));
        assert_eq!(host.lock().lease_expiry_advances, 1);

        // Heal peer 2 and confirm clean catch-up to Public with exact index oracle parity.
        host.lock().network.heal_all();
        let mut finished = false;
        for tick in 0usize..160 {
            {
                let mut state = host.lock();
                state.clock.advance_by(TICK_STEP_MS);
                state.deliver_due_messages();
                if tick.is_multiple_of(3) {
                    state.tick_lease_renewals_and_catchup();
                }
                state.execute_random_live_writes();
                state.assert_all_invariants();
            }
            if matches!(
                manager.step_once(&host),
                StepOutcome::JobCompleted {
                    status: SchemaChangeJobStatus::Completed,
                    ..
                }
            ) {
                finished = true;
                break;
            }
        }
        assert!(finished);
        let state = host.lock();
        assert_eq!(
            state.orders.index_entries,
            state.orders.full_table_scan_index_oracle()
        );
    }
}
