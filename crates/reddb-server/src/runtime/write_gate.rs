use crate::storage::unified::store::disk_room::RoomUse;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};

use crate::api::{RedDBError, RedDBOptions, RedDBResult};
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::cluster::{
    admit_durable_write, CollectionId, DurableWriteReject, HotMirrorCandidate,
    HotMirrorPromotionRefusal, LeasedOwner, NodeIdentity, OwnershipEpoch, OwnershipLease,
    PlacementMetadata, RangeBounds, RangeId, RangeOwnership, ShardKeyMode, ShardOwnershipCatalog,
    SupervisorTerm,
};
use crate::replication::cdc::RangeAuthority;
use crate::replication::flow_control::{Admission, FlowController};
use crate::replication::ReplicationRole;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::telemetry::operator_event::OperatorEvent;

pub const FLOW_CONTROL_SOFT_TARGET_ENV: &str = "RED_REPLICATION_FLOW_CONTROL_SOFT_TARGET_LSN";

const RESERVED_GLOBAL_SYSTEM_COLLECTION: &str = "system.global";
const RESERVED_GLOBAL_SYSTEM_RANGE_ID: u64 = 0;
const RESERVED_GLOBAL_SYSTEM_RANGE_KEY: &[u8] = b"reserved-global-system-range";
const DEFAULT_PRIMARY_REPLICA_OWNER: &str = "CN=primary-replica-primary,O=reddb";

const ROLE_OPEN: u8 = 0;
const ROLE_DEMOTING: u8 = 1;
const ROLE_REPLICA: u8 = 2;

fn role_gate(role: &ReplicationRole) -> u8 {
    match role {
        ReplicationRole::Standalone | ReplicationRole::Primary => ROLE_OPEN,
        ReplicationRole::Replica { .. } => ROLE_REPLICA,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    Dml,
    Delete,
    Ddl,
    Drop,
    IndexBuild,
    Maintenance,
    Backup,
    Serverless,
    History,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CooperativeHandoffOutcome {
    pub range_identity: String,
    pub previous_owner: String,
    pub new_owner: String,
    pub previous_epoch: u64,
    pub new_epoch: u64,
    pub commit_watermark: u64,
    pub target_lsn: u64,
}

impl WriteKind {
    fn label(self) -> &'static str {
        match self {
            WriteKind::Dml | WriteKind::Delete => "DML",
            WriteKind::Ddl | WriteKind::Drop => "DDL",
            WriteKind::IndexBuild => "index build",
            WriteKind::Maintenance => "maintenance",
            WriteKind::Backup => "backup trigger",
            WriteKind::Serverless => "serverless lifecycle",
            WriteKind::History => "branch or checkpoint change",
        }
    }
    pub(crate) fn room_use(self) -> RoomUse {
        match self {
            WriteKind::Dml | WriteKind::Ddl | WriteKind::IndexBuild | WriteKind::History => {
                RoomUse::Takes
            }
            WriteKind::Delete
            | WriteKind::Drop
            | WriteKind::Maintenance
            | WriteKind::Backup
            | WriteKind::Serverless => RoomUse::Frees,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LeaseGateState {
    NotRequired = 0,
    Held = 1,
    NotHeld = 2,
}

impl LeaseGateState {
    fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Held,
            2 => Self::NotHeld,
            _ => Self::NotRequired,
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Self::NotRequired => "not_required",
            Self::Held => "held",
            Self::NotHeld => "not_held",
        }
    }
}

#[derive(Debug)]
pub struct WriteGate {
    read_only: AtomicBool,
    role_gate: AtomicU8,
    role: parking_lot::RwLock<ReplicationRole>,
    lease: AtomicU8,
    lease_deadline: parking_lot::RwLock<Option<std::time::Instant>>,
    auto_paused: AtomicBool,
    last_archive_at_ms: AtomicU64,
    pause_threshold_secs: AtomicU64,
    flow: FlowController,
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    ownership: parking_lot::RwLock<Option<OwnershipAdmissionGate>>,
    stopping: AtomicBool,
}

impl WriteGate {
    pub fn from_options(options: &RedDBOptions) -> Self {
        let soft_target = std::env::var(FLOW_CONTROL_SOFT_TARGET_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(0);
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let ownership = match options.replication.role {
            ReplicationRole::Primary | ReplicationRole::Replica { .. } => {
                Some(OwnershipAdmissionGate::primary_replica(
                    DEFAULT_PRIMARY_REPLICA_OWNER,
                    options.replication.term,
                ))
            }
            ReplicationRole::Standalone => None,
        };
        Self {
            read_only: AtomicBool::new(options.read_only),
            role_gate: AtomicU8::new(role_gate(&options.replication.role)),
            role: parking_lot::RwLock::new(options.replication.role.clone()),
            lease: AtomicU8::new(LeaseGateState::NotRequired as u8),
            lease_deadline: parking_lot::RwLock::new(None),
            auto_paused: AtomicBool::new(false),
            last_archive_at_ms: AtomicU64::new(0),
            pause_threshold_secs: AtomicU64::new(0),
            flow: FlowController::new(soft_target, options.replication.quorum.clone()),
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            ownership: parking_lot::RwLock::new(ownership),
            stopping: AtomicBool::new(false),
        }
    }
    pub(crate) fn begin_stop(&self) {
        self.stopping.store(true, Ordering::Release);
    }
    pub fn check(&self, kind: WriteKind) -> RedDBResult<()> {
        self.check_consent(kind).map(|_| ())
    }
    pub fn check_consent(&self, kind: WriteKind) -> RedDBResult<crate::application::WriteConsent> {
        let role = self.role_gate.load(Ordering::Acquire);
        if role != ROLE_OPEN {
            let reason = if role == ROLE_DEMOTING {
                "demoting to a replica"
            } else {
                "a replica"
            };
            crate::bail!(
                ReadOnly,
                "instance is {reason} — {} rejected on public surface; run it on the primary",
                kind.label()
            );
        }
        crate::bail_if!(
            self.stopping.load(Ordering::Acquire)
                && matches!(
                    kind,
                    WriteKind::Dml
                        | WriteKind::Delete
                        | WriteKind::Ddl
                        | WriteKind::Drop
                        | WriteKind::IndexBuild
                        | WriteKind::History
                ),
            ReadOnly,
            "server is stopping — {} rejected; try again after the restart",
            kind.label()
        );
        crate::bail_if!(
            matches!(self.lease_state(), LeaseGateState::NotHeld),
            ReadOnly,
            "writer lease not held — {} rejected (serverless fence)",
            kind.label()
        );
        self.check_ownership(kind)?;
        crate::bail_if!(
            self.read_only.load(Ordering::Acquire),
            ReadOnly,
            "instance is configured read_only — {} rejected",
            kind.label()
        );
        crate::bail_if!(
            self.auto_paused.load(Ordering::Acquire),
            ReadOnly,
            "instance is paused — WAL archive lag exceeded threshold — {} rejected",
            kind.label()
        );
        crate::bail_if!(matches!(self.flow.try_admit(), Admission::Throttled), ReadOnly, "write admission throttled — in-quorum replica lag exceeded soft target ({} records) — {} rejected",
                self.flow.soft_target_lsn(),
                kind.label());
        Ok(crate::application::WriteConsent {
            kind,
            _seal: crate::application::WriteConsentSeal::new(),
        })
    }
    pub fn is_read_only(&self) -> bool {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        let ownership_fenced = self
            .ownership
            .read()
            .as_ref()
            .is_some_and(|gate| gate.is_fenced());
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        let ownership_fenced = false;
        self.read_only.load(Ordering::Acquire)
            || self.auto_paused.load(Ordering::Acquire)
            || self.role_gate.load(Ordering::Acquire) != ROLE_OPEN
            || matches!(self.lease_state(), LeaseGateState::NotHeld)
            || ownership_fenced
    }
    pub fn is_manual_read_only(&self) -> bool {
        self.read_only.load(Ordering::Acquire)
    }
    pub fn is_auto_paused(&self) -> bool {
        self.auto_paused.load(Ordering::Acquire)
    }
    pub fn role(&self) -> ReplicationRole {
        self.role.read().clone()
    }
    pub fn is_replica(&self) -> bool {
        self.role_gate.load(Ordering::Acquire) == ROLE_REPLICA
    }
    pub(super) fn begin_demotion(&self) {
        let _ = self.role_gate.compare_exchange(
            ROLE_OPEN,
            ROLE_DEMOTING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn set_role(&self, new_role: ReplicationRole) {
        let gate = role_gate(&new_role);
        let mut guard = self.role.write();
        *guard = new_role;
        self.role_gate.store(gate, Ordering::Release);
    }
    pub fn flow_control(&self) -> &FlowController {
        &self.flow
    }
    pub fn is_flow_throttled(&self) -> bool {
        self.flow.is_throttled()
    }
    pub fn set_read_only(&self, enabled: bool) -> bool {
        self.read_only.swap(enabled, Ordering::AcqRel)
    }
    pub fn lease_state(&self) -> LeaseGateState {
        let state = LeaseGateState::from_u8(self.lease.load(Ordering::Acquire));
        if state == LeaseGateState::Held
            && !self
                .lease_deadline
                .read()
                .is_some_and(|deadline| std::time::Instant::now() < deadline)
        {
            LeaseGateState::NotHeld
        } else {
            state
        }
    }
    pub(crate) fn grant_lease_until(&self, deadline: std::time::Instant) -> LeaseGateState {
        *self.lease_deadline.write() = Some(deadline);
        LeaseGateState::from_u8(
            self.lease
                .swap(LeaseGateState::Held as u8, Ordering::AcqRel),
        )
    }
    pub(crate) fn lease_remaining(&self) -> std::time::Duration {
        self.lease_deadline
            .read()
            .map(|deadline| deadline.saturating_duration_since(std::time::Instant::now()))
            .unwrap_or_default()
    }
    pub fn configure_archive_lag_pause(&self, threshold_secs: u64, baseline_ms: u64) {
        self.pause_threshold_secs
            .store(threshold_secs, Ordering::Release);
        self.last_archive_at_ms
            .store(baseline_ms, Ordering::Release);
    }
    pub fn record_archive_success(&self, now_ms: u64) {
        self.last_archive_at_ms.store(now_ms, Ordering::Release);
    }
    pub fn archive_pause_threshold_secs(&self) -> u64 {
        self.pause_threshold_secs.load(Ordering::Acquire)
    }
    pub fn last_archive_at_ms(&self) -> u64 {
        self.last_archive_at_ms.load(Ordering::Acquire)
    }
    pub fn evaluate_archive_lag(&self, now_ms: u64) -> bool {
        let threshold = self.pause_threshold_secs.load(Ordering::Acquire);
        if threshold == 0 {
            return self.auto_paused.load(Ordering::Acquire);
        }
        if self.read_only.load(Ordering::Acquire) {
            return self.auto_paused.load(Ordering::Acquire);
        }
        let last_ms = self.last_archive_at_ms.load(Ordering::Acquire);
        let lag_secs = now_ms.saturating_sub(last_ms) / 1000;
        let should_pause = lag_secs > threshold;
        self.auto_paused.store(should_pause, Ordering::Release);
        should_pause
    }
    pub(crate) fn set_lease_state(&self, state: LeaseGateState) -> LeaseGateState {
        assert_ne!(
            state,
            LeaseGateState::Held,
            "a held lease requires a deadline"
        );
        *self.lease_deadline.write() = None;
        LeaseGateState::from_u8(self.lease.swap(state as u8, Ordering::AcqRel))
    }
    fn check_ownership(&self, kind: WriteKind) -> RedDBResult<()> {
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        {
            let Some(gate) = self.ownership.read().as_ref().cloned() else {
                return Ok(());
            };
            match gate.admit() {
                Ok(()) => Ok(()),
                Err(reject) => {
                    let detail = OwnershipFenceDetail::from_reject(&reject);
                    OperatorEvent::OwnershipFenced {
                        reason: detail.reason.clone(),
                        ownership_epoch: detail.current_epoch,
                        range_identity: detail.range_identity.clone(),
                    }
                    .emit_global();
                    Err(crate::err!(ReadOnly, "ownership_fenced reason={} current_epoch={} range={} — {} rejected below routing",
                        detail.reason,
                        detail.current_epoch,
                        detail.range_identity,
                        kind.label()))
                }
            }
        }
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        {
            let _ = kind;
            Ok(())
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn promote_primary_replica_owner(
        &self,
        new_owner_subject: &str,
        new_term: u64,
    ) -> RedDBResult<()> {
        let new_owner = node_identity(new_owner_subject)?;
        let mut guard = self.ownership.write();
        let Some(gate) = guard.as_mut() else {
            return Ok(());
        };
        gate.promote_to(new_owner, new_term)
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn assume_primary_replica_owner(
        &self,
        self_owner_subject: &str,
        new_term: u64,
    ) -> RedDBResult<()> {
        let self_owner = node_identity(self_owner_subject)?;
        let mut guard = self.ownership.write();
        match guard.as_mut() {
            Some(gate) => gate.assume_owner(self_owner, new_term),
            None => {
                *guard = Some(OwnershipAdmissionGate::primary_replica(
                    self_owner_subject,
                    new_term,
                ));
                Ok(())
            }
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn sync_primary_replica_term(&self, term: u64) {
        let mut guard = self.ownership.write();
        if let Some(gate) = guard.as_mut() {
            gate.sync_term(term);
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn register_primary_replica_hot_mirror(&self, mirror_subject: &str) -> RedDBResult<()> {
        let mirror = node_identity(mirror_subject)?;
        let mut guard = self.ownership.write();
        let Some(gate) = guard.as_mut() else {
            return Ok(());
        };
        gate.register_hot_mirror(mirror)
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn cooperative_handoff_primary_replica_owner(
        &self,
        new_owner_subject: &str,
        new_term: u64,
        target_lsn: u64,
        commit_watermark: u64,
    ) -> RedDBResult<CooperativeHandoffOutcome> {
        let new_owner = node_identity(new_owner_subject)?;
        let mut guard = self.ownership.write();
        let Some(gate) = guard.as_mut() else {
            return Ok(CooperativeHandoffOutcome {
                range_identity: RESERVED_GLOBAL_SYSTEM_COLLECTION.to_string(),
                previous_owner: String::new(),
                new_owner: new_owner.to_string(),
                previous_epoch: 0,
                new_epoch: 0,
                commit_watermark,
                target_lsn,
            });
        };
        let outcome =
            gate.cooperative_handoff_to(new_owner, new_term, target_lsn, commit_watermark)?;
        OperatorEvent::CooperativeLeaseHandoff {
            range_identity: outcome.range_identity.clone(),
            previous_owner: outcome.previous_owner.clone(),
            new_owner: outcome.new_owner.clone(),
            previous_epoch: outcome.previous_epoch,
            new_epoch: outcome.new_epoch,
            commit_watermark: outcome.commit_watermark,
            target_lsn: outcome.target_lsn,
        }
        .emit_global();
        Ok(outcome)
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn primary_replica_range_authority(&self) -> Option<RangeAuthority> {
        self.ownership
            .read()
            .as_ref()
            .map(OwnershipAdmissionGate::range_authority)
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    pub fn promote_primary_replica_owner(
        &self,
        _new_owner_subject: &str,
        _new_term: u64,
    ) -> RedDBResult<()> {
        Ok(())
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    pub fn assume_primary_replica_owner(
        &self,
        _self_owner_subject: &str,
        _new_term: u64,
    ) -> RedDBResult<()> {
        Ok(())
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    pub fn sync_primary_replica_term(&self, _term: u64) {}
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    pub fn register_primary_replica_hot_mirror(&self, _mirror_subject: &str) -> RedDBResult<()> {
        Ok(())
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    pub fn cooperative_handoff_primary_replica_owner(
        &self,
        new_owner_subject: &str,
        _new_term: u64,
        target_lsn: u64,
        commit_watermark: u64,
    ) -> RedDBResult<CooperativeHandoffOutcome> {
        Ok(CooperativeHandoffOutcome {
            range_identity: RESERVED_GLOBAL_SYSTEM_COLLECTION.to_string(),
            previous_owner: String::new(),
            new_owner: new_owner_subject.to_string(),
            previous_epoch: 0,
            new_epoch: 0,
            commit_watermark,
            target_lsn,
        })
    }
    #[cfg(any(not(feature = "server"), target_family = "wasm"))]
    pub fn primary_replica_range_authority(&self) -> Option<RangeAuthority> {
        None
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
#[derive(Debug, Clone)]
struct OwnershipAdmissionGate {
    catalog: ShardOwnershipCatalog,
    holder: LeasedOwner,
    node: NodeIdentity,
    collection: CollectionId,
    range_id: RangeId,
    key: Vec<u8>,
    current_term: SupervisorTerm,
    now_ms: u64,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl OwnershipAdmissionGate {
    fn primary_replica(owner_subject: &str, term: u64) -> Self {
        let owner = node_identity(owner_subject).expect("static primary-replica owner identity");
        let collection =
            CollectionId::new(RESERVED_GLOBAL_SYSTEM_COLLECTION).expect("static collection id");
        let range_id = RangeId::new(RESERVED_GLOBAL_SYSTEM_RANGE_ID);
        let range = RangeOwnership::establish(
            collection.clone(),
            range_id,
            ShardKeyMode::Ordered,
            RangeBounds::full(),
            owner.clone(),
            Vec::<NodeIdentity>::new(),
            PlacementMetadata::with_replication_factor(1),
        );
        let current_term = SupervisorTerm::new(term);
        let lease = OwnershipLease::grant(
            current_term,
            collection.clone(),
            range_id,
            owner.clone(),
            OwnershipEpoch::initial(),
            0,
            u64::MAX,
        );
        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(range)
            .expect("initial reserved global system range is valid");
        Self {
            catalog,
            holder: LeasedOwner::with_lease(lease),
            node: owner,
            collection,
            range_id,
            key: RESERVED_GLOBAL_SYSTEM_RANGE_KEY.to_vec(),
            current_term,
            now_ms: 0,
        }
    }
    fn admit(&self) -> Result<(), DurableWriteReject> {
        admit_durable_write(
            &self.catalog,
            &self.holder,
            &self.node,
            &self.collection,
            &self.key,
            self.current_term,
            self.now_ms,
        )
        .map(|_| ())
    }
    fn is_fenced(&self) -> bool {
        self.admit().is_err()
    }
    fn range_authority(&self) -> RangeAuthority {
        let epoch = self
            .catalog
            .range(&self.collection, self.range_id)
            .map(|range| range.epoch().value())
            .unwrap_or(0);
        RangeAuthority {
            range_id: self.range_id.value(),
            min_term: self.current_term.value(),
            min_ownership_epoch: epoch,
        }
    }
    fn promote_to(&mut self, new_owner: NodeIdentity, new_term: u64) -> RedDBResult<()> {
        let current = self
            .catalog
            .range(&self.collection, self.range_id)
            .ok_or_else(|| RedDBError::internal("reserved global system range missing"))?
            .clone();
        self.catalog
            .apply_update(current.transfer_to(new_owner, [self.node.clone()]))
            .map_err(RedDBError::catalog)?;
        self.current_term = SupervisorTerm::new(new_term);
        Ok(())
    }
    fn assume_owner(&mut self, self_owner: NodeIdentity, new_term: u64) -> RedDBResult<()> {
        let current = self
            .catalog
            .range(&self.collection, self.range_id)
            .ok_or_else(|| RedDBError::internal("reserved global system range missing"))?
            .clone();
        let next_range = if current.owner() == &self_owner {
            current.clone()
        } else {
            let previous_owner = current.owner().clone();
            let replicas: Vec<NodeIdentity> = current
                .replicas()
                .iter()
                .filter(|id| *id != &self_owner)
                .cloned()
                .chain(std::iter::once(previous_owner))
                .collect();
            let updated = current.transfer_to(self_owner.clone(), replicas);
            self.catalog
                .apply_update(updated.clone())
                .map_err(RedDBError::catalog)?;
            updated
        };
        let next_term = SupervisorTerm::new(new_term);
        let lease = OwnershipLease::grant(
            next_term,
            self.collection.clone(),
            self.range_id,
            self_owner.clone(),
            next_range.epoch(),
            self.now_ms,
            u64::MAX,
        );
        self.node = self_owner;
        self.current_term = next_term;
        self.holder = LeasedOwner::with_lease(lease);
        Ok(())
    }
    fn sync_term(&mut self, term: u64) {
        let next_term = SupervisorTerm::new(term);
        if next_term <= self.current_term {
            return;
        }
        let epoch = self
            .catalog
            .range(&self.collection, self.range_id)
            .map(|range| range.epoch())
            .unwrap_or_else(OwnershipEpoch::initial);
        let was_admitted = !self.is_fenced();
        self.current_term = next_term;
        if was_admitted {
            let lease = OwnershipLease::grant(
                next_term,
                self.collection.clone(),
                self.range_id,
                self.node.clone(),
                epoch,
                self.now_ms,
                u64::MAX,
            );
            self.holder = LeasedOwner::with_lease(lease);
        }
    }
    fn register_hot_mirror(&mut self, mirror: NodeIdentity) -> RedDBResult<()> {
        let current = self
            .catalog
            .range(&self.collection, self.range_id)
            .ok_or_else(|| RedDBError::internal("reserved global system range missing"))?
            .clone();
        if current.replicas().contains(&mirror) {
            return Ok(());
        }
        let replicas = current
            .replicas()
            .iter()
            .cloned()
            .chain(std::iter::once(mirror));
        self.catalog
            .apply_update(current.update_replicas(replicas))
            .map(|_| ())
            .map_err(RedDBError::catalog)
    }
    fn cooperative_handoff_to(
        &mut self,
        new_owner: NodeIdentity,
        new_term: u64,
        target_lsn: u64,
        commit_watermark: u64,
    ) -> RedDBResult<CooperativeHandoffOutcome> {
        let current = self
            .catalog
            .range(&self.collection, self.range_id)
            .ok_or_else(|| RedDBError::internal("reserved global system range missing"))?
            .clone();
        let promotion = current
            .promote_hot_mirror(
                &HotMirrorCandidate::new(new_owner.clone(), target_lsn),
                commit_watermark,
            )
            .map_err(|err| RedDBError::InvalidOperation(hot_mirror_refusal_message(&err)))?;
        let outcome = CooperativeHandoffOutcome {
            range_identity: format!("{}/{}", current.collection(), current.range_id()),
            previous_owner: current.owner().to_string(),
            new_owner: new_owner.to_string(),
            previous_epoch: current.epoch().value(),
            new_epoch: promotion.promoted().epoch().value(),
            commit_watermark,
            target_lsn,
        };
        self.catalog
            .apply_update(promotion.promoted().clone())
            .map_err(RedDBError::catalog)?;
        self.current_term = SupervisorTerm::new(new_term);
        Ok(outcome)
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn hot_mirror_refusal_message(err: &HotMirrorPromotionRefusal) -> String {
    match err {
        HotMirrorPromotionRefusal::NotReplica { candidate, role } => {
            format!("cooperative_handoff_refused reason=not_hot_mirror candidate={candidate} role={role:?}")
        }
        HotMirrorPromotionRefusal::WatermarkNotCovered {
            candidate_lsn,
            watermark,
        } => {
            format!(
                "cooperative_handoff_refused reason=watermark_not_covered candidate_lsn={candidate_lsn} watermark={watermark}"
            )
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
struct OwnershipFenceDetail {
    reason: String,
    current_epoch: u64,
    range_identity: String,
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl OwnershipFenceDetail {
    fn from_reject(reject: &DurableWriteReject) -> Self {
        match reject {
            DurableWriteReject::NoRange { collection } => Self {
                reason: "no_range".into(),
                current_epoch: 0,
                range_identity: collection.to_string(),
            },
            DurableWriteReject::StaleOwnership {
                collection,
                range_id,
                current_epoch,
                ..
            } => Self {
                reason: "stale_ownership".into(),
                current_epoch: current_epoch.value(),
                range_identity: format!("{collection}/{range_id}"),
            },
            DurableWriteReject::NotOwner {
                collection,
                range_id,
                epoch,
                ..
            } => Self {
                reason: "not_owner".into(),
                current_epoch: epoch.value(),
                range_identity: format!("{collection}/{range_id}"),
            },
            DurableWriteReject::Fenced {
                collection,
                range_id,
                reason,
            } => Self {
                reason: fence_reason_label(reason).to_string(),
                current_epoch: 0,
                range_identity: format!("{collection}/{range_id}"),
            },
        }
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn fence_reason_label(reason: &crate::cluster::FenceReason) -> &'static str {
    match reason {
        crate::cluster::FenceReason::Unleased => "unleased",
        crate::cluster::FenceReason::Revoked => "revoked",
        crate::cluster::FenceReason::TermSuperseded { .. } => "term_superseded",
        crate::cluster::FenceReason::EpochSuperseded { .. } => "epoch_superseded",
        crate::cluster::FenceReason::Expired { .. } => "expired",
    }
}

#[cfg(all(feature = "server", not(target_family = "wasm")))]
fn node_identity(subject: &str) -> RedDBResult<NodeIdentity> {
    NodeIdentity::from_certificate_subject(subject).map_err(RedDBError::invalid_config)
}

#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
impl WriteGate {
    fn install_primary_replica_ownership_gate_for_test(&self, owner_subject: &str, term: u64) {
        *self.ownership.write() =
            Some(OwnershipAdmissionGate::primary_replica(owner_subject, term));
    }
    fn promote_primary_replica_owner_for_test(&self, new_owner_subject: &str, new_term: u64) {
        self.promote_primary_replica_owner(new_owner_subject, new_term)
            .expect("test promotion succeeds");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn gate(read_only: bool, role: ReplicationRole) -> WriteGate {
        WriteGate {
            read_only: AtomicBool::new(read_only),
            role_gate: AtomicU8::new(role_gate(&role)),
            role: parking_lot::RwLock::new(role),
            lease: AtomicU8::new(LeaseGateState::NotRequired as u8),
            lease_deadline: parking_lot::RwLock::new(None),
            auto_paused: AtomicBool::new(false),
            last_archive_at_ms: AtomicU64::new(0),
            pause_threshold_secs: AtomicU64::new(0),
            flow: FlowController::disabled(),
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            ownership: parking_lot::RwLock::new(None),
            stopping: AtomicBool::new(false),
        }
    }
    #[test]
    fn a_stopped_server_refuses_writes_and_keeps_what_it_accepted() {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("stopped.rdb"));
        let runtime = crate::RedDBRuntime::with_options(options.clone()).expect("");
        for sql in [
            "CREATE TABLE kept (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO kept (id, n) VALUES (1, 1)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime.graceful_shutdown(false).expect("");
        for sql in [
            "INSERT INTO kept (id, n) VALUES (2, 1)",
            "INSERT INTO kept (id, n) VALUES (3, 1), (4, 1)",
            "UPDATE kept SET n = 2 WHERE id = 1",
            "DELETE FROM kept WHERE id = 1",
            "CREATE TABLE late (id INTEGER)",
        ] {
            match runtime.execute_query(sql) {
                Err(RedDBError::ReadOnly(why)) => assert!(why.contains("stopping")),
                other => panic!("{sql}: {other:?}"),
            }
        }
        let rows = |runtime: &crate::RedDBRuntime| {
            let answer = runtime.exec("SELECT id, n FROM kept");
            answer.result.records.len()
        };
        assert_eq!(rows(&runtime), 1);
        drop(runtime);
        let reopened = crate::RedDBRuntime::with_options(options).expect("");
        assert_eq!(rows(&reopened), 1);
        reopened.exec("INSERT INTO kept (id, n) VALUES (2, 1)");
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn hot_promotion_regrants_ownership_and_opens_write_gate_while_demotion_fences() {
        let g = gate(
            false,
            ReplicationRole::Replica {
                primary_addr: "127.0.0.1:5050".into(),
            },
        );
        g.install_primary_replica_ownership_gate_for_test(DEFAULT_PRIMARY_REPLICA_OWNER, 1);
        assert!(g.is_replica());
        assert!(g.is_read_only());
        assert!(g.check(WriteKind::Dml).is_err());
        g.assume_primary_replica_owner("CN=replica-a,O=reddb", 2)
            .expect("");
        g.set_role(ReplicationRole::Primary);
        assert!(!g.is_replica());
        assert!(!g.is_read_only());
        assert!(g.check(WriteKind::Dml).is_ok());
        let auth = g.primary_replica_range_authority().expect("");
        assert_eq!(auth.min_term, 2);
        assert!(auth.min_ownership_epoch >= 1);
        g.set_role(ReplicationRole::Replica {
            primary_addr: "127.0.0.1:5051".into(),
        });
        g.promote_primary_replica_owner("CN=replica-b,O=reddb", 3)
            .expect("");
        assert!(g.is_replica());
        assert!(g.is_read_only());
        assert!(g.check(WriteKind::Dml).is_err());
    }
    #[test]
    fn standalone_allows_writes() {
        let g = gate(false, ReplicationRole::Standalone);
        assert!(g.check(WriteKind::Dml).is_ok());
        assert!(g.check(WriteKind::Ddl).is_ok());
        assert!(!g.is_read_only());
    }
    #[test]
    fn primary_allows_writes() {
        let g = gate(false, ReplicationRole::Primary);
        assert!(g.check(WriteKind::Dml).is_ok());
        assert!(!g.is_read_only());
    }
    #[test]
    fn replica_rejects_every_kind() {
        let g = gate(
            true,
            ReplicationRole::Replica {
                primary_addr: "http://primary:55055".into(),
            },
        );
        for kind in [
            WriteKind::Dml,
            WriteKind::Ddl,
            WriteKind::IndexBuild,
            WriteKind::Maintenance,
            WriteKind::Backup,
            WriteKind::Serverless,
        ] {
            let err = g.check(kind).unwrap_err();
            match err {
                RedDBError::ReadOnly(msg) => assert!(msg.contains("replica")),
                other => panic!("{other:?}"),
            }
        }
        assert!(g.is_read_only());
    }
    #[test]
    fn read_only_flag_rejects_writes_on_standalone() {
        let g = gate(true, ReplicationRole::Standalone);
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("read_only")),
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn lease_not_held_rejects_writes_on_primary() {
        let g = gate(false, ReplicationRole::Primary);
        g.set_lease_state(LeaseGateState::NotHeld);
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("lease")),
            other => panic!("{other:?}"),
        }
        assert!(g.is_read_only());
    }
    #[test]
    fn lease_held_allows_writes_on_primary() {
        let g = gate(false, ReplicationRole::Primary);
        g.grant_lease_until(std::time::Instant::now() + std::time::Duration::from_secs(60));
        assert!(g.check(WriteKind::Dml).is_ok());
        assert!(!g.is_read_only());
    }
    #[test]
    fn expired_lease_rejects_every_write_kind_without_refresh() {
        let g = gate(false, ReplicationRole::Primary);
        g.grant_lease_until(std::time::Instant::now());
        for kind in [
            WriteKind::Dml,
            WriteKind::Ddl,
            WriteKind::IndexBuild,
            WriteKind::Maintenance,
            WriteKind::Backup,
            WriteKind::Serverless,
        ] {
            assert!(g.check_consent(kind).is_err());
        }
        assert_eq!(g.lease_state(), LeaseGateState::NotHeld);
        assert!(g.is_read_only());
    }
    #[test]
    fn lease_state_transitions_return_previous() {
        let g = gate(false, ReplicationRole::Primary);
        assert_eq!(
            g.grant_lease_until(std::time::Instant::now() + std::time::Duration::from_secs(60)),
            LeaseGateState::NotRequired
        );
        assert_eq!(
            g.set_lease_state(LeaseGateState::NotHeld),
            LeaseGateState::Held
        );
        assert_eq!(g.lease_state(), LeaseGateState::NotHeld);
    }
    #[test]
    fn lease_loss_overrides_writable_read_only_flag() {
        let g = gate(false, ReplicationRole::Primary);
        g.set_lease_state(LeaseGateState::NotHeld);
        let err = g.check(WriteKind::Ddl).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("lease")),
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn archive_lag_disabled_threshold_is_noop() {
        let g = gate(false, ReplicationRole::Standalone);
        g.configure_archive_lag_pause(0, 1_000);
        assert!(!g.evaluate_archive_lag(10_000_000_000));
        assert!(!g.is_auto_paused());
        assert!(g.check(WriteKind::Dml).is_ok());
    }
    #[test]
    fn archive_lag_triggers_auto_pause_past_threshold() {
        let g = gate(false, ReplicationRole::Standalone);
        g.configure_archive_lag_pause(60, 1_000_000);
        assert!(!g.evaluate_archive_lag(1_000_000 + 30_000));
        assert!(g.check(WriteKind::Dml).is_ok());
        assert!(g.evaluate_archive_lag(1_000_000 + 120_000));
        assert!(g.is_auto_paused());
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("WAL archive lag")),
            other => panic!("{other:?}"),
        }
        assert!(g.is_read_only());
    }
    #[test]
    fn archive_lag_auto_resume_after_recovery() {
        let g = gate(false, ReplicationRole::Standalone);
        g.configure_archive_lag_pause(60, 1_000_000);
        assert!(g.evaluate_archive_lag(1_000_000 + 120_000));
        assert!(g.is_auto_paused());
        g.record_archive_success(1_000_000 + 130_000);
        assert!(!g.evaluate_archive_lag(1_000_000 + 130_000));
        assert!(!g.is_auto_paused());
        assert!(g.check(WriteKind::Dml).is_ok());
    }
    #[test]
    fn manual_read_only_blocks_auto_pause_writes_and_is_sticky() {
        let g = gate(true, ReplicationRole::Standalone);
        g.configure_archive_lag_pause(60, 1_000_000);
        assert!(!g.evaluate_archive_lag(1_000_000 + 120_000));
        assert!(!g.is_auto_paused());
        assert!(g.is_manual_read_only());
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => {
                assert!(msg.contains("read_only"));
                assert!(!msg.contains("WAL archive lag"));
            }
            other => panic!("{other:?}"),
        }
        g.record_archive_success(1_000_000 + 130_000);
        assert!(!g.evaluate_archive_lag(1_000_000 + 130_000));
        assert!(g.is_manual_read_only());
        assert!(!g.is_auto_paused());
        assert!(g.check(WriteKind::Dml).is_err());
    }
    #[test]
    fn manual_clearing_resumes_auto_evaluation() {
        let g = gate(true, ReplicationRole::Standalone);
        g.configure_archive_lag_pause(60, 1_000_000);
        assert!(!g.evaluate_archive_lag(1_000_000 + 120_000));
        g.set_read_only(false);
        assert!(g.evaluate_archive_lag(1_000_000 + 120_000));
        assert!(g.is_auto_paused());
    }
    #[test]
    fn archive_lag_pause_state_independent_from_manual_flag() {
        let g = gate(false, ReplicationRole::Standalone);
        g.configure_archive_lag_pause(60, 1_000_000);
        assert!(g.evaluate_archive_lag(1_000_000 + 120_000));
        let prev = g.set_read_only(true);
        assert!(!prev);
        assert!(g.is_manual_read_only());
        assert!(g.is_auto_paused());
        g.set_read_only(false);
        assert!(g.is_auto_paused());
        assert!(g.check(WriteKind::Dml).is_err());
    }
    fn gate_with_flow(soft_target: u64, quorum: crate::replication::QuorumConfig) -> WriteGate {
        WriteGate {
            read_only: AtomicBool::new(false),
            role_gate: AtomicU8::new(ROLE_OPEN),
            role: parking_lot::RwLock::new(ReplicationRole::Primary),
            lease: AtomicU8::new(LeaseGateState::NotRequired as u8),
            lease_deadline: parking_lot::RwLock::new(None),
            auto_paused: AtomicBool::new(false),
            last_archive_at_ms: AtomicU64::new(0),
            pause_threshold_secs: AtomicU64::new(0),
            flow: FlowController::new(soft_target, quorum),
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
            ownership: parking_lot::RwLock::new(None),
            stopping: AtomicBool::new(false),
        }
    }
    fn flow_replica(
        id: &str,
        region: Option<&str>,
        last_acked_lsn: u64,
    ) -> crate::replication::primary::ReplicaState {
        crate::replication::primary::ReplicaState {
            id: id.to_string(),
            last_acked_lsn,
            last_sent_lsn: last_acked_lsn,
            last_durable_lsn: last_acked_lsn,
            region: region.map(String::from),
            ..Default::default()
        }
    }
    #[test]
    fn flow_throttle_rejects_writes_when_in_quorum_replica_lags_and_releases() {
        let g = gate_with_flow(100, crate::replication::QuorumConfig::sync(1));
        assert!(g.check(WriteKind::Dml).is_ok());
        assert!(!g.is_flow_throttled());
        g.flow_control()
            .observe(&[flow_replica("r1", Some("us"), 350)], 500);
        assert!(g.is_flow_throttled());
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("throttled")),
            other => panic!("{other:?}"),
        }
        assert!(!g.is_read_only());
        g.flow_control()
            .observe(&[flow_replica("r1", Some("us"), 450)], 500);
        assert!(!g.is_flow_throttled());
        assert!(g.check(WriteKind::Dml).is_ok());
    }
    #[test]
    fn flow_throttle_excludes_async_read_replica() {
        let g = gate_with_flow(100, crate::replication::QuorumConfig::regions(["us"]));
        g.flow_control().observe(
            &[
                flow_replica("in-quorum-us", Some("us"), 500),
                flow_replica("async-ap", Some("ap"), 0),
            ],
            500,
        );
        assert!(!g.is_flow_throttled());
        assert!(g.check(WriteKind::Dml).is_ok());
    }
    #[test]
    fn flow_throttle_disabled_by_default() {
        let g = gate(false, ReplicationRole::Primary);
        g.flow_control()
            .observe(&[flow_replica("r1", Some("us"), 0)], 1_000_000);
        assert!(!g.is_flow_throttled());
        assert!(g.check(WriteKind::Dml).is_ok());
    }
    #[test]
    fn replica_role_overrides_missing_read_only_flag() {
        let g = gate(
            false,
            ReplicationRole::Replica {
                primary_addr: "http://primary:55055".into(),
            },
        );
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("replica")),
            other => panic!("{other:?}"),
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn replica_role_carries_apply_authority_but_stays_public_read_only() {
        let options = RedDBOptions::in_memory().with_replication(
            crate::replication::ReplicationConfig::replica("http://primary:55055").with_term(8),
        );
        let g = WriteGate::from_options(&options);
        let authority = g.primary_replica_range_authority().expect("");
        assert_eq!(authority.range_id, RESERVED_GLOBAL_SYSTEM_RANGE_ID);
        assert_eq!(authority.min_term, 8);
        assert_eq!(authority.min_ownership_epoch, 1);
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => assert!(msg.contains("replica")),
            other => panic!("{other:?}"),
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn ownership_admission_fences_deposed_primary() {
        let g = gate(false, ReplicationRole::Primary);
        g.install_primary_replica_ownership_gate_for_test("CN=node-a,O=reddb", 7);
        assert!(g.check(WriteKind::Dml).is_ok());
        g.promote_primary_replica_owner_for_test("CN=node-b,O=reddb", 8);
        let err = g.check(WriteKind::Dml).unwrap_err();
        match err {
            RedDBError::ReadOnly(msg) => {
                assert!(msg.contains("ownership_fenced"));
                assert!(msg.contains("reason=stale_ownership"));
                assert!(msg.contains("current_epoch=2"));
                assert!(msg.contains("range=system.global/0"));
            }
            other => panic!("{other:?}"),
        }
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn primary_replica_authority_reports_current_term_epoch_and_range() {
        let g = gate(false, ReplicationRole::Primary);
        g.install_primary_replica_ownership_gate_for_test("CN=node-a,O=reddb", 7);
        g.promote_primary_replica_owner_for_test("CN=node-b,O=reddb", 8);
        let authority = g.primary_replica_range_authority().expect("");
        assert_eq!(authority.range_id, RESERVED_GLOBAL_SYSTEM_RANGE_ID);
        assert_eq!(authority.min_term, 8);
        assert_eq!(authority.min_ownership_epoch, 2);
    }
}
