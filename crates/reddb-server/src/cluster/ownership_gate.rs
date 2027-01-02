use crate::api::{RedDBError, RedDBResult};
use crate::cluster::{
    admit_durable_write, CollectionId, DurableWriteReject, FenceReason, HotMirrorCandidate,
    HotMirrorPromotionRefusal, LeasedOwner, NodeIdentity, OwnershipEpoch, OwnershipLease,
    PlacementMetadata, RangeBounds, RangeId, RangeOwnership, ShardKeyMode, ShardOwnershipCatalog,
    SupervisorTerm,
};
use crate::replication::cdc::RangeAuthority;
use crate::runtime::ports::OwnershipAdmissionPort;
use crate::runtime::write_gate::{
    CooperativeHandoffOutcome, DEFAULT_PRIMARY_REPLICA_OWNER, RESERVED_GLOBAL_SYSTEM_COLLECTION,
    RESERVED_GLOBAL_SYSTEM_RANGE_ID, RESERVED_GLOBAL_SYSTEM_RANGE_KEY,
};
use crate::telemetry::operator_event::OperatorEvent;

#[derive(Debug)]
pub(crate) struct ClusterOwnershipAdmissionPort {
    ownership: parking_lot::RwLock<Option<OwnershipAdmissionGate>>,
}

impl ClusterOwnershipAdmissionPort {
    pub(crate) fn new(primary_replica_term: Option<u64>) -> Self {
        let initial = primary_replica_term.map(|term| {
            OwnershipAdmissionGate::primary_replica(DEFAULT_PRIMARY_REPLICA_OWNER, term)
        });
        Self {
            ownership: parking_lot::RwLock::new(initial),
        }
    }
}

pub(crate) fn create_ownership_admission(
    primary_replica_term: Option<u64>,
) -> Box<dyn OwnershipAdmissionPort> {
    Box::new(ClusterOwnershipAdmissionPort::new(primary_replica_term))
}

impl OwnershipAdmissionPort for ClusterOwnershipAdmissionPort {
    fn check_admit(&self, kind_label: &'static str) -> RedDBResult<()> {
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
                Err(crate::err!(
                    ReadOnly,
                    "ownership_fenced reason={} current_epoch={} range={} — {} rejected below routing",
                    detail.reason,
                    detail.current_epoch,
                    detail.range_identity,
                    kind_label
                ))
            }
        }
    }

    fn is_fenced(&self) -> bool {
        self.ownership
            .read()
            .as_ref()
            .is_some_and(OwnershipAdmissionGate::is_fenced)
    }

    fn promote_primary_replica_owner(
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

    fn assume_primary_replica_owner(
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

    fn sync_primary_replica_term(&self, term: u64) {
        let mut guard = self.ownership.write();
        if let Some(gate) = guard.as_mut() {
            gate.sync_term(term);
        }
    }

    fn register_primary_replica_hot_mirror(&self, mirror_subject: &str) -> RedDBResult<()> {
        let mirror = node_identity(mirror_subject)?;
        let mut guard = self.ownership.write();
        let Some(gate) = guard.as_mut() else {
            return Ok(());
        };
        gate.register_hot_mirror(mirror)
    }

    fn cooperative_handoff_primary_replica_owner(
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

    fn primary_replica_range_authority(&self) -> Option<RangeAuthority> {
        self.ownership
            .read()
            .as_ref()
            .map(OwnershipAdmissionGate::range_authority)
    }

    #[cfg(test)]
    fn install_primary_replica_owner_for_test(&self, owner_subject: &str, term: u64) {
        *self.ownership.write() =
            Some(OwnershipAdmissionGate::primary_replica(owner_subject, term));
    }
}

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

fn hot_mirror_refusal_message(err: &HotMirrorPromotionRefusal) -> String {
    match err {
        HotMirrorPromotionRefusal::NotReplica { candidate, role } => {
            format!(
                "cooperative_handoff_refused reason=not_hot_mirror candidate={candidate} role={role:?}"
            )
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

struct OwnershipFenceDetail {
    reason: String,
    current_epoch: u64,
    range_identity: String,
}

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

fn fence_reason_label(reason: &FenceReason) -> &'static str {
    match reason {
        FenceReason::Unleased => "unleased",
        FenceReason::Revoked => "revoked",
        FenceReason::TermSuperseded { .. } => "term_superseded",
        FenceReason::EpochSuperseded { .. } => "epoch_superseded",
        FenceReason::Expired { .. } => "expired",
    }
}

fn node_identity(subject: &str) -> RedDBResult<NodeIdentity> {
    NodeIdentity::from_certificate_subject(subject).map_err(RedDBError::invalid_config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::replication::{ReplicationConfig, ReplicationRole};
    use crate::runtime::write_gate::{WriteGate, WriteKind};

    fn primary_or_replica_gate(role: ReplicationRole) -> WriteGate {
        crate::server_ports::install_server_ports();
        let options = RedDBOptions::in_memory().with_replication(match role {
            ReplicationRole::Primary => ReplicationConfig::primary(),
            ReplicationRole::Replica { primary_addr } => ReplicationConfig::replica(primary_addr),
            ReplicationRole::Standalone => ReplicationConfig::standalone(),
        });
        WriteGate::from_options(&options)
    }

    #[test]
    fn hot_promotion_regrants_ownership_and_opens_write_gate_while_demotion_fences() {
        let g = primary_or_replica_gate(ReplicationRole::Replica {
            primary_addr: "127.0.0.1:5050".into(),
        });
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
    fn replica_role_carries_apply_authority_but_stays_public_read_only() {
        crate::server_ports::install_server_ports();
        let options = RedDBOptions::in_memory()
            .with_replication(ReplicationConfig::replica("http://primary:55055").with_term(8));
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

    #[test]
    fn ownership_admission_fences_deposed_primary() {
        let g = primary_or_replica_gate(ReplicationRole::Primary);
        g.install_primary_replica_ownership_gate_for_test("CN=node-a,O=reddb", 7);
        assert!(g.check(WriteKind::Dml).is_ok());
        g.promote_primary_replica_owner("CN=node-b,O=reddb", 8)
            .expect("");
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

    #[test]
    fn primary_replica_authority_reports_current_term_epoch_and_range() {
        let g = primary_or_replica_gate(ReplicationRole::Primary);
        g.install_primary_replica_ownership_gate_for_test("CN=node-a,O=reddb", 7);
        g.promote_primary_replica_owner("CN=node-b,O=reddb", 8)
            .expect("");
        let authority = g.primary_replica_range_authority().expect("");
        assert_eq!(authority.range_id, RESERVED_GLOBAL_SYSTEM_RANGE_ID);
        assert_eq!(authority.min_term, 8);
        assert_eq!(authority.min_ownership_epoch, 2);
    }
}
