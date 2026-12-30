use std::collections::{BTreeSet, HashMap};
use std::fmt;

use parking_lot::RwLock;
use reddb_wire::replication::ChangeRecord;

use crate::api::{RedDBError, RedDBResult};
use crate::cluster::op_dedup::{
    encode_record, OpDedupError, OpDedupGcOutcome, OpDedupLookup, OpDedupRecord,
    OpDedupRetentionPolicy, OpOutcomeSummary, OperationId, RangeOpDedupTable,
};
use crate::cluster::placement_policy::DurabilityFloor;
use crate::cluster::regional_failover::StrictWriteHaltReason as RegionalStrictWriteHaltReason;
use crate::cluster::strict_durability::{
    AckRecordOutcome, JointQuorumSpec, ReplicaDescriptor, ReplicaDurabilityClass,
    StrictQuorumError, StrictQuorumSpec, WriteAckProgress, WriteDurabilityDecision,
};
use crate::storage::UnifiedStore;

const EVALUATION_SYNTHETIC_LSN: u64 = 1;
const DEFAULT_OUTCOME_DIGEST_DOMAIN: &[u8] = b"reddb.strict_write.op_dedup.outcome.v1";

const _: () = assert!(EVALUATION_SYNTHETIC_LSN >= 1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrictRangeWriteConfig {
    pub spec: StrictQuorumSpec,
    pub joint_new_spec: Option<StrictQuorumSpec>,
    pub durability_floor: DurabilityFloor,
    pub allow_auto_failover: bool,
}

impl StrictRangeWriteConfig {
    pub fn validate(&self) -> RedDBResult<()> {
        match &self.joint_new_spec {
            Some(new_spec) => {
                let joint = JointQuorumSpec {
                    old_spec: self.spec.clone(),
                    new_spec: new_spec.clone(),
                };
                joint.validate().map_err(map_strict_quorum_error)
            }
            None => self.spec.validate().map_err(map_strict_quorum_error),
        }
    }

    pub fn track_write(&self, target_lsn: u64) -> RedDBResult<WriteAckProgress> {
        match &self.joint_new_spec {
            Some(new_spec) => {
                let joint = JointQuorumSpec {
                    old_spec: self.spec.clone(),
                    new_spec: new_spec.clone(),
                };
                joint
                    .track_write(target_lsn)
                    .map_err(map_strict_quorum_error)
            }
            None => self
                .spec
                .track_write(target_lsn)
                .map_err(map_strict_quorum_error),
        }
    }

    pub fn is_strict(&self) -> bool {
        self.durability_floor == DurabilityFloor::GlobalStrict
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrictWriteHaltReason {
    pub reason: String,
    pub regional: Option<RegionalStrictWriteHaltReason>,
}

impl StrictWriteHaltReason {
    pub fn new(reason: impl Into<String>) -> Self {
        let raw = reason.into();
        let trimmed = raw.trim();
        let normalized = if trimmed.is_empty() {
            "strict durability writes halted".to_owned()
        } else {
            trimmed.to_owned()
        };
        Self {
            reason: normalized,
            regional: None,
        }
    }

    pub fn from_regional(regional: RegionalStrictWriteHaltReason) -> Self {
        Self {
            reason: regional.to_string(),
            regional: Some(regional),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.reason
    }
}

impl fmt::Display for StrictWriteHaltReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedAck {
    pub node_id: String,
    pub durability_class: ReplicaDurabilityClass,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StrictAckVerdict {
    NotConfigured,
    Satisfied {
        acked_full_durable_nodes: BTreeSet<String>,
        acked_remote_regions: BTreeSet<String>,
        rejected_ineligible_acks: Vec<RejectedAck>,
        joint_checked: bool,
    },
    Unsatisfied {
        decision: WriteDurabilityDecision,
        acked_full_durable_nodes: BTreeSet<String>,
        acked_remote_regions: BTreeSet<String>,
        rejected_ineligible_acks: Vec<RejectedAck>,
        joint_checked: bool,
        reason: String,
    },
}

impl StrictAckVerdict {
    pub fn is_satisfied(&self) -> bool {
        matches!(self, Self::Satisfied { .. })
    }

    pub fn is_not_configured(&self) -> bool {
        matches!(self, Self::NotConfigured)
    }
}

#[derive(Debug, Default)]
struct StrictWriteRegistryState {
    configs: HashMap<String, HashMap<u64, StrictRangeWriteConfig>>,
    halts: HashMap<String, HashMap<u64, StrictWriteHaltReason>>,
}

impl StrictWriteRegistryState {
    fn config(&self, collection: &str, range_id: u64) -> Option<&StrictRangeWriteConfig> {
        self.configs
            .get(collection)
            .and_then(|ranges| ranges.get(&range_id))
    }

    fn halt(&self, collection: &str, range_id: u64) -> Option<&StrictWriteHaltReason> {
        self.halts
            .get(collection)
            .and_then(|ranges| ranges.get(&range_id))
    }
}

#[derive(Debug)]
pub struct StrictWriteRegistry {
    state: RwLock<StrictWriteRegistryState>,
}

impl Default for StrictWriteRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl StrictWriteRegistry {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(StrictWriteRegistryState::default()),
        }
    }

    pub fn configure_range(
        &self,
        collection: impl Into<String>,
        range_id: u64,
        config: StrictRangeWriteConfig,
    ) -> RedDBResult<()> {
        let collection = collection.into();
        if collection.trim().is_empty() {
            return Err(RedDBError::InvalidConfig(
                "strict range collection name must not be empty".to_owned(),
            ));
        }
        config.validate()?;
        let mut state = self.state.write();
        state
            .configs
            .entry(collection)
            .or_default()
            .insert(range_id, config);
        Ok(())
    }

    pub fn remove_range(&self, collection: &str, range_id: u64) -> Option<StrictRangeWriteConfig> {
        let mut state = self.state.write();
        let removed = state
            .configs
            .get_mut(collection)
            .and_then(|ranges| ranges.remove(&range_id));
        if state.configs.get(collection).is_some_and(HashMap::is_empty) {
            state.configs.remove(collection);
        }
        removed
    }

    pub fn range_config(&self, collection: &str, range_id: u64) -> Option<StrictRangeWriteConfig> {
        self.state.read().config(collection, range_id).cloned()
    }

    pub fn set_joint_new_spec(
        &self,
        collection: &str,
        range_id: u64,
        joint_new_spec: Option<StrictQuorumSpec>,
    ) -> RedDBResult<()> {
        let mut state = self.state.write();
        let Some(existing) = state
            .configs
            .get_mut(collection)
            .and_then(|ranges| ranges.get_mut(&range_id))
        else {
            return Err(RedDBError::NotFound(format!(
                "no strict write config registered for {collection}/{range_id}"
            )));
        };
        let mut candidate = existing.clone();
        candidate.joint_new_spec = joint_new_spec;
        candidate.validate()?;
        *existing = candidate;
        Ok(())
    }

    pub fn is_strict_range(&self, collection: &str, range_id: u64) -> bool {
        self.state
            .read()
            .config(collection, range_id)
            .is_some_and(StrictRangeWriteConfig::is_strict)
    }

    pub fn allows_auto_failover(&self, collection: &str, range_id: u64) -> bool {
        self.state
            .read()
            .config(collection, range_id)
            .is_none_or(|cfg| cfg.allow_auto_failover)
    }

    pub fn halt_range(&self, collection: &str, range_id: u64, reason: String) {
        let halt = StrictWriteHaltReason::new(reason);
        let mut state = self.state.write();
        state
            .halts
            .entry(collection.to_owned())
            .or_default()
            .insert(range_id, halt);
    }

    pub fn halt_range_regional(
        &self,
        collection: &str,
        range_id: u64,
        reason: RegionalStrictWriteHaltReason,
    ) {
        let halt = StrictWriteHaltReason::from_regional(reason);
        let mut state = self.state.write();
        state
            .halts
            .entry(collection.to_owned())
            .or_default()
            .insert(range_id, halt);
    }

    pub fn clear_halt(&self, collection: &str, range_id: u64) -> Option<StrictWriteHaltReason> {
        let mut state = self.state.write();
        let removed = state
            .halts
            .get_mut(collection)
            .and_then(|ranges| ranges.remove(&range_id));
        if state.halts.get(collection).is_some_and(HashMap::is_empty) {
            state.halts.remove(collection);
        }
        removed
    }

    pub fn halt_reason(&self, collection: &str, range_id: u64) -> Option<StrictWriteHaltReason> {
        self.state.read().halt(collection, range_id).cloned()
    }

    pub fn is_halted(&self, collection: &str, range_id: u64) -> bool {
        self.state.read().halt(collection, range_id).is_some()
    }

    pub fn check_write_admitted(&self, collection: &str, range_id: u64) -> RedDBResult<()> {
        let state = self.state.read();
        if let Some(halt) = state.halt(collection, range_id) {
            return Err(RedDBError::ReadOnly(format!(
                "strict writes halted for {collection}/{range_id}: {halt}"
            )));
        }
        Ok(())
    }

    pub fn begin_write_progress(
        &self,
        collection: &str,
        range_id: u64,
        target_lsn: u64,
    ) -> RedDBResult<Option<WriteAckProgress>> {
        let state = self.state.read();
        if let Some(halt) = state.halt(collection, range_id) {
            return Err(RedDBError::ReadOnly(format!(
                "strict writes halted for {collection}/{range_id}: {halt}"
            )));
        }
        let Some(config) = state.config(collection, range_id) else {
            return Ok(None);
        };
        config.track_write(target_lsn).map(Some)
    }

    pub fn evaluate_write_acks(
        &self,
        collection: &str,
        range_id: u64,
        owner_replica: &ReplicaDescriptor,
        acked_peers: &[ReplicaDescriptor],
    ) -> Result<StrictAckVerdict, RedDBError> {
        let config = {
            let state = self.state.read();
            if let Some(halt) = state.halt(collection, range_id) {
                return Err(RedDBError::ReadOnly(format!(
                    "strict writes halted for {collection}/{range_id}: {halt}"
                )));
            }
            let Some(config) = state.config(collection, range_id) else {
                return Ok(StrictAckVerdict::NotConfigured);
            };
            config.clone()
        };

        let mut progress = config.track_write(EVALUATION_SYNTHETIC_LSN)?;
        let joint_checked = config.joint_new_spec.is_some();
        let mut acked_full_durable_nodes = BTreeSet::new();
        let mut acked_remote_regions = BTreeSet::new();
        let mut rejected_ineligible_acks = Vec::new();

        for replica in std::iter::once(owner_replica).chain(acked_peers.iter()) {
            record_replica_ack(
                &config,
                &mut progress,
                replica,
                &mut acked_full_durable_nodes,
                &mut acked_remote_regions,
                &mut rejected_ineligible_acks,
            );
        }

        let decision = progress.evaluate();
        match decision {
            WriteDurabilityDecision::ConfirmedStrict => {
                assert!(
                    !acked_full_durable_nodes.is_empty(),
                    "invariant: confirmed strict quorum requires at least one FullDurable ack"
                );
                assert!(
                    !acked_remote_regions.is_empty(),
                    "invariant: confirmed strict quorum requires at least one remote FullDurable region"
                );
                Ok(StrictAckVerdict::Satisfied {
                    acked_full_durable_nodes,
                    acked_remote_regions,
                    rejected_ineligible_acks,
                    joint_checked,
                })
            }
            other => {
                let reason = describe_unsatisfied_strict_quorum(
                    collection,
                    range_id,
                    &config,
                    &other,
                    &acked_full_durable_nodes,
                    &acked_remote_regions,
                    rejected_ineligible_acks.len(),
                );
                Ok(StrictAckVerdict::Unsatisfied {
                    decision: other,
                    acked_full_durable_nodes,
                    acked_remote_regions,
                    rejected_ineligible_acks,
                    joint_checked,
                    reason,
                })
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpDedupPrecheck {
    New,
    DuplicateReplay {
        committed_lsn: u64,
        result_summary: OpOutcomeSummary,
    },
    ConflictPayloadMismatch,
    RejectedExpired,
}

#[derive(Debug)]
pub struct LiveOpDedupCoordinator {
    tables: RwLock<HashMap<String, HashMap<u64, RangeOpDedupTable>>>,
}

impl Default for LiveOpDedupCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveOpDedupCoordinator {
    pub fn new() -> Self {
        Self {
            tables: RwLock::new(HashMap::new()),
        }
    }

    pub fn precheck_operation(
        &self,
        store: &UnifiedStore,
        collection: &str,
        range_id: u64,
        op_id: &str,
        payload_hash: [u8; 32],
        now_ms: u64,
    ) -> RedDBResult<OpDedupPrecheck> {
        let operation = OperationId::new(op_id, now_ms).map_err(map_op_dedup_error)?;
        {
            let tables = self.tables.read();
            if let Some(table) = tables
                .get(collection)
                .and_then(|ranges| ranges.get(&range_id))
            {
                return lookup_op_dedup_precheck(table, &operation, payload_hash);
            }
        }

        let hydrated = store.load_range_op_dedup_table(collection, range_id)?;
        let mut tables = self.tables.write();
        let table = tables
            .entry(collection.to_owned())
            .or_default()
            .entry(range_id)
            .or_insert(hydrated);
        lookup_op_dedup_precheck(table, &operation, payload_hash)
    }

    pub fn stage_and_build_change_record(
        &self,
        store: &UnifiedStore,
        collection: &str,
        range_id: u64,
        epoch: u64,
        term: u64,
        lsn: u64,
        op_id: &str,
        payload_hash: [u8; 32],
        created_at_ms: u64,
    ) -> RedDBResult<(OpDedupRecord, ChangeRecord)> {
        let result_digest_blake3 =
            compute_default_outcome_digest(collection, range_id, epoch, lsn, payload_hash);
        self.stage_and_build_change_record_with_outcome(
            store,
            collection,
            range_id,
            epoch,
            term,
            lsn,
            op_id,
            payload_hash,
            created_at_ms,
            0,
            result_digest_blake3,
        )
    }

    pub fn stage_and_build_change_record_with_outcome(
        &self,
        store: &UnifiedStore,
        collection: &str,
        range_id: u64,
        epoch: u64,
        term: u64,
        lsn: u64,
        op_id: &str,
        payload_hash: [u8; 32],
        created_at_ms: u64,
        affected_rows: u64,
        result_digest_blake3: [u8; 32],
    ) -> RedDBResult<(OpDedupRecord, ChangeRecord)> {
        let operation_id = OperationId::new(op_id, created_at_ms).map_err(map_op_dedup_error)?;
        let record = OpDedupRecord {
            operation_id,
            request_fingerprint_blake3: payload_hash,
            outcome: OpOutcomeSummary {
                applied_lsn: lsn,
                ownership_epoch: epoch,
                affected_rows,
                result_digest_blake3,
            },
        };
        record.validate().map_err(map_op_dedup_error)?;
        let encoded = encode_record(&record).map_err(map_op_dedup_error)?;
        store.stage_op_dedup_record(collection, range_id, &record)?;

        let change_record = ChangeRecord::for_op_dedup(
            lsn,
            created_at_ms,
            collection,
            range_id,
            &record.operation_id.client_op_id,
            encoded,
        )
        .with_range_authority(range_id, epoch)
        .with_term(term);

        assert!(
            change_record.is_op_dedup(),
            "invariant: staged op-dedup change record must carry op-dedup markers"
        );
        assert!(
            change_record.op_dedup_payload().is_some(),
            "invariant: staged op-dedup change record must parse cleanly"
        );
        Ok((record, change_record))
    }

    pub fn advance_floor(
        &self,
        store: &UnifiedStore,
        collection: &str,
        range_id: u64,
        floor_ts_ms: u64,
    ) -> RedDBResult<u64> {
        let persisted_floor = store.stage_op_dedup_floor(collection, range_id, floor_ts_ms)?;
        let mut tables = self.tables.write();
        if let Some(table) = tables
            .get_mut(collection)
            .and_then(|ranges| ranges.get_mut(&range_id))
        {
            table.advance_floor(persisted_floor);
        }
        Ok(persisted_floor)
    }

    pub fn collect_garbage(
        &self,
        store: &UnifiedStore,
        collection: &str,
        range_id: u64,
        now_ms: u64,
        policy: &OpDedupRetentionPolicy,
    ) -> RedDBResult<OpDedupGcOutcome> {
        let mut working_table = {
            let tables = self.tables.read();
            tables
                .get(collection)
                .and_then(|ranges| ranges.get(&range_id))
                .cloned()
        };
        if working_table.is_none() {
            working_table = Some(store.load_range_op_dedup_table(collection, range_id)?);
        }
        let mut table = working_table.expect("invariant: op-dedup table loaded or cloned");
        let mut outcome = table.collect_garbage(now_ms, policy);
        let persisted_floor =
            store.stage_op_dedup_floor(collection, range_id, outcome.new_floor_ts_ms)?;
        table.advance_floor(persisted_floor);
        outcome.new_floor_ts_ms = table.dedup_floor_ts_ms();

        let mut tables = self.tables.write();
        tables
            .entry(collection.to_owned())
            .or_default()
            .insert(range_id, table);
        Ok(outcome)
    }

    pub fn record_committed(&self, collection: &str, range_id: u64, record: OpDedupRecord) {
        let mut tables = self.tables.write();
        let should_invalidate = {
            let Some(table) = tables
                .get_mut(collection)
                .and_then(|ranges| ranges.get_mut(&range_id))
            else {
                return;
            };
            table.record_applied(record).is_err()
        };
        if should_invalidate {
            remove_cached_range(&mut tables, collection, range_id);
        }
    }

    pub fn invalidate_range(&self, collection: &str, range_id: u64) {
        let mut tables = self.tables.write();
        remove_cached_range(&mut tables, collection, range_id);
    }
}

fn record_replica_ack(
    config: &StrictRangeWriteConfig,
    progress: &mut WriteAckProgress,
    replica: &ReplicaDescriptor,
    acked_full_durable_nodes: &mut BTreeSet<String>,
    acked_remote_regions: &mut BTreeSet<String>,
    rejected_ineligible_acks: &mut Vec<RejectedAck>,
) {
    if !replica.is_strict_data_eligible() {
        let outcome = progress.record_ack(
            &replica.node_id,
            replica.durability_class,
            EVALUATION_SYNTHETIC_LSN,
        );
        assert!(
            matches!(outcome, AckRecordOutcome::IgnoredIneligibleClass { .. }),
            "invariant: ineligible durability class must never be accepted by WriteAckProgress"
        );
        rejected_ineligible_acks.push(RejectedAck {
            node_id: replica.node_id.clone(),
            durability_class: replica.durability_class,
            reason: format!(
                "durability class {} is ineligible for FullDurable strict quorum",
                replica.durability_class
            ),
        });
        return;
    }

    if let Some(expected_region) = configured_region_for_node(config, &replica.node_id) {
        if replica.region.as_str() != expected_region {
            rejected_ineligible_acks.push(RejectedAck {
                node_id: replica.node_id.clone(),
                durability_class: replica.durability_class,
                reason: format!(
                    "replica region {:?} does not match configured region {:?}",
                    replica.region, expected_region
                ),
            });
            return;
        }
    }

    match progress.record_ack(
        &replica.node_id,
        replica.durability_class,
        EVALUATION_SYNTHETIC_LSN,
    ) {
        AckRecordOutcome::Accepted => {
            acked_full_durable_nodes.insert(replica.node_id.clone());
            if is_eligible_remote_node(config, &replica.node_id) {
                acked_remote_regions.insert(replica.region.clone());
            }
        }
        AckRecordOutcome::IgnoredIneligibleClass {
            node_id,
            durability_class,
        } => {
            rejected_ineligible_acks.push(RejectedAck {
                node_id,
                durability_class,
                reason: format!(
                    "durability class {durability_class} is ineligible for FullDurable strict quorum"
                ),
            });
        }
        AckRecordOutcome::IgnoredConfiguredIneligible {
            node_id,
            configured_class,
        } => {
            rejected_ineligible_acks.push(RejectedAck {
                node_id,
                durability_class: configured_class,
                reason: format!(
                    "configured durability class {configured_class} is ineligible for FullDurable strict quorum"
                ),
            });
        }
        AckRecordOutcome::IgnoredUnknownReplica { node_id } => {
            rejected_ineligible_acks.push(RejectedAck {
                node_id,
                durability_class: replica.durability_class,
                reason: "node is not a member of the active strict quorum spec".to_owned(),
            });
        }
        AckRecordOutcome::IgnoredBelowTargetLsn {
            node_id,
            target_lsn,
            observed_lsn,
        } => {
            rejected_ineligible_acks.push(RejectedAck {
                node_id,
                durability_class: replica.durability_class,
                reason: format!("observed LSN {observed_lsn} is below target LSN {target_lsn}"),
            });
        }
    }
}

fn configured_region_for_node<'a>(
    config: &'a StrictRangeWriteConfig,
    node_id: &str,
) -> Option<&'a str> {
    spec_region_for_node(&config.spec, node_id).or_else(|| {
        config
            .joint_new_spec
            .as_ref()
            .and_then(|new_spec| spec_region_for_node(new_spec, node_id))
    })
}

fn spec_region_for_node<'a>(spec: &'a StrictQuorumSpec, node_id: &str) -> Option<&'a str> {
    if spec.owner_id == node_id {
        return Some(spec.owner_region.as_str());
    }
    spec.local_replicas
        .iter()
        .chain(spec.remote_replicas.iter())
        .find(|replica| replica.node_id == node_id)
        .map(|replica| replica.region.as_str())
}

fn is_eligible_remote_node(config: &StrictRangeWriteConfig, node_id: &str) -> bool {
    let in_old = config
        .spec
        .eligible_remote_replicas()
        .iter()
        .any(|replica| replica.node_id == node_id);
    let in_new = config.joint_new_spec.as_ref().is_some_and(|new_spec| {
        new_spec
            .eligible_remote_replicas()
            .iter()
            .any(|replica| replica.node_id == node_id)
    });
    in_old || in_new
}

fn describe_unsatisfied_strict_quorum(
    collection: &str,
    range_id: u64,
    config: &StrictRangeWriteConfig,
    decision: &WriteDurabilityDecision,
    acked_nodes: &BTreeSet<String>,
    acked_remote_regions: &BTreeSet<String>,
    rejected_count: usize,
) -> String {
    if let WriteDurabilityDecision::Impossible { reason } = decision {
        return format!("strict durability impossible for {collection}/{range_id}: {reason}");
    }
    let joint_label = if config.joint_new_spec.is_some() {
        "joint C_old+C_new "
    } else {
        ""
    };
    format!(
        "{joint_label}strict durability quorum unsatisfied for {collection}/{range_id}: \
         accepted {} FullDurable node(s) across {} remote region(s) \
         (required local_write_quorum={}, remote_write_regions_min={}; \
         rejected {rejected_count} ineligible/unmatched ack(s))",
        acked_nodes.len(),
        acked_remote_regions.len(),
        config.spec.local_write_quorum,
        config.spec.remote_write_regions_min,
    )
}

fn lookup_op_dedup_precheck(
    table: &RangeOpDedupTable,
    operation: &OperationId,
    payload_hash: [u8; 32],
) -> RedDBResult<OpDedupPrecheck> {
    match table
        .lookup(operation, payload_hash, u64::MAX)
        .map_err(map_op_dedup_error)?
    {
        OpDedupLookup::Miss => Ok(OpDedupPrecheck::New),
        OpDedupLookup::HitCompleted(result_summary) => Ok(OpDedupPrecheck::DuplicateReplay {
            committed_lsn: result_summary.applied_lsn,
            result_summary,
        }),
        OpDedupLookup::HitInFlight { applied_lsn } => Err(RedDBError::InvalidOperation(format!(
            "operation {:?} is already in flight at LSN {applied_lsn}",
            operation.client_op_id
        ))),
        OpDedupLookup::PayloadMismatch { .. } => Ok(OpDedupPrecheck::ConflictPayloadMismatch),
        OpDedupLookup::WindowExpired { .. } => Ok(OpDedupPrecheck::RejectedExpired),
    }
}

fn compute_default_outcome_digest(
    collection: &str,
    range_id: u64,
    epoch: u64,
    lsn: u64,
    payload_hash: [u8; 32],
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(DEFAULT_OUTCOME_DIGEST_DOMAIN);
    let coll_len = u64::try_from(collection.len()).expect("invariant: usize fits u64");
    hasher.update(&coll_len.to_le_bytes());
    hasher.update(collection.as_bytes());
    hasher.update(&range_id.to_le_bytes());
    hasher.update(&epoch.to_le_bytes());
    hasher.update(&lsn.to_le_bytes());
    hasher.update(&payload_hash);
    *hasher.finalize().as_bytes()
}

fn remove_cached_range(
    tables: &mut HashMap<String, HashMap<u64, RangeOpDedupTable>>,
    collection: &str,
    range_id: u64,
) {
    if let Some(ranges) = tables.get_mut(collection) {
        ranges.remove(&range_id);
        if ranges.is_empty() {
            tables.remove(collection);
        }
    }
}

fn map_strict_quorum_error(err: StrictQuorumError) -> RedDBError {
    RedDBError::InvalidConfig(err.to_string())
}

fn map_op_dedup_error(err: OpDedupError) -> RedDBError {
    match err {
        OpDedupError::ChecksumMismatch
        | OpDedupError::CorruptEncoding { .. }
        | OpDedupError::UnsupportedVersion { .. }
        | OpDedupError::DuplicateSnapshotEntry { .. }
        | OpDedupError::EntryCountExceedsHardCap { .. } => RedDBError::Internal(err.to_string()),
        _ => RedDBError::InvalidOperation(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::DurabilityMode;
    use crate::cluster::op_dedup::{compute_request_fingerprint, decode_record};
    use crate::storage::unified::store::StoreWalCaptureGuard;
    use crate::storage::UnifiedStoreConfig;

    fn full_replica(node_id: &str, region: &str) -> ReplicaDescriptor {
        ReplicaDescriptor::new(node_id, region, ReplicaDurabilityClass::FullDurable)
    }

    fn sample_three_region_spec() -> StrictQuorumSpec {
        StrictQuorumSpec {
            owner_id: "us-1".to_owned(),
            owner_region: "us-east".to_owned(),
            local_replicas: vec![full_replica("us-2", "us-east")],
            remote_replicas: vec![
                full_replica("eu-1", "eu-west"),
                full_replica("ap-1", "ap-south"),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        }
    }

    fn sample_strict_config(
        spec: StrictQuorumSpec,
        joint_new_spec: Option<StrictQuorumSpec>,
    ) -> StrictRangeWriteConfig {
        StrictRangeWriteConfig {
            spec,
            joint_new_spec,
            durability_floor: DurabilityFloor::GlobalStrict,
            allow_auto_failover: false,
        }
    }

    #[test]
    fn strict_quorum_satisfied_across_regions_and_fails_on_shortfall() {
        let registry = StrictWriteRegistry::new();
        let spec = sample_three_region_spec();
        registry
            .configure_range("credit_accounts", 1, sample_strict_config(spec, None))
            .expect("invariant: valid 3-region strict spec configures cleanly");

        let owner = full_replica("us-1", "us-east");
        let local_mirror = full_replica("us-2", "us-east");
        let eu_mirror = full_replica("eu-1", "eu-west");

        let satisfied = registry
            .evaluate_write_acks(
                "credit_accounts",
                1,
                &owner,
                &[local_mirror.clone(), eu_mirror.clone()],
            )
            .expect("evaluate strict quorum");
        assert!(satisfied.is_satisfied());
        assert_eq!(
            satisfied,
            StrictAckVerdict::Satisfied {
                acked_full_durable_nodes: BTreeSet::from([
                    "us-1".to_owned(),
                    "us-2".to_owned(),
                    "eu-1".to_owned(),
                ]),
                acked_remote_regions: BTreeSet::from(["eu-west".to_owned()]),
                rejected_ineligible_acks: Vec::new(),
                joint_checked: false,
            }
        );

        let missing_remote = registry
            .evaluate_write_acks("credit_accounts", 1, &owner, &[local_mirror])
            .expect("evaluate missing remote region");
        assert!(!missing_remote.is_satisfied());
        assert!(matches!(
            missing_remote,
            StrictAckVerdict::Unsatisfied {
                joint_checked: false,
                ..
            }
        ));

        let missing_local_quorum = registry
            .evaluate_write_acks("credit_accounts", 1, &owner, &[eu_mirror])
            .expect("evaluate missing local mirror");
        assert!(!missing_local_quorum.is_satisfied());

        let unconfigured = registry
            .evaluate_write_acks("other_table", 99, &owner, &[])
            .expect("unconfigured range returns NotConfigured");
        assert!(unconfigured.is_not_configured());
        assert!(!unconfigured.is_satisfied());
    }

    #[test]
    fn joint_quorum_requires_both_old_and_new_configurations() {
        let registry = StrictWriteRegistry::new();
        let old_spec = StrictQuorumSpec {
            owner_id: "us-1".to_owned(),
            owner_region: "us-east".to_owned(),
            local_replicas: vec![full_replica("us-2", "us-east")],
            remote_replicas: vec![
                full_replica("eu-1", "eu-west"),
                full_replica("ap-1", "ap-south"),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };
        let new_spec = StrictQuorumSpec {
            owner_id: "us-1".to_owned(),
            owner_region: "us-east".to_owned(),
            local_replicas: vec![full_replica("us-3", "us-east")],
            remote_replicas: vec![
                full_replica("sa-1", "sa-east"),
                full_replica("ap-1", "ap-south"),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };
        registry
            .configure_range(
                "credit_ledger",
                4,
                sample_strict_config(old_spec, Some(new_spec)),
            )
            .expect("invariant: valid joint quorum configures cleanly");

        let owner = full_replica("us-1", "us-east");
        let us2 = full_replica("us-2", "us-east");
        let us3 = full_replica("us-3", "us-east");
        let eu1 = full_replica("eu-1", "eu-west");
        let sa1 = full_replica("sa-1", "sa-east");

        let only_old = registry
            .evaluate_write_acks("credit_ledger", 4, &owner, &[us2.clone(), eu1.clone()])
            .expect("evaluate C_old only");
        assert!(matches!(
            only_old,
            StrictAckVerdict::Unsatisfied {
                joint_checked: true,
                ..
            }
        ));

        let only_new = registry
            .evaluate_write_acks("credit_ledger", 4, &owner, &[us3.clone(), sa1.clone()])
            .expect("evaluate C_new only");
        assert!(matches!(
            only_new,
            StrictAckVerdict::Unsatisfied {
                joint_checked: true,
                ..
            }
        ));

        let both_joint = registry
            .evaluate_write_acks("credit_ledger", 4, &owner, &[us2, us3, eu1, sa1])
            .expect("evaluate C_old + C_new");
        assert!(matches!(
            both_joint,
            StrictAckVerdict::Satisfied {
                joint_checked: true,
                ..
            }
        ));
    }

    #[test]
    fn strict_quorum_rejects_async_wal_in_memory_and_witness_acks() {
        let registry = StrictWriteRegistry::new();
        let spec = StrictQuorumSpec {
            owner_id: "us-1".to_owned(),
            owner_region: "us-east".to_owned(),
            local_replicas: vec![
                full_replica("us-2", "us-east"),
                ReplicaDescriptor::new("us-mem", "us-east", ReplicaDurabilityClass::InMemory),
            ],
            remote_replicas: vec![
                full_replica("eu-1", "eu-west"),
                ReplicaDescriptor::new("eu-async", "eu-west", ReplicaDurabilityClass::AsyncWal),
                ReplicaDescriptor::new("ap-wit", "ap-south", ReplicaDurabilityClass::Witness),
            ],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 1,
        };
        registry
            .configure_range("credit_holds", 2, sample_strict_config(spec, None))
            .expect("invariant: spec with eligible + ineligible replicas validates");

        let owner = full_replica("us-1", "us-east");
        let in_memory_peer =
            ReplicaDescriptor::new("us-mem", "us-east", ReplicaDurabilityClass::InMemory);
        let async_wal_peer =
            ReplicaDescriptor::new("eu-async", "eu-west", ReplicaDurabilityClass::AsyncWal);
        let witness_peer =
            ReplicaDescriptor::new("ap-wit", "ap-south", ReplicaDurabilityClass::Witness);

        let rejected = registry
            .evaluate_write_acks(
                "credit_holds",
                2,
                &owner,
                &[in_memory_peer, async_wal_peer, witness_peer],
            )
            .expect("evaluate ineligible peers");
        match rejected {
            StrictAckVerdict::Unsatisfied {
                rejected_ineligible_acks,
                acked_remote_regions,
                ..
            } => {
                assert_eq!(rejected_ineligible_acks.len(), 3);
                assert!(acked_remote_regions.is_empty());
            }
            other => panic!("expected Unsatisfied verdict for ineligible peers, got {other:?}"),
        }

        let spoofed_async_as_full = full_replica("eu-async", "eu-west");
        let local_full = full_replica("us-2", "us-east");
        let spoofed_verdict = registry
            .evaluate_write_acks(
                "credit_holds",
                2,
                &owner,
                &[local_full.clone(), spoofed_async_as_full],
            )
            .expect("evaluate spoofed async peer");
        assert!(matches!(
            spoofed_verdict,
            StrictAckVerdict::Unsatisfied {
                ref rejected_ineligible_acks,
                ..
            } if rejected_ineligible_acks.len() == 1
        ));

        let ineligible_owner =
            ReplicaDescriptor::new("us-1", "us-east", ReplicaDurabilityClass::AsyncWal);
        let remote_full = full_replica("eu-1", "eu-west");
        let owner_rejected = registry
            .evaluate_write_acks(
                "credit_holds",
                2,
                &ineligible_owner,
                &[local_full, remote_full],
            )
            .expect("evaluate ineligible owner");
        assert!(!owner_rejected.is_satisfied());
    }

    #[test]
    fn halt_range_fails_closed_writes_and_gates_auto_failover() {
        let registry = StrictWriteRegistry::new();
        let spec = sample_three_region_spec();
        registry
            .configure_range("credit_accounts", 7, sample_strict_config(spec, None))
            .expect("configure strict range");

        assert!(registry.is_strict_range("credit_accounts", 7));
        assert!(!registry.allows_auto_failover("credit_accounts", 7));
        assert!(!registry.is_strict_range("credit_accounts", 8));
        assert!(registry.allows_auto_failover("credit_accounts", 8));
        assert!(registry.check_write_admitted("credit_accounts", 7).is_ok());

        registry.halt_range(
            "credit_accounts",
            7,
            "surviving FullDurable data regions dropped below 2".to_owned(),
        );
        assert!(registry.is_halted("credit_accounts", 7));
        let err = registry
            .check_write_admitted("credit_accounts", 7)
            .expect_err("halted range must fail closed");
        assert!(matches!(err, RedDBError::ReadOnly(ref msg) if msg.contains("dropped below 2")));

        let owner = full_replica("us-1", "us-east");
        let acks = [
            full_replica("us-2", "us-east"),
            full_replica("eu-1", "eu-west"),
        ];
        let eval_err = registry
            .evaluate_write_acks("credit_accounts", 7, &owner, &acks)
            .expect_err("halted range must fail closed in evaluate_write_acks too");
        assert!(matches!(eval_err, RedDBError::ReadOnly(_)));

        let cleared = registry
            .clear_halt("credit_accounts", 7)
            .expect("halt reason returned on clear");
        assert!(cleared.as_str().contains("dropped below 2"));
        assert!(!registry.is_halted("credit_accounts", 7));
        assert!(registry.check_write_admitted("credit_accounts", 7).is_ok());
        assert!(registry
            .evaluate_write_acks("credit_accounts", 7, &owner, &acks)
            .expect("unhalted range evaluates normally")
            .is_satisfied());
    }

    #[test]
    fn op_dedup_survives_crash_reopen_idempotent_replay_and_conflict_rejection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("strict_op_dedup_crash.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            ..UnifiedStoreConfig::default()
        };

        let payload_escrow = compute_request_fingerprint("credit_accounts", 7, b"hold:100:acct-42");
        let payload_conflict =
            compute_request_fingerprint("credit_accounts", 7, b"hold:999:acct-42");
        let payload_aborted =
            compute_request_fingerprint("credit_accounts", 7, b"hold:250:acct-99");
        let committed_record;

        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open store");
            let dedup = LiveOpDedupCoordinator::new();

            assert_eq!(
                dedup
                    .precheck_operation(
                        &store,
                        "credit_accounts",
                        7,
                        "op-escrow-001",
                        payload_escrow,
                        10_000,
                    )
                    .expect("initial precheck"),
                OpDedupPrecheck::New
            );

            {
                let _pub_lock = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                let (record, change_record) = dedup
                    .stage_and_build_change_record(
                        &store,
                        "credit_accounts",
                        7,
                        3,
                        5,
                        42,
                        "op-escrow-001",
                        payload_escrow,
                        10_000,
                    )
                    .expect("stage op-dedup and build change record");
                assert!(change_record.is_op_dedup());
                assert_eq!(change_record.term, 5);
                assert_eq!(change_record.lsn, 42);
                assert_eq!(change_record.ownership_epoch, Some(3));
                assert_eq!(change_record.range_id, Some(7));
                let (wire_coll, wire_range, wire_bytes) = change_record
                    .op_dedup_payload()
                    .expect("valid op-dedup wire payload");
                assert_eq!(wire_coll, "credit_accounts");
                assert_eq!(wire_range, 7);
                assert_eq!(
                    decode_record(wire_bytes).expect("decode wire record"),
                    record
                );

                let actions = capture.finish();
                store
                    .append_deferred_store_wal_actions(actions)
                    .expect("commit atomic WAL");
                dedup.record_committed("credit_accounts", 7, record.clone());
                committed_record = record;
            }

            assert_eq!(
                dedup
                    .precheck_operation(
                        &store,
                        "credit_accounts",
                        7,
                        "op-escrow-001",
                        payload_escrow,
                        10_050,
                    )
                    .expect("in-memory replay precheck"),
                OpDedupPrecheck::DuplicateReplay {
                    committed_lsn: 42,
                    result_summary: committed_record.outcome,
                }
            );

            {
                let _pub_lock = store.vault_publication_lock.lock();
                let _aborted_capture = StoreWalCaptureGuard::begin(None);
                let _ = dedup
                    .stage_and_build_change_record(
                        &store,
                        "credit_accounts",
                        7,
                        3,
                        5,
                        43,
                        "op-aborted-002",
                        payload_aborted,
                        10_100,
                    )
                    .expect("stage aborted op-dedup before simulated crash");
            }
        }

        let reopened = UnifiedStore::open_with_config(&path, config.clone()).expect("reopen 1");
        let cold_dedup = LiveOpDedupCoordinator::new();

        assert_eq!(
            cold_dedup
                .precheck_operation(
                    &reopened,
                    "credit_accounts",
                    7,
                    "op-escrow-001",
                    payload_escrow,
                    11_000,
                )
                .expect("post-crash idempotent replay"),
            OpDedupPrecheck::DuplicateReplay {
                committed_lsn: 42,
                result_summary: committed_record.outcome,
            }
        );

        assert_eq!(
            cold_dedup
                .precheck_operation(
                    &reopened,
                    "credit_accounts",
                    7,
                    "op-escrow-001",
                    payload_conflict,
                    11_000,
                )
                .expect("post-crash conflict detection"),
            OpDedupPrecheck::ConflictPayloadMismatch
        );

        assert_eq!(
            cold_dedup
                .precheck_operation(
                    &reopened,
                    "credit_accounts",
                    7,
                    "op-aborted-002",
                    payload_aborted,
                    11_000,
                )
                .expect("aborted write must not persist across crash"),
            OpDedupPrecheck::New
        );

        {
            let _pub_lock = reopened.vault_publication_lock.lock();
            let capture = StoreWalCaptureGuard::begin(None);
            let floor = cold_dedup
                .advance_floor(&reopened, "credit_accounts", 7, 20_000)
                .expect("advance durable floor");
            assert_eq!(floor, 20_000);
            let actions = capture.finish();
            reopened
                .append_deferred_store_wal_actions(actions)
                .expect("commit floor advance");
        }
        reopened.persist().expect("checkpoint to paged base");
        drop(reopened);

        let reopened2 = UnifiedStore::open_with_config(&path, config).expect("reopen 2");
        let post_checkpoint_dedup = LiveOpDedupCoordinator::new();
        assert_eq!(
            post_checkpoint_dedup
                .precheck_operation(
                    &reopened2,
                    "credit_accounts",
                    7,
                    "op-stale-before-floor",
                    payload_aborted,
                    19_999,
                )
                .expect("stale op below floor must fail closed"),
            OpDedupPrecheck::RejectedExpired
        );
        post_checkpoint_dedup.invalidate_range("credit_accounts", 7);
        assert_eq!(
            post_checkpoint_dedup
                .precheck_operation(
                    &reopened2,
                    "credit_accounts",
                    7,
                    "op-escrow-001",
                    payload_escrow,
                    25_000,
                )
                .expect("rehydrate after invalidate"),
            OpDedupPrecheck::DuplicateReplay {
                committed_lsn: 42,
                result_summary: committed_record.outcome,
            }
        );
    }
}
