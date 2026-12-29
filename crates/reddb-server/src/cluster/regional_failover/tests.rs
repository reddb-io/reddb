//! Seeded deterministic multi-region fault simulator and ADR 0089 Step 5
//! qualification tests for [`super`].

use super::super::failure_domain::FailureDomainMap;
use super::super::manual_recovery::TailCopyDirective;
use super::super::op_dedup::{
    compute_request_fingerprint, decode_record, encode_record, OpDedupLookup, OpDedupRecord,
    OpOutcomeSummary, OperationId, RangeOpDedupTable,
};
use super::super::strict_durability::{
    JointQuorumSpec, ReplicaDurabilityClass, WriteAckProgress, WriteDurabilityDecision,
};
use super::*;

struct SeededRng(u64);

impl SeededRng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn next_index(&mut self, bound: usize) -> usize {
        assert!(bound > 0, "invariant: rng bound must be positive");
        let bound_u64 = u64::try_from(bound).expect("invariant: usize fits u64");
        usize::try_from(self.next_u64() % bound_u64).expect("invariant: mod fits usize")
    }
}

#[derive(Clone)]
struct SimWalRecord {
    lsn: u64,
    term: u64,
    key: String,
    value: String,
    encoded_op_dedup: Vec<u8>,
    chained_tail_hash: [u8; 32],
}

#[derive(Clone)]
struct SimNode {
    node_id: String,
    region: String,
    durability_class: ReplicaDurabilityClass,
    is_voter: bool,
    epoch: u64,
    term: u64,
    wal: Vec<SimWalRecord>,
    kv: BTreeMap<String, String>,
    durable_lsn: u64,
    applied_lsn: u64,
    known_committed_lsn: u64,
    dedup: RangeOpDedupTable,
    alive: bool,
    partitioned: bool,
}

impl SimNode {
    fn new(id: &str, region: &str, class: ReplicaDurabilityClass, is_voter: bool) -> Self {
        Self {
            node_id: id.to_owned(),
            region: region.to_owned(),
            durability_class: class,
            is_voter,
            epoch: 1,
            term: 1,
            wal: Vec::new(),
            kv: BTreeMap::new(),
            durable_lsn: 0,
            applied_lsn: 0,
            known_committed_lsn: 0,
            dedup: RangeOpDedupTable::new(),
            alive: true,
            partitioned: false,
        }
    }

    fn tail_hash(&self) -> [u8; 32] {
        self.wal.last().map_or([0u8; 32], |r| r.chained_tail_hash)
    }

    fn hash_at_lsn(&self, lsn: u64) -> Option<[u8; 32]> {
        if lsn == 0 {
            return Some([0u8; 32]);
        }
        let idx = usize::try_from(lsn - 1).expect("invariant: test lsn fits usize");
        self.wal.get(idx).map(|r| r.chained_tail_hash)
    }

    fn append_durable_and_apply(&mut self, entry: SimWalRecord) {
        assert_eq!(entry.lsn, self.durable_lsn + 1, "invariant: gap-free WAL");
        let op_rec = decode_record(&entry.encoded_op_dedup).expect("invariant: valid dedup");
        self.dedup
            .record_applied(op_rec)
            .expect("invariant: atomic dedup record");
        self.kv.insert(entry.key.clone(), entry.value.clone());
        self.durable_lsn = entry.lsn;
        self.applied_lsn = entry.lsn;
        self.term = entry.term;
        self.wal.push(entry);
    }

    fn wipe_blank(&mut self) {
        self.wal.clear();
        self.kv.clear();
        self.durable_lsn = 0;
        self.applied_lsn = 0;
        self.known_committed_lsn = 0;
        self.dedup = RangeOpDedupTable::new();
    }

    fn install_snapshot_from(&mut self, donor: &Self) {
        let bytes = donor
            .dedup
            .encode_snapshot()
            .expect("invariant: encode dedup snapshot");
        let dedup = RangeOpDedupTable::decode_snapshot_with_min_floor(
            &bytes,
            self.dedup.dedup_floor_ts_ms(),
        )
        .expect("invariant: monotonic dedup floor on snapshot");
        self.wal = donor.wal.clone();
        self.kv = donor.kv.clone();
        self.durable_lsn = donor.durable_lsn;
        self.applied_lsn = donor.applied_lsn;
        self.known_committed_lsn = donor.known_committed_lsn;
        self.term = donor.term;
        self.epoch = donor.epoch;
        self.dedup = dedup;
    }

    fn probe(&self) -> ReplicaCursorProbe {
        ReplicaCursorProbe {
            node_id: self.node_id.clone(),
            region: self.region.clone(),
            durability_class: self.durability_class,
            epoch: self.epoch,
            term: self.term,
            durable_lsn: self.durable_lsn,
            applied_lsn: self.applied_lsn,
            known_committed_lsn: self.known_committed_lsn,
            tail_hash_blake3: self.tail_hash(),
            gap_free: true,
        }
    }

    fn descriptor(&self) -> ReplicaDescriptor {
        ReplicaDescriptor::new(&self.node_id, &self.region, self.durability_class)
    }

    fn layout_view(&self) -> MemberLayoutView {
        MemberLayoutView {
            node_id: self.node_id.clone(),
            is_witness: self.durability_class == ReplicaDurabilityClass::Witness,
            is_voter: self.is_voter,
            is_active: true,
            is_draining: false,
            grpc_addr: format!("127.0.0.1:{}", self.node_id),
            failure_domains: FailureDomainMap::parse_member_spec(&format!(
                "region={}",
                self.region
            ))
            .expect("invariant: valid region domain"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientStatus {
    Acked,
    Rejected,
    Uncertain,
}

struct JournalEntry {
    op_id: String,
    ts_ms: u64,
    key: String,
    value: String,
    status: ClientStatus,
}

struct MultiRegionFailoverSim {
    range_id: u64,
    collection: String,
    config: RegionalFailoverConfig,
    active_epoch: u64,
    active_spec: StrictQuorumSpec,
    joint_new_spec: Option<StrictQuorumSpec>,
    halted: bool,
    permitted: BTreeSet<String>,
    removed: BTreeSet<String>,
    nodes: BTreeMap<String, SimNode>,
    journal: Vec<JournalEntry>,
    next_ts_ms: u64,
}

fn rd(id: &str, region: &str, class: ReplicaDurabilityClass) -> ReplicaDescriptor {
    ReplicaDescriptor::new(id, region, class)
}

fn rset(regions: &[&str]) -> BTreeSet<String> {
    regions.iter().copied().map(str::to_owned).collect()
}

impl MultiRegionFailoverSim {
    fn build(
        range_id: u64,
        collection: &str,
        specs: &[(&str, &str, ReplicaDurabilityClass, bool)],
        active_spec: StrictQuorumSpec,
        joint_new_spec: Option<StrictQuorumSpec>,
        permitted: &[&str],
    ) -> Self {
        let nodes = specs
            .iter()
            .map(|&(id, r, c, v)| (id.to_owned(), SimNode::new(id, r, c, v)))
            .collect();
        Self {
            range_id,
            collection: collection.to_owned(),
            config: RegionalFailoverConfig::enabled_for_qualification(),
            active_epoch: 1,
            active_spec,
            joint_new_spec,
            halted: false,
            permitted: rset(permitted),
            removed: BTreeSet::new(),
            nodes,
            journal: Vec::new(),
            next_ts_ms: 100_000,
        }
    }

    fn three_region() -> Self {
        let f = ReplicaDurabilityClass::FullDurable;
        let spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: Vec::new(),
            remote_replicas: vec![rd("b1", "region-b", f), rd("c1", "region-c", f)],
            local_write_quorum: 1,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };
        Self::build(
            1,
            "accounts",
            &[
                ("a1", "region-a", f, true),
                ("b1", "region-b", f, true),
                ("c1", "region-c", f, true),
            ],
            spec,
            None,
            &["region-a", "region-b", "region-c"],
        )
    }

    fn two_region_plus_witness() -> Self {
        let (f, w) = (
            ReplicaDurabilityClass::FullDurable,
            ReplicaDurabilityClass::Witness,
        );
        let spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: vec![rd("a2", "region-a", f)],
            remote_replicas: vec![rd("b1", "region-b", f), rd("w1", "region-w", w)],
            local_write_quorum: 2,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 1,
        };
        Self::build(
            2,
            "ledger",
            &[
                ("a1", "region-a", f, true),
                ("a2", "region-a", f, false),
                ("b1", "region-b", f, true),
                ("w1", "region-w", w, true),
            ],
            spec,
            None,
            &["region-a", "region-b"],
        )
    }

    fn four_region_joint() -> Self {
        let f = ReplicaDurabilityClass::FullDurable;
        let old_spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: Vec::new(),
            remote_replicas: vec![rd("b1", "region-b", f), rd("c1", "region-c", f)],
            local_write_quorum: 1,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };
        let new_spec = StrictQuorumSpec {
            owner_id: "a1".to_owned(),
            owner_region: "region-a".to_owned(),
            local_replicas: Vec::new(),
            remote_replicas: vec![rd("c1", "region-c", f), rd("d1", "region-d", f)],
            local_write_quorum: 1,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 2,
        };
        Self::build(
            3,
            "orders",
            &[
                ("a1", "region-a", f, true),
                ("b1", "region-b", f, true),
                ("c1", "region-c", f, true),
                ("d1", "region-d", f, true),
            ],
            old_spec,
            Some(new_spec),
            &["region-a", "region-c", "region-d"],
        )
    }

    fn node(&self, id: &str) -> &SimNode {
        self.nodes.get(id).expect("invariant: sim node exists")
    }

    fn node_mut(&mut self, id: &str) -> &mut SimNode {
        self.nodes.get_mut(id).expect("invariant: sim node exists")
    }

    fn voters_by_region(&self) -> BTreeMap<String, Vec<(String, bool)>> {
        let views: Vec<MemberLayoutView> = self.nodes.values().map(SimNode::layout_view).collect();
        supervisor_voters_by_region_from_members(&views)
    }

    fn payload(key: &str, value: &str) -> Vec<u8> {
        format!("{key}={value}").into_bytes()
    }

    fn make_entry(
        &self,
        owner_id: &str,
        op_id: &str,
        ts_ms: u64,
        key: &str,
        value: &str,
    ) -> (SimWalRecord, OpOutcomeSummary) {
        let owner = self.node(owner_id);
        let next_lsn = owner.durable_lsn + 1;
        let payload = Self::payload(key, value);
        let fp = compute_request_fingerprint(&self.collection, self.range_id, &payload);
        let outcome = OpOutcomeSummary {
            applied_lsn: next_lsn,
            ownership_epoch: owner.epoch,
            affected_rows: 1,
            result_digest_blake3: *blake3::hash(&payload).as_bytes(),
        };
        let op_rec = OpDedupRecord {
            operation_id: OperationId::new(op_id, ts_ms).expect("invariant: valid op"),
            request_fingerprint_blake3: fp,
            outcome,
        };
        let encoded = encode_record(&op_rec).expect("invariant: encode dedup");
        let mut hasher = blake3::Hasher::new();
        hasher.update(&owner.tail_hash());
        hasher.update(&owner.term.to_le_bytes());
        hasher.update(&next_lsn.to_le_bytes());
        hasher.update(&payload);
        hasher.update(&encoded);
        let rec = SimWalRecord {
            lsn: next_lsn,
            term: owner.term,
            key: key.to_owned(),
            value: value.to_owned(),
            encoded_op_dedup: encoded,
            chained_tail_hash: *hasher.finalize().as_bytes(),
        };
        (rec, outcome)
    }

    fn stream_missing(&mut self, from_id: &str, to_id: &str, through_lsn: Option<u64>) {
        let after_lsn = self.node(to_id).durable_lsn;
        let missing: Vec<SimWalRecord> = self
            .node(from_id)
            .wal
            .iter()
            .filter(|r| r.lsn > after_lsn && through_lsn.is_none_or(|max| r.lsn <= max))
            .cloned()
            .collect();
        for rec in missing {
            self.node_mut(to_id).append_durable_and_apply(rec);
        }
    }

    fn write_ok(&mut self, op_id: &str, key: &str, value: &str, delayed: &[&str]) {
        let set: BTreeSet<&str> = delayed.iter().copied().collect();
        self.write_strict(op_id, None, key, value, &set, false)
            .expect("invariant: strict write confirms");
    }

    fn write_strict(
        &mut self,
        op_id: &str,
        ts_opt: Option<u64>,
        key: &str,
        value: &str,
        delayed: &BTreeSet<&str>,
        drop_reply: bool,
    ) -> Result<OpOutcomeSummary, String> {
        let ts = ts_opt.unwrap_or_else(|| {
            self.next_ts_ms += 100;
            self.next_ts_ms
        });
        if self.halted {
            self.record_journal(op_id, ts, key, value, ClientStatus::Rejected);
            return Err("strict writes halted".to_owned());
        }
        let owner_id = self.active_spec.owner_id.clone();
        let owner_epoch = self.node(&owner_id).epoch;
        if let Err(reason) =
            check_owner_write_epoch_fence(owner_epoch, owner_epoch, self.active_epoch)
        {
            self.record_journal(op_id, ts, key, value, ClientStatus::Rejected);
            return Err(reason.to_owned());
        }
        let op = OperationId::new(op_id, ts).expect("invariant: valid op");
        let fp = compute_request_fingerprint(
            &self.collection,
            self.range_id,
            &Self::payload(key, value),
        );
        let committed = self.node(&owner_id).known_committed_lsn;
        match self
            .node(&owner_id)
            .dedup
            .lookup(&op, fp, committed)
            .expect("invariant: dedup lookup ok")
        {
            OpDedupLookup::HitCompleted(outcome) => {
                self.record_journal(op_id, ts, key, value, ClientStatus::Acked);
                return Ok(outcome);
            }
            OpDedupLookup::HitInFlight { applied_lsn } => {
                return Err(format!("op {op_id} in-flight at LSN {applied_lsn}"));
            }
            OpDedupLookup::PayloadMismatch { .. } => return Err("payload mismatch".to_owned()),
            OpDedupLookup::WindowExpired { .. } => return Err("window expired".to_owned()),
            OpDedupLookup::Miss => {}
        }

        let (entry, outcome) = self.make_entry(&owner_id, op_id, ts, key, value);
        let lsn = entry.lsn;
        let mut ack = match &self.joint_new_spec {
            Some(new_spec) => WriteAckProgress::new_joint(
                JointQuorumSpec {
                    old_spec: self.active_spec.clone(),
                    new_spec: new_spec.clone(),
                },
                lsn,
            )
            .expect("invariant: valid joint spec"),
            None => WriteAckProgress::new(self.active_spec.clone(), lsn)
                .expect("invariant: valid active spec"),
        };
        self.node_mut(&owner_id).append_durable_and_apply(entry);
        ack.record_owner_local_durable(lsn);
        self.replicate_targets(&owner_id, owner_epoch, lsn, delayed, &mut ack);

        match ack.evaluate() {
            WriteDurabilityDecision::ConfirmedStrict => {
                self.node_mut(&owner_id).known_committed_lsn = lsn;
                for n in self.nodes.values_mut() {
                    if n.alive
                        && !n.partitioned
                        && n.durability_class.is_strict_data_eligible()
                        && n.durable_lsn >= lsn
                    {
                        n.known_committed_lsn = lsn;
                    }
                }
                let status = if drop_reply {
                    ClientStatus::Uncertain
                } else {
                    ClientStatus::Acked
                };
                self.record_journal(op_id, ts, key, value, status);
                if drop_reply {
                    Err("reply dropped after commit".to_owned())
                } else {
                    Ok(outcome)
                }
            }
            WriteDurabilityDecision::Impossible { reason } => {
                self.record_journal(op_id, ts, key, value, ClientStatus::Rejected);
                Err(reason)
            }
            WriteDurabilityDecision::Pending => {
                self.record_journal(op_id, ts, key, value, ClientStatus::Uncertain);
                Err("strict write pending".to_owned())
            }
        }
    }

    fn replicate_targets(
        &mut self,
        owner_id: &str,
        owner_epoch: u64,
        lsn: u64,
        delayed: &BTreeSet<&str>,
        ack: &mut WriteAckProgress,
    ) {
        let mut targets = BTreeSet::new();
        for spec in std::iter::once(&self.active_spec).chain(self.joint_new_spec.iter()) {
            for r in spec
                .local_replicas
                .iter()
                .chain(spec.remote_replicas.iter())
            {
                targets.insert(r.node_id.clone());
            }
        }
        for rep_id in targets {
            let (alive, part, class, epoch) = {
                let r = self.node(&rep_id);
                (r.alive, r.partitioned, r.durability_class, r.epoch)
            };
            if !alive || part {
                ack.record_replica_failure(&rep_id, "unreachable");
            } else if epoch > owner_epoch {
                ack.record_replica_failure(&rep_id, "fenced by higher epoch");
            } else if !delayed.contains(rep_id.as_str()) {
                if class.is_strict_data_eligible() {
                    self.stream_missing(owner_id, &rep_id, None);
                    let rep_lsn = self.node(&rep_id).durable_lsn;
                    ack.record_ack(&rep_id, class, rep_lsn);
                } else {
                    ack.record_ack(&rep_id, class, lsn);
                }
            }
        }
    }

    fn write_to_isolated_owner(
        &mut self,
        former_id: &str,
        old_spec: &StrictQuorumSpec,
        req_epoch: u64,
        op_id: &str,
        ts_ms: u64,
        key: &str,
        value: &str,
        append_local_tail: bool,
    ) -> Result<OpOutcomeSummary, String> {
        let local_epoch = self.node(former_id).epoch;
        if req_epoch != local_epoch {
            self.record_journal(op_id, ts_ms, key, value, ClientStatus::Rejected);
            return Err(format!("stale epoch {req_epoch} != {local_epoch}"));
        }
        let (entry, _) = self.make_entry(former_id, op_id, ts_ms, key, value);
        let lsn = entry.lsn;
        let mut ack =
            WriteAckProgress::new(old_spec.clone(), lsn).expect("invariant: valid old spec");
        if append_local_tail {
            self.node_mut(former_id).append_durable_and_apply(entry);
            ack.record_owner_local_durable(lsn);
        }
        let isolated = self.node(former_id).partitioned;
        for r in &old_spec.remote_replicas {
            let n = self.node(&r.node_id);
            if isolated || !n.alive || n.partitioned {
                ack.record_replica_failure(&r.node_id, "partitioned");
            } else if n.epoch > local_epoch {
                ack.record_replica_failure(&r.node_id, "fenced by higher epoch");
            }
        }
        assert!(
            matches!(ack.evaluate(), WriteDurabilityDecision::Impossible { .. }),
            "invariant: isolated/fenced former owner must never confirm stale write"
        );
        self.record_journal(op_id, ts_ms, key, value, ClientStatus::Rejected);
        Err(format!("fenced former owner {former_id} cannot confirm"))
    }

    fn kill_region(&mut self, region: &str) {
        self.removed.insert(region.to_owned());
        for n in self.nodes.values_mut().filter(|n| n.region == region) {
            n.alive = false;
            n.partitioned = true;
        }
    }

    fn partition_region(&mut self, region: &str) {
        self.removed.insert(region.to_owned());
        for n in self.nodes.values_mut().filter(|n| n.region == region) {
            n.partitioned = true;
        }
    }

    fn failover(&mut self) -> RegionalFailoverVerdict {
        let voters = self.voters_by_region();
        let verdict = evaluate_automatic_regional_failover(
            &self.config,
            self.range_id,
            self.active_epoch,
            &self.active_spec,
            self.joint_new_spec.as_ref(),
            &self.permitted,
            &voters,
            &self.removed,
            self,
        );
        match &verdict {
            Ok(RegionalFailoverDecision::PromoteAndResumeStrict { plan, .. }) => {
                self.apply_plan(plan);
                let base = self.joint_new_spec.as_ref().unwrap_or(&self.active_spec);
                let mut target_ids: BTreeSet<&str> = BTreeSet::from([base.owner_id.as_str()]);
                for r in base
                    .local_replicas
                    .iter()
                    .chain(base.remote_replicas.iter())
                {
                    target_ids.insert(r.node_id.as_str());
                }
                let surviving: Vec<ReplicaDescriptor> = self
                    .nodes
                    .values()
                    .filter(|n| {
                        target_ids.contains(n.node_id.as_str())
                            && n.alive
                            && !n.partitioned
                            && !self.removed.contains(&n.region)
                    })
                    .map(SimNode::descriptor)
                    .collect();
                self.active_spec =
                    build_post_failover_spec(base, &plan.epoch_seal.successor_node_id, &surviving)
                        .expect("invariant: valid post-failover strict spec");
                self.joint_new_spec = None;
                self.halted = false;
            }
            Ok(RegionalFailoverDecision::HaltStrictWrites {
                sealed_read_only_plan,
                ..
            }) => {
                if let Some(plan) = sealed_read_only_plan {
                    self.apply_plan(plan);
                }
                self.halted = true;
            }
            Ok(RegionalFailoverDecision::RetainOwnerAndContinueStrict { .. }) | Err(_) => {}
        }
        verdict
    }

    fn apply_plan(&mut self, plan: &ManualRecoveryPlan) {
        if let Some(tc) = &plan.tail_copy_needed {
            self.stream_missing(&tc.from_node_id, &tc.to_node_id, Some(tc.through_lsn));
        }
        let (new_epoch, sealed_lsn) = (plan.epoch_seal.new_epoch, plan.epoch_seal.sealed_lsn);
        for pid in &plan.epoch_seal.participating_nodes {
            let p = self.node_mut(pid);
            p.epoch = new_epoch;
            if p.durable_lsn >= sealed_lsn {
                p.known_committed_lsn = sealed_lsn;
            }
        }
        let succ = self.node_mut(&plan.epoch_seal.successor_node_id);
        succ.epoch = new_epoch;
        succ.known_committed_lsn = sealed_lsn;
        self.active_epoch = new_epoch;
    }

    fn rejoin_region(
        &mut self,
        region: &str,
        mode: ReturningDiskMode,
    ) -> Vec<ReturningOwnerRejoinPlan> {
        let owner_id = self.active_spec.owner_id.clone();
        let active = {
            let a = self.node(&owner_id);
            ActiveSuccessorState {
                node_id: a.node_id.clone(),
                region: a.region.clone(),
                current_epoch: a.epoch,
                current_lsn: a.durable_lsn,
                tail_hash_blake3: a.tail_hash(),
            }
        };
        let region_ids: Vec<String> = self
            .nodes
            .values()
            .filter(|n| n.region == region)
            .map(|n| n.node_id.clone())
            .collect();
        let mut plans = Vec::new();
        for id in &region_ids {
            if mode == ReturningDiskMode::BlankDisk {
                self.node_mut(id).wipe_blank();
            }
            let n = self.node_mut(id);
            n.alive = true;
            n.partitioned = false;

            let returning = {
                let r = self.node(id);
                let a = self.node(&owner_id);
                ReturningOwnerState {
                    node_id: r.node_id.clone(),
                    region: r.region.clone(),
                    old_epoch: r.epoch,
                    disk_mode: mode,
                    local_lsn: r.durable_lsn,
                    tail_hash_blake3: r.tail_hash(),
                    prefix_matches_active_history: r.durable_lsn <= a.durable_lsn
                        && a.hash_at_lsn(r.durable_lsn) == Some(r.tail_hash()),
                }
            };
            let plan = evaluate_returning_owner_rejoin(&self.config, &returning, &active)
                .expect("invariant: valid rejoin plan");
            match &plan.sync_action {
                ReturningReplicaSyncAction::ReseedSnapshot { from_node_id, .. } => {
                    let donor = self.node(from_node_id).clone();
                    self.node_mut(id).install_snapshot_from(&donor);
                }
                ReturningReplicaSyncAction::CatchUpWal {
                    from_node_id,
                    through_lsn,
                    ..
                } => {
                    self.stream_missing(from_node_id, id, Some(*through_lsn));
                    let committed = self.node(&owner_id).known_committed_lsn;
                    let rep = self.node_mut(id);
                    rep.epoch = plan.adopted_epoch;
                    rep.known_committed_lsn = committed;
                }
                ReturningReplicaSyncAction::VerifyParityOnly { .. } => {
                    let committed = self.node(&owner_id).known_committed_lsn;
                    let rep = self.node_mut(id);
                    rep.epoch = plan.adopted_epoch;
                    rep.known_committed_lsn = committed;
                }
            }
            let (rep, act) = (self.node(id), self.node(&owner_id));
            verify_rejoined_replica_parity(
                rep.epoch,
                rep.durable_lsn,
                rep.tail_hash(),
                true,
                rep.dedup.dedup_floor_ts_ms(),
                act.epoch,
                act.durable_lsn,
                act.tail_hash(),
                act.dedup.dedup_floor_ts_ms(),
            )
            .expect("invariant: rejoined replica passes parity before quorum admission");
            plans.push(plan);
        }
        self.removed.remove(region);
        let live: Vec<ReplicaDescriptor> = self
            .nodes
            .values()
            .filter(|n| n.alive && !n.partitioned)
            .map(SimNode::descriptor)
            .collect();
        self.active_spec = build_post_failover_spec(&self.active_spec, &owner_id, &live)
            .expect("invariant: verified rejoined replica rejoins strict spec");
        self.halted = false;
        plans
    }

    fn record_journal(
        &mut self,
        op_id: &str,
        ts_ms: u64,
        key: &str,
        value: &str,
        status: ClientStatus,
    ) {
        if let Some(existing) = self.journal.iter_mut().find(|e| e.op_id == op_id) {
            if status == ClientStatus::Acked {
                existing.status = ClientStatus::Acked;
            }
            return;
        }
        self.journal.push(JournalEntry {
            op_id: op_id.to_owned(),
            ts_ms,
            key: key.to_owned(),
            value: value.to_owned(),
            status,
        });
    }

    fn converge_and_assert_parity(&mut self) {
        let owner_id = self.active_spec.owner_id.clone();
        let (epoch, committed) = {
            let o = self.node(&owner_id);
            (o.epoch, o.known_committed_lsn)
        };
        let peer_ids: Vec<String> = self
            .nodes
            .values()
            .filter(|n| {
                n.node_id != owner_id
                    && n.alive
                    && !n.partitioned
                    && n.durability_class.is_strict_data_eligible()
            })
            .map(|n| n.node_id.clone())
            .collect();
        for id in peer_ids {
            self.stream_missing(&owner_id, &id, None);
            let rep = self.node_mut(&id);
            rep.epoch = epoch;
            rep.known_committed_lsn = committed;
        }

        let owner = self.node(&owner_id);
        let mut expected_kv = BTreeMap::new();
        let mut rejected_only = BTreeSet::new();
        for entry in &self.journal {
            match entry.status {
                ClientStatus::Acked => {
                    expected_kv.insert(entry.key.clone(), entry.value.clone());
                    rejected_only.remove(&entry.key);
                    let op = OperationId::new(&entry.op_id, entry.ts_ms).expect("invariant: op");
                    let fp = compute_request_fingerprint(
                        &self.collection,
                        self.range_id,
                        &Self::payload(&entry.key, &entry.value),
                    );
                    let hit = owner
                        .dedup
                        .lookup(&op, fp, owner.known_committed_lsn)
                        .expect("invariant: dedup lookup");
                    assert!(matches!(hit, OpDedupLookup::HitCompleted(_)));
                }
                ClientStatus::Rejected => {
                    if !expected_kv.contains_key(&entry.key) {
                        rejected_only.insert(entry.key.clone());
                    }
                }
                ClientStatus::Uncertain => {}
            }
        }
        let mut unique_ops = BTreeSet::new();
        for rec in &owner.wal {
            let op = decode_record(&rec.encoded_op_dedup).expect("invariant: dedup");
            assert!(unique_ops.insert(op.operation_id.client_op_id));
        }
        for (k, v) in &expected_kv {
            assert_eq!(
                owner.kv.get(k),
                Some(v),
                "invariant: key {k:?} value mismatch"
            );
        }
        for k in &rejected_only {
            assert!(
                !owner.kv.contains_key(k),
                "invariant: rejected key {k:?} present"
            );
        }
        for n in self.nodes.values() {
            if !n.alive || n.partitioned || !n.durability_class.is_strict_data_eligible() {
                continue;
            }
            assert_eq!(n.epoch, self.active_epoch);
            assert_eq!(n.durable_lsn, owner.durable_lsn);
            assert_eq!(n.tail_hash(), owner.tail_hash());
            assert_eq!(n.kv, owner.kv);
            assert_eq!(n.dedup.entries(), owner.dedup.entries());
        }
    }
}

impl RecoveryProbeClient for MultiRegionFailoverSim {
    fn probe_replica(&self, node_id: &str, _range_id: u64) -> Result<ReplicaCursorProbe, String> {
        let n = self
            .nodes
            .get(node_id)
            .ok_or_else(|| format!("unknown node {node_id}"))?;
        if !n.alive || n.partitioned {
            return Err(format!("node {node_id} unreachable"));
        }
        Ok(n.probe())
    }
}

#[test]
fn regional_failover_config_opt_in_guard_and_supervisor_quorum_gates() {
    let cfg = RegionalFailoverConfig::default();
    assert!(!cfg.automatic_regional_failover_enabled);
    assert!(!cfg.allow_auto_failback_on_return);
    assert!(cfg.require_surviving_strict_post_loss_capacity);

    let mut sim = MultiRegionFailoverSim::three_region();
    sim.config = cfg;
    sim.kill_region("region-a");
    let disabled = sim
        .failover()
        .expect_err("invariant: default config blocks auto failover");
    assert_eq!(disabled, FailoverBlocked::DisabledByConfig);
    assert!(!disabled.to_string().is_empty());

    sim.config = RegionalFailoverConfig::enabled_for_qualification();
    sim.permitted = rset(&["region-a"]);
    let no_perm = sim
        .failover()
        .expect_err("invariant: unpermitted surviving regions fail closed");
    assert_eq!(
        no_perm,
        FailoverBlocked::NoPermittedSuccessor {
            permitted_owner_regions: rset(&["region-a"]),
            surviving_candidate_regions: rset(&["region-b", "region-c"]),
        }
    );
    assert!(!no_perm.to_string().is_empty());
    sim.permitted = rset(&["region-a", "region-b", "region-c"]);

    sim.kill_region("region-b");
    let no_quorum = sim
        .failover()
        .expect_err("invariant: 1/3 surviving voters has no quorum");
    assert_eq!(
        no_quorum,
        FailoverBlocked::NoSupervisorQuorum {
            total_voters: 3,
            surviving_voters: 1,
            required_quorum: 2,
            surviving_electable_non_witness_voters: 1,
        }
    );
    assert!(!no_quorum.to_string().is_empty());

    let witness_only = BTreeMap::from([
        ("region-a".to_owned(), vec![("a1".to_owned(), false)]),
        ("region-w1".to_owned(), vec![("w1".to_owned(), true)]),
        ("region-w2".to_owned(), vec![("w2".to_owned(), true)]),
    ]);
    let removed = rset(&["region-a"]);
    assert_eq!(
        evaluate_automatic_regional_failover(
            &RegionalFailoverConfig::enabled_for_qualification(),
            1,
            1,
            &sim.active_spec,
            None,
            &sim.permitted,
            &witness_only,
            &removed,
            &sim,
        ),
        Err(FailoverBlocked::NoSupervisorQuorum {
            total_voters: 3,
            surviving_voters: 2,
            required_quorum: 2,
            surviving_electable_non_witness_voters: 0,
        })
    );

    let dup_voters = BTreeMap::from([
        ("region-a".to_owned(), vec![("v1".to_owned(), false)]),
        ("region-b".to_owned(), vec![("v1".to_owned(), false)]),
    ]);
    assert!(matches!(
        evaluate_automatic_regional_failover(
            &RegionalFailoverConfig::enabled_for_qualification(),
            1,
            1,
            &sim.active_spec,
            None,
            &sim.permitted,
            &dup_voters,
            &removed,
            &sim,
        ),
        Err(FailoverBlocked::InvalidSupervisorVoters { .. })
    ));
}

#[test]
fn regional_failover_three_region_survives_killing_each_region_in_turn() {
    let mut sim = MultiRegionFailoverSim::three_region();
    let no_delay = BTreeSet::new();

    sim.write_ok("op-a1", "acct:1", "100", &[]);
    sim.write_ok("op-a2", "acct:2", "200", &["c1"]);

    // Turn 1: Kill region-a -> promote b1 (epoch 2), resume strict writes under same guarantee.
    sim.kill_region("region-a");
    match sim
        .failover()
        .expect("invariant: 3-region survives killing A")
    {
        RegionalFailoverDecision::PromoteAndResumeStrict {
            plan,
            new_spec_regions,
            fenced_old_epoch,
        } => {
            assert_eq!(fenced_old_epoch, 1);
            assert_eq!(plan.epoch_seal.new_epoch, 2);
            assert_eq!(plan.epoch_seal.sealed_lsn, 2);
            assert_eq!(plan.epoch_seal.successor_node_id, "b1");
            assert_eq!(new_spec_regions, rset(&["region-b", "region-c"]));
        }
        other => panic!("expected PromoteAndResumeStrict, got {other:?}"),
    }
    assert_eq!(sim.active_spec.remote_write_regions_min, 1);
    sim.write_ok("op-b1", "acct:3", "300", &[]);

    // Rejoin A (OriginalDisk) -> catches up, remains replica.
    let rejoin_a = sim.rejoin_region("region-a", ReturningDiskMode::OriginalDisk);
    assert!(rejoin_a[0].stale_epoch_fenced);
    assert_eq!(
        rejoin_a[0].authority_action,
        ReturnAuthorityAction::RemainReplica
    );
    assert_eq!(sim.active_spec.owner_id, "b1");

    // Turn 2: Delay a1 on op-b2 so c1 leads, kill region-b -> promote c1 (epoch 3).
    sim.write_ok("op-b2", "acct:4", "400", &["a1"]);
    sim.kill_region("region-b");
    assert!(matches!(
        sim.failover()
            .expect("invariant: 3-region survives killing B"),
        RegionalFailoverDecision::PromoteAndResumeStrict {
            fenced_old_epoch: 2,
            ..
        }
    ));
    assert_eq!(sim.active_spec.owner_region, "region-c");
    sim.write_ok("op-c1", "acct:5", "500", &[]);
    let rejoin_b = sim.rejoin_region("region-b", ReturningDiskMode::BlankDisk);
    assert_eq!(
        rejoin_b[0].authority_action,
        ReturnAuthorityAction::RemainReplica
    );

    // Turn 3: Delay b1 on op-c2 so a1 leads, kill region-c -> promote a1 (epoch 4).
    sim.write_ok("op-c2", "acct:6", "600", &["b1"]);
    sim.kill_region("region-c");
    assert!(matches!(
        sim.failover()
            .expect("invariant: 3-region survives killing C"),
        RegionalFailoverDecision::PromoteAndResumeStrict {
            fenced_old_epoch: 3,
            ..
        }
    ));
    assert_eq!(sim.active_spec.owner_region, "region-a");
    sim.write_ok("op-a3", "acct:7", "700", &[]);
    sim.rejoin_region("region-c", ReturningDiskMode::BlankDisk);

    // Op-ID retry resolves via HitCompleted without duplicate execution.
    let retry_ts = sim.journal[0].ts_ms;
    let retry = sim
        .write_strict("op-a1", Some(retry_ts), "acct:1", "100", &no_delay, false)
        .expect("invariant: op-a1 retry deduplicated");
    assert_eq!(retry.applied_lsn, 1);

    sim.converge_and_assert_parity();
    assert_eq!(sim.node("a1").wal.len(), 7);
    assert_eq!(sim.node("b1").wal.len(), 7);
    assert_eq!(sim.node("c1").wal.len(), 7);
}

#[test]
fn regional_failover_two_region_plus_witness_halts_strict_writes_on_region_kill() {
    let no_delay = BTreeSet::new();

    // Case A: Kill remote region B while owner A + witness W keep Supervisor quorum alive.
    let mut sim_remote = MultiRegionFailoverSim::two_region_plus_witness();
    sim_remote.write_ok("op-1", "bal:1", "50", &[]);
    sim_remote.kill_region("region-b");
    let halt_remote = sim_remote
        .failover()
        .expect("invariant: supervisor quorum holds with A+W");
    assert_eq!(
        halt_remote,
        RegionalFailoverDecision::HaltStrictWrites {
            reason: StrictWriteHaltReason::InsufficientSurvivingDataRegions {
                required_data_regions: 2,
                surviving_data_regions: rset(&["region-a"]),
            },
            sealed_read_only_plan: None,
        }
    );
    if let RegionalFailoverDecision::HaltStrictWrites { reason, .. } = halt_remote {
        assert!(!reason.to_string().is_empty());
    }
    assert!(sim_remote.halted);
    assert!(sim_remote
        .write_strict("op-2", None, "bal:2", "999", &no_delay, false)
        .is_err());
    assert!(!sim_remote.node("a1").kv.contains_key("bal:2"));

    // Case B: Kill owner region A while B + witness W survive -> seal B read-only, halt!
    let mut sim_owner = MultiRegionFailoverSim::two_region_plus_witness();
    sim_owner.write_ok("op-10", "bal:10", "75", &[]);
    sim_owner.kill_region("region-a");
    match sim_owner
        .failover()
        .expect("invariant: supervisor quorum holds with B+W")
    {
        RegionalFailoverDecision::HaltStrictWrites {
            reason:
                StrictWriteHaltReason::InsufficientSurvivingDataRegions {
                    required_data_regions: 2,
                    surviving_data_regions,
                },
            sealed_read_only_plan: Some(plan),
        } => {
            assert_eq!(surviving_data_regions, rset(&["region-b"]));
            assert_eq!(plan.epoch_seal.new_epoch, 2);
            assert_eq!(plan.epoch_seal.sealed_lsn, 1);
            assert_eq!(plan.epoch_seal.successor_node_id, "b1");
        }
        other => panic!("expected HaltStrictWrites with sealed plan, got {other:?}"),
    }
    assert!(sim_owner.halted);
    let surviving = [
        sim_owner.node("b1").descriptor(),
        sim_owner.node("w1").descriptor(),
    ];
    assert!(build_post_failover_spec(&sim_owner.active_spec, "b1", &surviving).is_err());
}

#[test]
fn regional_failover_blocks_stale_candidate_and_fences_isolated_former_owner() {
    let mut sim = MultiRegionFailoverSim::three_region();
    let old_spec = sim.active_spec.clone();
    let no_delay = BTreeSet::new();

    sim.write_ok("op-41", "k:41", "v41", &[]);
    let op42_ts = 150_000u64;
    let delay_c1 = BTreeSet::from(["c1"]);
    assert!(sim
        .write_strict("op-42", Some(op42_ts), "k:42", "v42", &delay_c1, true)
        .is_err());
    assert_eq!(sim.node("b1").durable_lsn, 2);
    assert_eq!(sim.node("c1").durable_lsn, 1);

    // Partition region-a and hide b1: stale candidate C (LSN 1) MUST be blocked!
    sim.partition_region("region-a");
    sim.permitted = rset(&["region-c"]);
    sim.node_mut("b1").partitioned = true;
    assert_eq!(
        sim.failover(),
        Err(FailoverBlocked::RecoveryRejected(
            ManualRecoveryRejection::RecoveryQuorumNotMet {
                required: 2,
                reachable_eligible: 1,
                missing_nodes: vec!["b1".to_owned()],
            }
        ))
    );

    // Restore b1: C promotes ONLY by discovering LSN 2 from B and copying tail (1..=2].
    sim.node_mut("b1").partitioned = false;
    match sim
        .failover()
        .expect("invariant: failover copies 42 from B to C")
    {
        RegionalFailoverDecision::PromoteAndResumeStrict { plan, .. } => {
            assert_eq!(plan.epoch_seal.new_epoch, 2);
            assert_eq!(plan.epoch_seal.sealed_lsn, 2);
            assert_eq!(plan.epoch_seal.source_node_id, "b1");
            assert_eq!(plan.epoch_seal.successor_node_id, "c1");
            assert_eq!(
                plan.tail_copy_needed,
                Some(TailCopyDirective {
                    from_node_id: "b1".to_owned(),
                    to_node_id: "c1".to_owned(),
                    after_lsn: 1,
                    through_lsn: 2,
                })
            );
        }
        other => panic!("expected PromoteAndResumeStrict, got {other:?}"),
    }

    // Isolated former owner a1 rejects both pre-change in-flight and post-change writes.
    assert!(sim
        .write_to_isolated_owner(
            "a1",
            &old_spec,
            1,
            "op-inflight",
            150_500,
            "k:inflight",
            "v-inflight",
            true,
        )
        .is_err());
    assert!(sim
        .write_to_isolated_owner("a1", &old_spec, 2, "op-post", 150_600, "k:stale2", "bad2", false,)
        .is_err());
    assert!(check_owner_write_epoch_fence(1, 1, 2).is_err());

    // Redirected retries against active c1 (epoch 2): op-42 deduplicated, op-inflight once!
    let r42 = sim
        .write_strict("op-42", Some(op42_ts), "k:42", "v42", &no_delay, false)
        .expect("invariant: op-42 resolves via dedup");
    assert_eq!(r42.applied_lsn, 2);
    let ts_inf = Some(150_500);
    let once = sim
        .write_strict(
            "op-inflight",
            ts_inf,
            "k:inflight",
            "v-inflight",
            &no_delay,
            false,
        )
        .expect("invariant: redirected op-inflight executes once");
    assert_eq!(once.applied_lsn, 3);
    let dup = sim
        .write_strict(
            "op-inflight",
            ts_inf,
            "k:inflight",
            "v-inflight",
            &no_delay,
            false,
        )
        .expect("invariant: second op-inflight retry deduplicated");
    assert_eq!(dup.applied_lsn, 3);
    assert!(sim
        .write_strict(
            "op-inflight",
            ts_inf,
            "k:inflight",
            "tampered",
            &no_delay,
            false
        )
        .is_err());

    // Isolated a1 returning with uncommitted epoch-1 local tail triggers ReseedSnapshot!
    let rejoin_a = sim.rejoin_region("region-a", ReturningDiskMode::OriginalDisk);
    assert!(matches!(
        rejoin_a[0].sync_action,
        ReturningReplicaSyncAction::ReseedSnapshot {
            reason: ReseedReason::DivergedTailHash,
            ..
        }
    ));
    sim.converge_and_assert_parity();
}

#[test]
fn regional_failover_preserves_quorum_intersection_across_membership_change_crash() {
    let mut sim = MultiRegionFailoverSim::four_region_joint();
    sim.write_ok("op-j1", "ord:1", "paid", &[]);
    sim.write_ok("op-j2", "ord:2", "shipped", &["c1"]);
    sim.kill_region("region-a");

    // Missing d1 breaks new_spec recovery quorum -> fail closed.
    sim.node_mut("d1").partitioned = true;
    assert_eq!(
        sim.failover(),
        Err(FailoverBlocked::RecoveryRejected(
            ManualRecoveryRejection::RecoveryQuorumNotMet {
                required: 2,
                reachable_eligible: 1,
                missing_nodes: vec!["d1".to_owned()],
            }
        ))
    );

    // Missing b1 breaks old_spec recovery quorum -> fail closed.
    sim.node_mut("d1").partitioned = false;
    sim.node_mut("b1").partitioned = true;
    assert_eq!(
        sim.failover(),
        Err(FailoverBlocked::RecoveryRejected(
            ManualRecoveryRejection::RecoveryQuorumNotMet {
                required: 2,
                reachable_eligible: 1,
                missing_nodes: vec!["b1".to_owned()],
            }
        ))
    );

    // Both quorums reachable: promote lagging c1 across joint intersection.
    sim.node_mut("b1").partitioned = false;
    sim.permitted = rset(&["region-c"]);
    match sim
        .failover()
        .expect("invariant: joint recovery intersects old and new specs")
    {
        RegionalFailoverDecision::PromoteAndResumeStrict {
            plan,
            new_spec_regions,
            fenced_old_epoch,
        } => {
            assert_eq!(fenced_old_epoch, 1);
            assert_eq!(plan.epoch_seal.new_epoch, 2);
            assert_eq!(plan.epoch_seal.sealed_lsn, 2);
            assert_eq!(plan.epoch_seal.successor_node_id, "c1");
            assert_eq!(plan.evidence.old_quorum_reached, 2);
            assert_eq!(plan.evidence.joint_new_quorum_reached, Some(2));
            assert!(plan.tail_copy_needed.is_some());
            assert_eq!(new_spec_regions, rset(&["region-c", "region-d"]));
        }
        other => panic!("expected PromoteAndResumeStrict, got {other:?}"),
    }
    sim.write_ok("op-j3", "ord:3", "delivered", &[]);
    assert_eq!(
        sim.node("c1").kv.get("ord:2").map(String::as_str),
        Some("shipped")
    );
    assert_eq!(
        sim.node("d1").kv.get("ord:3").map(String::as_str),
        Some("delivered")
    );
}

#[test]
fn regional_failover_returning_owner_rejoins_as_verified_replica_never_auto_failback() {
    let mut sim = MultiRegionFailoverSim::three_region();
    sim.write_ok("op-1", "k:1", "v1", &[]);
    sim.kill_region("region-a");
    sim.failover().expect("invariant: b1 promotes at epoch 2");
    assert_eq!(sim.active_spec.owner_id, "b1");
    sim.write_ok("op-2", "k:2", "v2", &[]);
    sim.write_ok("op-3", "k:3", "v3", &[]);

    // OriginalDisk rejoin: CatchUpWal (1..=3], fenced, verified, NEVER steals authority.
    let orig = sim.rejoin_region("region-a", ReturningDiskMode::OriginalDisk);
    assert!(orig[0].stale_epoch_fenced);
    assert!(orig[0].require_parity_verification_before_quorum);
    assert!(!orig[0].counts_toward_strict_quorum_immediately);
    assert_eq!(
        orig[0].sync_action,
        ReturningReplicaSyncAction::CatchUpWal {
            from_node_id: "b1".to_owned(),
            after_lsn: 1,
            through_lsn: 3,
        }
    );
    assert_eq!(
        orig[0].authority_action,
        ReturnAuthorityAction::RemainReplica
    );
    assert_eq!(sim.active_spec.owner_id, "b1");

    // Kill B -> successor promotes at epoch 3 -> rejoin B with BlankDisk!
    sim.kill_region("region-b");
    sim.failover()
        .expect("invariant: successor promotes at epoch 3");
    let owner_e3 = sim.active_spec.owner_id.clone();
    sim.write_ok("op-4", "k:4", "v4", &[]);

    let blank = sim.rejoin_region("region-b", ReturningDiskMode::BlankDisk);
    assert!(blank[0].stale_epoch_fenced);
    assert_eq!(
        blank[0].sync_action,
        ReturningReplicaSyncAction::ReseedSnapshot {
            from_node_id: owner_e3.clone(),
            target_lsn: 4,
            target_tail_hash_blake3: sim.node(&owner_e3).tail_hash(),
            reason: ReseedReason::BlankDisk,
        }
    );
    assert_eq!(
        blank[0].authority_action,
        ReturnAuthorityAction::RemainReplica
    );
    assert_eq!(sim.active_spec.owner_id, owner_e3);

    // Negative controls: ahead uncommitted tail, equal epoch, non-zero blank LSN, hash drift.
    let active = ActiveSuccessorState {
        node_id: "c1".to_owned(),
        region: "region-c".to_owned(),
        current_epoch: 3,
        current_lsn: 4,
        tail_hash_blake3: sim.node("c1").tail_hash(),
    };
    let ahead = ReturningOwnerState {
        node_id: "a1".to_owned(),
        region: "region-a".to_owned(),
        old_epoch: 2,
        disk_mode: ReturningDiskMode::OriginalDisk,
        local_lsn: 5,
        tail_hash_blake3: [0xBB; 32],
        prefix_matches_active_history: false,
    };
    let ahead_plan = evaluate_returning_owner_rejoin(&sim.config, &ahead, &active)
        .expect("invariant: ahead tail plans reseed");
    assert!(matches!(
        ahead_plan.sync_action,
        ReturningReplicaSyncAction::ReseedSnapshot {
            reason: ReseedReason::UncommittedTailAheadOfSuccessor,
            ..
        }
    ));
    let mut bad_epoch = ahead.clone();
    bad_epoch.old_epoch = 3;
    let epoch_err = evaluate_returning_owner_rejoin(&sim.config, &bad_epoch, &active)
        .expect_err("invariant: equal epoch rejected");
    assert!(!epoch_err.to_string().is_empty());
    let mut bad_blank = ahead;
    bad_blank.disk_mode = ReturningDiskMode::BlankDisk;
    let blank_err = evaluate_returning_owner_rejoin(&sim.config, &bad_blank, &active)
        .expect_err("invariant: blank disk with non-zero LSN rejected");
    assert!(!blank_err.to_string().is_empty());
    assert!(verify_rejoined_replica_parity(
        3,
        4,
        [0xAA; 32],
        true,
        0,
        3,
        4,
        active.tail_hash_blake3,
        0,
    )
    .is_err());

    sim.converge_and_assert_parity();
}

#[test]
fn seeded_multi_region_fault_matrix_zero_acknowledged_loss_and_exact_parity() {
    for seed in [0x0089_0001u64, 0x0089_0002u64, 0x0089_0003u64] {
        let mut rng = SeededRng(seed);
        let mut sim = MultiRegionFailoverSim::three_region();
        let mut op_seq = 0u64;
        let mut dropped_ops: Vec<(String, u64, String, String)> = Vec::new();

        for round in 0u64..6u64 {
            for step in 0u64..3u64 {
                op_seq += 1;
                let op_id = format!("seed-{seed:x}-op-{op_seq}");
                let key = format!("k:{}", (round * 3 + step) % 5);
                let val = format!("v:{seed:x}:{op_seq}");
                let drop_reply = rng.next_index(3) == 0;
                let remotes: Vec<String> = sim
                    .active_spec
                    .remote_replicas
                    .iter()
                    .map(|r| r.node_id.clone())
                    .collect();
                let delayed_node = if remotes.len() >= 2 && rng.next_index(2) == 0 {
                    Some(remotes[rng.next_index(remotes.len())].clone())
                } else {
                    None
                };
                let mut delayed = BTreeSet::new();
                if let Some(ref node_id) = delayed_node {
                    delayed.insert(node_id.as_str());
                }
                let ts = 500_000 + op_seq * 10;
                let res = sim.write_strict(&op_id, Some(ts), &key, &val, &delayed, drop_reply);
                if drop_reply {
                    assert!(res.is_err());
                    dropped_ops.push((op_id, ts, key, val));
                } else {
                    assert!(res.is_ok());
                }
            }

            let killed = sim.active_spec.owner_region.clone();
            let pre_epoch = sim.active_epoch;
            sim.kill_region(&killed);
            assert!(matches!(
                sim.failover()
                    .expect("invariant: 3-region failover succeeds"),
                RegionalFailoverDecision::PromoteAndResumeStrict {
                    fenced_old_epoch,
                    ..
                } if fenced_old_epoch == pre_epoch
            ));
            assert_eq!(sim.active_epoch, pre_epoch + 1);

            let no_delay = BTreeSet::new();
            for (op_id, ts, key, val) in dropped_ops.drain(..) {
                sim.write_strict(&op_id, Some(ts), &key, &val, &no_delay, false)
                    .expect("invariant: dropped-reply retry resolves via op-ID");
            }

            let mode = if rng.next_index(2) == 0 {
                ReturningDiskMode::OriginalDisk
            } else {
                ReturningDiskMode::BlankDisk
            };
            let plans = sim.rejoin_region(&killed, mode);
            assert!(plans[0].stale_epoch_fenced);
            assert_eq!(
                plans[0].authority_action,
                ReturnAuthorityAction::RemainReplica
            );
        }

        sim.converge_and_assert_parity();
    }
}
