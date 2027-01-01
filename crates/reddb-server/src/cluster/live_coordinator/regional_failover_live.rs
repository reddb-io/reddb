use super::*;

impl LiveClusterCoordinator {
    pub fn regional_failover_config(
        &self,
    ) -> crate::cluster::regional_failover::RegionalFailoverConfig {
        *self.regional_failover_cfg.read()
    }
    pub fn set_regional_failover_config(
        &self,
        cfg: crate::cluster::regional_failover::RegionalFailoverConfig,
    ) {
        *self.regional_failover_cfg.write() = cfg;
    }
    pub fn configure_regional_strict_range(
        &self,
        collection: &str,
        range_id: u64,
        spec: crate::cluster::strict_durability::StrictQuorumSpec,
    ) {
        self.regional_strict_ranges
            .write()
            .insert((collection.to_string(), range_id), spec);
    }
    pub fn regional_strict_spec(
        &self,
        collection: &str,
        range_id: u64,
    ) -> Option<crate::cluster::strict_durability::StrictQuorumSpec> {
        self.regional_strict_ranges
            .read()
            .get(&(collection.to_string(), range_id))
            .cloned()
    }
    pub fn regional_halt_reason(
        &self,
        collection: &str,
        range_id: u64,
    ) -> Option<crate::cluster::regional_failover::StrictWriteHaltReason> {
        self.regional_halts
            .read()
            .get(&(collection.to_string(), range_id))
            .cloned()
    }
    pub fn clear_regional_halt(
        &self,
        collection: &str,
        range_id: u64,
    ) -> Option<crate::cluster::regional_failover::StrictWriteHaltReason> {
        self.regional_halts
            .write()
            .remove(&(collection.to_string(), range_id))
    }
    pub fn check_regional_strict_write_capacity(&self) {
        use crate::cluster::regional_failover::{
            StrictWriteHaltReason, MIN_SURVIVING_STRICT_DATA_REGIONS,
        };
        if !self
            .regional_failover_cfg
            .read()
            .require_surviving_strict_post_loss_capacity
        {
            return;
        }
        let entries: Vec<(
            (String, u64),
            crate::cluster::strict_durability::StrictQuorumSpec,
        )> = self
            .regional_strict_ranges
            .read()
            .iter()
            .map(|(key, spec)| (key.clone(), spec.clone()))
            .collect();
        if entries.is_empty() {
            return;
        }
        let live_peers = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        for ((collection, range_id), spec) in entries {
            let required_data_regions = 1usize
                .saturating_add(spec.remote_write_regions_min)
                .max(MIN_SURVIVING_STRICT_DATA_REGIONS);
            let mut surviving_data_regions = BTreeSet::new();
            let owner_reachable = !self.is_peer_witness(&spec.owner_id)
                && (spec.owner_id == self.config.node_id || live_peers.contains(&spec.owner_id));
            if owner_reachable {
                surviving_data_regions.insert(spec.owner_region.clone());
            }
            for replica in spec
                .eligible_local_replicas()
                .into_iter()
                .chain(spec.eligible_remote_replicas())
            {
                if self.is_peer_witness(&replica.node_id) {
                    continue;
                }
                if replica.node_id == self.config.node_id || live_peers.contains(&replica.node_id) {
                    surviving_data_regions.insert(replica.region.clone());
                }
            }
            if surviving_data_regions.len() < required_data_regions {
                let reason = StrictWriteHaltReason::InsufficientSurvivingDataRegions {
                    required_data_regions,
                    surviving_data_regions,
                };
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %collection,
                    range_id,
                    reason = %reason,
                    "halting regional strict writes due to insufficient surviving data regions"
                );
                self.regional_halts
                    .write()
                    .insert((collection, range_id), reason);
            }
        }
    }
    pub(super) fn member_region(&self, node_id: &str) -> Option<String> {
        if let Some(region) = self.failure_domains.read().domain_value(
            node_id,
            crate::cluster::failure_domain::FAILURE_DOMAIN_KEY_REGION,
        ) {
            return Some(region.to_owned());
        }
        if let Some(region) = self
            .peers
            .read()
            .get(node_id)
            .and_then(|peer| peer.region().map(str::to_owned))
        {
            return Some(region);
        }
        self.config
            .peers
            .iter()
            .find(|peer| peer.node_id == node_id)
            .and_then(|peer| peer.region().map(str::to_owned))
    }
    pub(super) fn probe_reply_to_cursor_probe(
        &self,
        expected_node_id: &str,
        expected_region: &str,
        reply: ClusterRangeCursorProbeReply,
    ) -> Result<crate::cluster::manual_recovery::ReplicaCursorProbe, String> {
        if !reply.ok {
            return Err(if reply.error.is_empty() {
                format!("probe_range_cursor failed on `{expected_node_id}`")
            } else {
                reply.error
            });
        }
        let durability_class = parse_replica_durability_class(&reply.durability_class)?;
        let tail_hash_blake3 = if reply.tail_hash_blake3.is_empty() {
            [0u8; 32]
        } else {
            <[u8; 32]>::try_from(reply.tail_hash_blake3.as_slice()).map_err(|_| {
                format!(
                    "invalid tail_hash_blake3 length {} from `{}`",
                    reply.tail_hash_blake3.len(),
                    reply.node_id
                )
            })?
        };
        let region = if !reply.region.is_empty() {
            reply.region
        } else {
            self.member_region(expected_node_id)
                .unwrap_or_else(|| expected_region.to_owned())
        };
        Ok(crate::cluster::manual_recovery::ReplicaCursorProbe {
            node_id: reply.node_id,
            region,
            durability_class,
            epoch: reply.epoch,
            term: reply.term,
            durable_lsn: reply.durable_lsn,
            applied_lsn: reply.applied_lsn,
            known_committed_lsn: reply.known_committed_lsn,
            tail_hash_blake3,
            gap_free: reply.gap_free,
        })
    }
    pub(super) async fn probe_regional_range_replicas(
        &self,
        collection: &str,
        range_id: u64,
        expected_epoch: u64,
        spec: &crate::cluster::strict_durability::StrictQuorumSpec,
        dead_node_id: &str,
    ) -> BTreeMap<String, Result<crate::cluster::manual_recovery::ReplicaCursorProbe, String>> {
        let mut targets: BTreeMap<String, String> = BTreeMap::new();
        targets.insert(spec.owner_id.clone(), spec.owner_region.clone());
        for replica in spec
            .local_replicas
            .iter()
            .chain(spec.remote_replicas.iter())
        {
            if replica.durability_class
                == crate::cluster::strict_durability::ReplicaDurabilityClass::Witness
                || self.is_peer_witness(&replica.node_id)
            {
                continue;
            }
            targets
                .entry(replica.node_id.clone())
                .or_insert_with(|| replica.region.clone());
        }
        let mut probes = BTreeMap::new();
        let mut join_set = JoinSet::new();
        for (target_id, expected_region) in targets {
            if target_id == dead_node_id {
                probes.insert(
                    target_id,
                    Err(format!("member `{dead_node_id}` is unreachable")),
                );
                continue;
            }
            let req = ClusterRangeCursorProbeRequest {
                collection: collection.to_owned(),
                range_id,
                expected_epoch,
            };
            if target_id == self.config.node_id {
                let reply = self.handle_probe_range_cursor(req);
                let parsed = self.probe_reply_to_cursor_probe(&target_id, &expected_region, reply);
                probes.insert(target_id, parsed);
                continue;
            }
            let Some(addr) = self
                .peer_info(&target_id)
                .map(|peer| peer.grpc_addr)
                .filter(|addr| !addr.is_empty())
            else {
                probes.insert(
                    target_id.clone(),
                    Err(format!("peer `{target_id}` has no known gRPC address")),
                );
                continue;
            };
            let supervisor = Arc::clone(&self.supervisor);
            join_set.spawn(async move {
                let res = supervisor
                    .send_probe_range_cursor_rpc(
                        &addr,
                        req,
                        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                    )
                    .await;
                (target_id, expected_region, res)
            });
        }
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((target_id, expected_region, Ok(reply))) => {
                    let parsed =
                        self.probe_reply_to_cursor_probe(&target_id, &expected_region, reply);
                    probes.insert(target_id, parsed);
                }
                Ok((target_id, _, Err(err))) => {
                    probes.insert(target_id, Err(err));
                }
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection,
                        range_id,
                        error = %err,
                        "regional failover cursor probe task failed"
                    );
                }
            }
        }
        probes
    }
    pub(super) fn build_regional_voters_by_region(
        &self,
        spec: &crate::cluster::strict_durability::StrictQuorumSpec,
    ) -> BTreeMap<String, Vec<(String, bool)>> {
        use crate::cluster::failure_domain::{FailureDomainMap, FAILURE_DOMAIN_KEY_REGION};
        use crate::cluster::regional_failover::supervisor_voters_by_region_from_members;
        let mut spec_regions: BTreeMap<&str, &str> = BTreeMap::new();
        spec_regions.insert(spec.owner_id.as_str(), spec.owner_region.as_str());
        for replica in spec
            .local_replicas
            .iter()
            .chain(spec.remote_replicas.iter())
        {
            spec_regions.insert(replica.node_id.as_str(), replica.region.as_str());
        }
        let mut views = self.member_layout_views();
        for view in &mut views {
            if view.failure_domains.region().is_none() {
                if let Some(&region) = spec_regions.get(view.node_id.as_str()) {
                    let mut map = view.failure_domains.as_map().clone();
                    map.insert(FAILURE_DOMAIN_KEY_REGION.to_owned(), region.to_owned());
                    if let Ok(fd) = FailureDomainMap::from_map(map) {
                        view.failure_domains = fd;
                    }
                }
            }
        }
        supervisor_voters_by_region_from_members(&views)
    }
    pub(super) fn compute_removed_regions(
        &self,
        spec: &crate::cluster::strict_durability::StrictQuorumSpec,
        voters_by_region: &BTreeMap<String, Vec<(String, bool)>>,
        probes: &BTreeMap<
            String,
            Result<crate::cluster::manual_recovery::ReplicaCursorProbe, String>,
        >,
        live_peers: &HashSet<String>,
        dead_node_id: &str,
    ) -> BTreeSet<String> {
        let mut region_members: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (region, voters) in voters_by_region {
            let entry = region_members.entry(region.clone()).or_default();
            for (node_id, _) in voters {
                entry.insert(node_id.clone());
            }
        }
        region_members
            .entry(spec.owner_region.clone())
            .or_default()
            .insert(spec.owner_id.clone());
        for replica in spec
            .local_replicas
            .iter()
            .chain(spec.remote_replicas.iter())
        {
            region_members
                .entry(replica.region.clone())
                .or_default()
                .insert(replica.node_id.clone());
        }
        let is_leader = self.supervisor.is_control_leader();
        let mut removed_regions = BTreeSet::new();
        for (region, members) in region_members {
            let any_alive = members.iter().any(|member_id| {
                if member_id.as_str() == dead_node_id {
                    return false;
                }
                if member_id.as_str() == self.config.node_id.as_str() {
                    return true;
                }
                if let Some(probe_result) = probes.get(member_id) {
                    return probe_result.is_ok();
                }
                if self.is_peer_witness(member_id) {
                    return if is_leader {
                        live_peers.contains(member_id)
                    } else {
                        true
                    };
                }
                live_peers.contains(member_id)
            });
            if !any_alive {
                removed_regions.insert(region);
            }
        }
        removed_regions
    }
    pub(super) async fn fetch_and_validate_sibling_wal_tail(
        &self,
        collection: &str,
        range_id: u64,
        old_epoch: u64,
        directive: &crate::cluster::manual_recovery::TailCopyDirective,
        expected_tail_hash: [u8; 32],
    ) -> Result<(Vec<u8>, u64), String> {
        let expected_hash_bytes = if expected_tail_hash != [0u8; 32] {
            expected_tail_hash.to_vec()
        } else {
            Vec::new()
        };
        let fetch_req = ClusterFetchRangeWalTailRequest {
            collection: collection.to_owned(),
            range_id,
            ownership_epoch: old_epoch,
            after_lsn: directive.after_lsn,
            through_lsn: directive.through_lsn,
            expected_tail_hash: expected_hash_bytes,
        };
        let fetch_reply = if directive.from_node_id == self.config.node_id {
            self.handle_fetch_range_wal_tail(fetch_req)
        } else {
            let donor_addr = self
                .peer_info(&directive.from_node_id)
                .map(|peer| peer.grpc_addr)
                .filter(|addr| !addr.is_empty())
                .ok_or_else(|| {
                    format!(
                        "sibling WAL donor `{}` has no known gRPC address",
                        directive.from_node_id
                    )
                })?;
            self.supervisor
                .send_fetch_range_wal_tail_rpc(
                    &donor_addr,
                    fetch_req,
                    Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                )
                .await
                .map_err(|err| {
                    format!(
                        "fetch_range_wal_tail RPC to donor `{}` failed: {err}",
                        directive.from_node_id
                    )
                })?
        };
        if !fetch_reply.ok {
            return Err(format!(
                "donor `{}` rejected WAL tail fetch ({}..={}]: {}",
                directive.from_node_id,
                directive.after_lsn,
                directive.through_lsn,
                fetch_reply.error
            ));
        }
        if fetch_reply.needs_snapshot {
            return Err(format!(
                "donor `{}` requires full snapshot for ({}..={}]",
                directive.from_node_id, directive.after_lsn, directive.through_lsn
            ));
        }
        let expected_first_lsn = directive
            .after_lsn
            .checked_add(1)
            .ok_or_else(|| "tail copy after_lsn overflow".to_owned())?;
        if fetch_reply.first_lsn != expected_first_lsn
            || fetch_reply.last_lsn != directive.through_lsn
        {
            return Err(format!(
                "donor `{}` returned LSN span {}..={} instead of {}..={}",
                directive.from_node_id,
                fetch_reply.first_lsn,
                fetch_reply.last_lsn,
                expected_first_lsn,
                directive.through_lsn
            ));
        }
        if fetch_reply.wal.is_empty() {
            return Err(format!(
                "donor `{}` returned empty WAL payload for ({}..={}]",
                directive.from_node_id, directive.after_lsn, directive.through_lsn
            ));
        }
        let decoded = decode_change_batch_binary(&fetch_reply.wal)
            .map_err(|err| format!("decode sibling WAL tail batch failed: {err}"))?;
        let expected_count = directive.through_lsn.saturating_sub(directive.after_lsn);
        if u64::try_from(decoded.len()).ok() != Some(expected_count) {
            return Err(format!(
                "sibling WAL tail record count {} != expected {expected_count}",
                decoded.len()
            ));
        }
        let mut min_rec_term = u64::MAX;
        for (idx, rec) in decoded.iter().enumerate() {
            let idx_u64 = u64::try_from(idx).map_err(|_| "record index overflow".to_owned())?;
            let want_lsn = expected_first_lsn
                .checked_add(idx_u64)
                .ok_or_else(|| "expected LSN overflow".to_owned())?;
            if rec.lsn != want_lsn {
                return Err(format!(
                    "non-contiguous sibling WAL tail LSN: expected {want_lsn}, got {}",
                    rec.lsn
                ));
            }
            let coll_matches = rec.collection == collection
                || rec
                    .op_dedup_payload()
                    .is_some_and(|(target, rid, _)| target == collection && rid == range_id);
            if !coll_matches
                || rec.range_id != Some(range_id)
                || rec.ownership_epoch != Some(old_epoch)
            {
                return Err(format!(
                    "sibling WAL tail record at LSN {} has mismatched collection/range/epoch",
                    rec.lsn
                ));
            }
            min_rec_term = min_rec_term.min(rec.term);
        }
        let Some(last_rec) = decoded.last() else {
            return Err("sibling WAL tail decoded empty".to_owned());
        };
        let actual_tail = crate::replication::logical::range_position_hash(last_rec);
        if !fetch_reply.tail_hash_blake3.is_empty()
            && fetch_reply.tail_hash_blake3.as_slice() != actual_tail.as_slice()
        {
            return Err("sibling WAL tail hash does not match reply metadata".to_owned());
        }
        if expected_tail_hash != [0u8; 32] && actual_tail != expected_tail_hash {
            return Err("sibling WAL tail hash does not match sealed epoch hash".to_owned());
        }
        Ok((fetch_reply.wal, min_rec_term.max(1)))
    }
    pub(super) async fn execute_sibling_tail_copy(
        &self,
        range: &RangeOwnership,
        current_owner_id: &str,
        directive: &crate::cluster::manual_recovery::TailCopyDirective,
        expected_tail_hash: [u8; 32],
    ) -> Result<(), String> {
        if directive.through_lsn <= directive.after_lsn {
            return Ok(());
        }
        let collection = range.collection().as_str();
        let range_id = range.range_id().value();
        let old_epoch = range.epoch().value();
        let (wal, min_term) = self
            .fetch_and_validate_sibling_wal_tail(
                collection,
                range_id,
                old_epoch,
                directive,
                expected_tail_hash,
            )
            .await?;
        let expected_first_lsn = directive
            .after_lsn
            .checked_add(1)
            .ok_or_else(|| "tail copy after_lsn overflow".to_owned())?;
        let batch_req = ClusterRangeBatchRequest {
            collection: collection.to_owned(),
            range_id,
            term: min_term,
            ownership_epoch: old_epoch,
            owner_id: current_owner_id.to_owned(),
            change_records_json: Vec::new(),
            change_records_binary: wal,
            is_range_snapshot: false,
            reset_range_before_apply: false,
            snapshot_final: false,
            snapshot_watermark_lsn: 0,
            epoch_first_lsn: expected_first_lsn,
            previous_epoch: old_epoch.saturating_sub(1),
            known_committed_lsn: directive.through_lsn,
            ..Default::default()
        };
        let apply_reply = if directive.to_node_id == self.config.node_id {
            self.handle_replicate_range_batch(batch_req)
        } else {
            let target_addr = self
                .peer_info(&directive.to_node_id)
                .map(|peer| peer.grpc_addr)
                .filter(|addr| !addr.is_empty())
                .ok_or_else(|| {
                    format!(
                        "promotion candidate `{}` has no known gRPC address",
                        directive.to_node_id
                    )
                })?;
            self.supervisor
                .send_replicate_range_batch_rpc(
                    &target_addr,
                    batch_req,
                    Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                )
                .await
                .map_err(|err| {
                    format!(
                        "replicate_range_batch RPC to candidate `{}` failed: {err}",
                        directive.to_node_id
                    )
                })?
        };
        if !apply_reply.accepted || apply_reply.fenced {
            return Err(format!(
                "candidate `{}` rejected sibling WAL tail (fenced={}): {}",
                directive.to_node_id, apply_reply.fenced, apply_reply.error
            ));
        }
        if apply_reply.range_applied_lsn < directive.through_lsn {
            return Err(format!(
                "candidate `{}` applied_lsn {} < required target LSN {}",
                directive.to_node_id, apply_reply.range_applied_lsn, directive.through_lsn
            ));
        }
        Ok(())
    }
    pub async fn evaluate_and_execute_regional_failover_for_member(
        &self,
        dead_node_id: &str,
    ) -> usize {
        if self.supervisor.is_stopped() {
            return 0;
        }
        {
            let mut active = self.failover_in_progress.lock();
            if !active.insert(dead_node_id.to_string()) {
                return 0;
            }
        }
        struct ClearGuard<'a> {
            set: &'a Mutex<BTreeSet<String>>,
            id: String,
        }
        impl Drop for ClearGuard<'_> {
            fn drop(&mut self) {
                self.set.lock().remove(&self.id);
            }
        }
        let _guard = ClearGuard {
            set: &self.failover_in_progress,
            id: dead_node_id.to_string(),
        };
        self.sync_from_supervisor_log();
        self.evaluate_and_execute_regional_failover_inner(dead_node_id)
            .await
    }
    pub(super) async fn evaluate_and_execute_regional_failover_inner(
        &self,
        dead_node_id: &str,
    ) -> usize {
        use crate::cluster::regional_failover::RegionalFailoverController;
        let dead_identity = node_identity_for_id(dead_node_id);
        let regional_entries: Vec<(
            (String, u64),
            crate::cluster::strict_durability::StrictQuorumSpec,
        )> = self
            .regional_strict_ranges
            .read()
            .iter()
            .map(|(key, spec)| (key.clone(), spec.clone()))
            .collect();
        if regional_entries.is_empty() {
            return 0;
        }
        let mut scratch = self.catalog.read().clone();
        let relevant_entries: Vec<_> = regional_entries
            .into_iter()
            .filter(|((coll_name, range_id), spec)| {
                let in_spec = spec.owner_id == dead_node_id
                    || spec
                        .local_replicas
                        .iter()
                        .any(|r| r.node_id == dead_node_id)
                    || spec
                        .remote_replicas
                        .iter()
                        .any(|r| r.node_id == dead_node_id);
                let in_catalog = CollectionId::new(coll_name)
                    .ok()
                    .and_then(|id| scratch.range(&id, RangeId::new(*range_id)))
                    .is_some_and(|range| {
                        range.owner() == &dead_identity
                            || range.hot_mirror_replicas().contains(&dead_identity)
                    });
                in_spec || in_catalog
            })
            .collect();
        if relevant_entries.is_empty() {
            return 0;
        }
        let cfg = self.regional_failover_config();
        let round = RegionalFailoverRound {
            dead_node_id,
            cfg,
            controller: RegionalFailoverController::from_config(cfg),
            live_peers: self
                .supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms)),
            draining: self.draining_peers.read().clone(),
        };
        let mut prepared = Vec::new();
        for ((coll_name, range_id), spec) in relevant_entries {
            let Ok(coll_id) = CollectionId::new(&coll_name) else {
                continue;
            };
            let Some(range) = scratch.range(&coll_id, RangeId::new(range_id)).cloned() else {
                continue;
            };
            if let Some(item) = self
                .evaluate_regional_failover_for_range(&round, &mut scratch, &range, &spec)
                .await
            {
                prepared.push(item);
            }
        }
        self.commit_regional_failover_batch(prepared).await
    }
    pub(super) async fn evaluate_regional_failover_for_range(
        &self,
        round: &RegionalFailoverRound<'_>,
        scratch: &mut ShardOwnershipCatalog,
        range: &RangeOwnership,
        spec: &crate::cluster::strict_durability::StrictQuorumSpec,
    ) -> Option<PreparedRegionalPromotion> {
        use crate::cluster::manual_recovery::{RecoveryProbeClient, ReplicaCursorProbe};
        use crate::cluster::regional_failover::{
            FailoverDecision, StrictWriteHaltReason, MIN_SURVIVING_STRICT_DATA_REGIONS,
        };
        struct PrecollectedProbeClient<'a> {
            probes: &'a BTreeMap<String, Result<ReplicaCursorProbe, String>>,
        }
        impl RecoveryProbeClient for PrecollectedProbeClient<'_> {
            fn probe_replica(
                &self,
                node_id: &str,
                _range_id: u64,
            ) -> Result<ReplicaCursorProbe, String> {
                self.probes
                    .get(node_id)
                    .cloned()
                    .unwrap_or_else(|| Err(format!("replica `{node_id}` was not probed")))
            }
        }
        let coll_name = range.collection().as_str().to_owned();
        let range_id = range.range_id().value();
        let old_epoch = range.epoch().value();
        let current_owner_id = node_id_from_identity(range.owner());
        let probes = self
            .probe_regional_range_replicas(
                &coll_name,
                range_id,
                old_epoch,
                spec,
                round.dead_node_id,
            )
            .await;
        let voters_by_region = self.build_regional_voters_by_region(spec);
        let removed_regions = self.compute_removed_regions(
            spec,
            &voters_by_region,
            &probes,
            &round.live_peers,
            round.dead_node_id,
        );
        let fail_closed_halt = build_fail_closed_halt_reason(spec, &probes, &removed_regions);
        if !round.cfg.automatic_regional_failover_enabled && current_owner_id != round.dead_node_id
        {
            if round.cfg.require_surviving_strict_post_loss_capacity {
                let required_data_regions = 1usize
                    .saturating_add(spec.remote_write_regions_min)
                    .max(MIN_SURVIVING_STRICT_DATA_REGIONS);
                let mut surviving_data_regions = BTreeSet::new();
                if !removed_regions.contains(&spec.owner_region) {
                    surviving_data_regions.insert(spec.owner_region.clone());
                }
                for replica in spec.eligible_remote_replicas() {
                    if removed_regions.contains(&replica.region) {
                        continue;
                    }
                    if probes.get(&replica.node_id).is_some_and(|res| {
                        res.as_ref().is_ok_and(|probe| {
                            probe.durability_class.is_strict_data_eligible() && probe.gap_free
                        })
                    }) {
                        surviving_data_regions.insert(replica.region.clone());
                    }
                }
                if surviving_data_regions.len() < required_data_regions {
                    let reason = StrictWriteHaltReason::InsufficientSurvivingDataRegions {
                        required_data_regions,
                        surviving_data_regions,
                    };
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %coll_name,
                        range_id,
                        dead_node = %round.dead_node_id,
                        reason = %reason,
                        "halting regional strict writes after mirror region loss"
                    );
                    self.regional_halts
                        .write()
                        .insert((coll_name, range_id), reason);
                }
            }
            return None;
        }
        let permitted_owner_regions =
            collect_permitted_owner_regions(spec, round.dead_node_id, &round.draining);
        let probe_client = PrecollectedProbeClient { probes: &probes };
        let plan = match round.controller.evaluate_and_plan_promotion(
            range_id,
            old_epoch,
            spec,
            None,
            &permitted_owner_regions,
            None,
            &voters_by_region,
            &removed_regions,
            &probe_client,
        ) {
            Ok(plan) => plan,
            Err(blocked) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id,
                    dead_node = %round.dead_node_id,
                    blocked = %blocked,
                    "automatic regional failover blocked; halting strict writes fail-closed"
                );
                self.regional_halts
                    .write()
                    .insert((coll_name, range_id), fail_closed_halt);
                return None;
            }
        };
        match plan.decision {
            FailoverDecision::Halt { reason } => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id,
                    dead_node = %round.dead_node_id,
                    reason = %reason,
                    "regional failover controller halted strict writes"
                );
                self.regional_halts
                    .write()
                    .insert((coll_name, range_id), reason);
                None
            }
            FailoverDecision::RetainOwner { .. } => None,
            FailoverDecision::Promote {
                candidate,
                required_sibling_donor,
                target_lsn,
                new_epoch,
            } => {
                if current_owner_id != round.dead_node_id {
                    return None;
                }
                let input = RegionalPromotionInput {
                    current_owner_id,
                    candidate,
                    required_sibling_donor,
                    target_lsn,
                    new_epoch,
                    recovery_plan: plan.recovery_plan,
                    probes: &probes,
                    removed_regions: &removed_regions,
                    fail_closed_halt,
                };
                self.prepare_regional_range_promotion(
                    round.dead_node_id,
                    scratch,
                    range,
                    spec,
                    input,
                )
                .await
            }
        }
    }
    pub(super) async fn prepare_regional_range_promotion(
        &self,
        dead_node_id: &str,
        scratch: &mut ShardOwnershipCatalog,
        range: &RangeOwnership,
        spec: &crate::cluster::strict_durability::StrictQuorumSpec,
        input: RegionalPromotionInput<'_>,
    ) -> Option<PreparedRegionalPromotion> {
        use crate::cluster::regional_failover::build_post_failover_spec;
        let coll_name = range.collection().as_str().to_owned();
        let range_id = range.range_id().value();
        let key = (coll_name.clone(), range_id);
        if self.is_peer_witness(&input.candidate) {
            tracing::warn!(
                target: "reddb::cluster",
                collection = %coll_name,
                range_id,
                candidate = %input.candidate,
                "refusing witness promotion for regional strict range"
            );
            self.regional_halts
                .write()
                .insert(key, input.fail_closed_halt);
            return None;
        }
        let Some(recovery) = input.recovery_plan.as_ref() else {
            tracing::warn!(
                target: "reddb::cluster",
                collection = %coll_name,
                range_id,
                "regional promotion plan missing recovery proof; halting fail-closed"
            );
            self.regional_halts
                .write()
                .insert(key, input.fail_closed_halt);
            return None;
        };
        if let Some((ref donor_id, donor_lsn)) = input.required_sibling_donor {
            let directive_matches = recovery.tail_copy_needed.as_ref().is_some_and(|dir| {
                dir.from_node_id == *donor_id
                    && dir.to_node_id == input.candidate
                    && dir.through_lsn == donor_lsn
            });
            if !directive_matches {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id,
                    candidate = %input.candidate,
                    donor = %donor_id,
                    donor_lsn,
                    "sibling donor directive mismatch; halting fail-closed"
                );
                self.regional_halts
                    .write()
                    .insert(key, input.fail_closed_halt);
                return None;
            }
        }
        if let Some(directive) = recovery.tail_copy_needed.as_ref() {
            if let Err(err) = self
                .execute_sibling_tail_copy(
                    range,
                    &input.current_owner_id,
                    directive,
                    recovery.epoch_seal.sealed_tail_hash_blake3,
                )
                .await
            {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id,
                    donor = %directive.from_node_id,
                    candidate = %directive.to_node_id,
                    after_lsn = directive.after_lsn,
                    through_lsn = directive.through_lsn,
                    error = %err,
                    "sibling WAL tail-fetch failed before regional promotion; halting fail-closed"
                );
                self.regional_halts
                    .write()
                    .insert(key, input.fail_closed_halt);
                return None;
            }
        }
        let surviving_replicas = collect_surviving_strict_replicas(
            spec,
            dead_node_id,
            input.removed_regions,
            input.probes,
        );
        let post_spec = match build_post_failover_spec(spec, &input.candidate, &surviving_replicas)
        {
            Ok(updated) => updated,
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id,
                    candidate = %input.candidate,
                    error = %err,
                    "failed to build post-failover strict quorum spec; halting fail-closed"
                );
                self.regional_halts
                    .write()
                    .insert(key, input.fail_closed_halt);
                return None;
            }
        };
        let sealed_term = recovery.epoch_seal.sealed_term.max(1);
        match apply_regional_promotion_to_scratch(
            scratch,
            range,
            &input.candidate,
            sealed_term,
            input.target_lsn,
            input.new_epoch,
        ) {
            Ok((wire, evidence)) => Some(PreparedRegionalPromotion {
                wire,
                evidence,
                key,
                post_spec,
                fail_closed_halt: input.fail_closed_halt,
            }),
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id,
                    candidate = %input.candidate,
                    error = %err,
                    "regional failover catalog transition failed; halting fail-closed"
                );
                self.regional_halts
                    .write()
                    .insert(key, input.fail_closed_halt);
                None
            }
        }
    }
    pub(super) async fn commit_regional_failover_batch(
        &self,
        prepared: Vec<PreparedRegionalPromotion>,
    ) -> usize {
        if prepared.is_empty() {
            return 0;
        }
        let ranges: Vec<WireRangeOwnership> = prepared.iter().map(|p| p.wire.clone()).collect();
        let event = ClusterCatalogEvent::FailoverRanges { ranges };
        let Ok(payload) = serde_json::to_vec(&event) else {
            for item in prepared {
                self.regional_halts
                    .write()
                    .insert(item.key, item.fail_closed_halt);
            }
            return 0;
        };
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await;
        if let Ok(ref committed_reply) = reply {
            if committed_reply.committed {
                let committed_index = committed_reply.index;
                let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
                loop {
                    self.sync_from_supervisor_log();
                    if self.applied_cp_index.load(Ordering::Acquire) >= committed_index
                        || Instant::now() >= deadline
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let confirmed: Vec<PreparedRegionalPromotion> = {
                    let catalog = self.catalog.read();
                    prepared
                        .into_iter()
                        .filter(|item| item.evidence.is_current(&catalog))
                        .collect()
                };
                let promoted_count = confirmed.len();
                for item in confirmed {
                    self.regional_strict_ranges
                        .write()
                        .insert(item.key.clone(), item.post_spec);
                    self.regional_halts.write().remove(&item.key);
                    tracing::info!(
                        target: "reddb::cluster",
                        collection = %item.evidence.range.collection,
                        range_id = item.evidence.range.range_id.value(),
                        previous_owner = %item.evidence.previous_owner,
                        promoted_owner = %item.evidence.promoted_owner,
                        old_epoch = item.evidence.epoch.previous.value(),
                        new_epoch = item.evidence.epoch.new.value(),
                        batched_ranges = promoted_count,
                        "automatic regional strict range failover committed"
                    );
                }
                return promoted_count;
            }
        }
        for item in prepared {
            self.regional_halts
                .write()
                .insert(item.key, item.fail_closed_halt);
        }
        0
    }
    pub async fn failover_unreachable_member(self: &Arc<Self>, dead_node_id: &str) -> usize {
        if !self.supervisor.is_control_leader() {
            return 0;
        }
        {
            let mut active = self.failover_in_progress.lock();
            if !active.insert(dead_node_id.to_string()) {
                return 0;
            }
        }
        struct ClearGuard<'a> {
            set: &'a Mutex<BTreeSet<String>>,
            id: String,
        }
        impl Drop for ClearGuard<'_> {
            fn drop(&mut self) {
                self.set.lock().remove(&self.id);
            }
        }
        let _guard = ClearGuard {
            set: &self.failover_in_progress,
            id: dead_node_id.to_string(),
        };
        self.sync_from_supervisor_log();
        let live_peers = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        if live_peers.contains(dead_node_id) {
            return 0;
        }
        let regional_promoted = self
            .evaluate_and_execute_regional_failover_inner(dead_node_id)
            .await;
        let dead_identity = node_identity_for_id(dead_node_id);
        let regional_keys: BTreeSet<(String, u64)> =
            self.regional_strict_ranges.read().keys().cloned().collect();
        let mut scratch = {
            let catalog = self.catalog.read();
            if !catalog.entries().any(|r| {
                r.owner() == &dead_identity
                    && !regional_keys
                        .contains(&(r.collection().as_str().to_string(), r.range_id().value()))
            }) {
                return regional_promoted;
            }
            catalog.clone()
        };
        let mut owner_load = BTreeMap::<NodeIdentity, usize>::new();
        let mut owned_ranges = Vec::new();
        let mut urgent = Vec::new();
        let members = self.peers.read().values().filter(|p| !p.is_witness).count();
        for range in scratch.entries() {
            let is_regional_strict = regional_keys.contains(&(
                range.collection().as_str().to_string(),
                range.range_id().value(),
            ));
            if range.owner() == &dead_identity {
                if !is_regional_strict {
                    owned_ranges.push(range.clone());
                }
            } else {
                *owner_load.entry(range.owner().clone()).or_default() += 1;
                if urgent.len() < 2
                    && self.supervisor.inventory_id().is_some()
                    && self.urgent_local_vacancy(range, &live_peers, members)
                {
                    urgent.push(range.clone());
                }
            }
        }
        let mut promoted_wire: Vec<WireRangeOwnership> = Vec::with_capacity(owned_ranges.len());
        let mut promoted_logs = Vec::with_capacity(owned_ranges.len());
        let draining = self.draining_peers.read().clone();
        let disk_pressured = self.disk_pressured_peers();
        for range in owned_ranges {
            let coll_name = range.collection().as_str().to_string();
            let rid = range.range_id().value();
            if !self.strict_writes.allows_auto_failover(&coll_name, rid) {
                let reason = format!(
                    "automatic failover blocked for strict range {coll_name}/{rid} \
                     after owner `{dead_node_id}` became unreachable; manual strict recovery required"
                );
                self.strict_writes
                    .halt_range(&coll_name, rid, reason.clone());
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %coll_name,
                    range_id = rid,
                    dead_node = %dead_node_id,
                    "{reason}"
                );
                continue;
            }
            let mut candidates: Vec<(NodeIdentity, u64, u64)> = Vec::new();
            let mut max_term = 1u64;
            let mut max_lsn = 0u64;
            for replica_id in range.hot_mirror_replicas() {
                let rep_name = node_id_from_identity(replica_id);
                if rep_name == dead_node_id {
                    continue;
                }
                let is_alive = rep_name == self.config.node_id || live_peers.contains(&rep_name);
                if !is_alive {
                    continue;
                }
                let Some((term, lsn)) = self.promotion_watermark(&range, &rep_name) else {
                    continue;
                };
                if (term, lsn) > (max_term, max_lsn) {
                    max_term = term;
                    max_lsn = lsn;
                }
                candidates.push((replica_id.clone(), term, lsn));
            }
            if candidates.is_empty() {
                continue;
            }
            let watermark = CommitWatermark {
                term: max_term,
                lsn: max_lsn,
            };
            let mut inputs = HotMirrorInputs::new(
                &scratch,
                range.collection().clone(),
                range.range_id(),
                watermark,
            );
            for (cand, term, lsn) in &candidates {
                inputs = inputs.with_catch_up(CatchUpEvidence {
                    candidate: cand.clone(),
                    applied_term: *term,
                    applied_lsn: *lsn,
                });
            }
            let plan = match plan_hot_mirror_failover(&inputs) {
                Ok(plan) => plan,
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %coll_name,
                        range_id = rid,
                        dead_node = %dead_node_id,
                        error = %err,
                        "hot-mirror failover planning skipped range"
                    );
                    continue;
                }
            };
            let Some(chosen) = plan.eligible_candidates().iter().min_by_key(|id| {
                let candidate_id = node_id_from_identity(id);
                (
                    draining.contains(&candidate_id) || disk_pressured.contains(&candidate_id),
                    owner_load.get(*id).copied().unwrap_or(0),
                    *id,
                )
            }) else {
                continue;
            };
            match execute_hot_mirror_failover(&mut scratch, &plan, chosen) {
                Ok(evidence) => {
                    let Some(updated) =
                        scratch.range(range.collection(), range.range_id()).cloned()
                    else {
                        continue;
                    };
                    promoted_wire.push(WireRangeOwnership::from_range(&updated));
                    *owner_load.entry(chosen.clone()).or_default() += 1;
                    promoted_logs.push(evidence);
                }
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %coll_name,
                        range_id = rid,
                        error = %err,
                        "hot-mirror failover transition failed"
                    );
                }
            }
        }
        if promoted_wire.is_empty() {
            return regional_promoted;
        }
        let event = ClusterCatalogEvent::FailoverRanges {
            ranges: promoted_wire,
        };
        let Ok(payload) = serde_json::to_vec(&event) else {
            return regional_promoted;
        };
        for range in urgent {
            self.start_urgent_fill(range).await;
        }
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await;
        if matches!(reply, Ok(ref r) if r.committed) {
            self.sync_from_supervisor_log();
            if self.supervisor.is_control_leader() {
                let _ = self.supervisor.broadcast_heartbeat_once().await;
            }
            {
                let catalog = self.catalog.read();
                promoted_logs.retain(|entry| entry.is_current(&catalog));
            }
            let promoted_count = promoted_logs.len();
            for entry in promoted_logs {
                tracing::info!(
                    target: "reddb::cluster",
                    collection = %entry.range.collection,
                    range_id = entry.range.range_id.value(),
                    previous_owner = %entry.previous_owner,
                    promoted_owner = %entry.promoted_owner,
                    old_epoch = entry.epoch.previous.value(),
                    new_epoch = entry.epoch.new.value(),
                    batched_ranges = promoted_count,
                    "automatic hot-mirror range failover committed"
                );
            }
            regional_promoted.saturating_add(promoted_count)
        } else {
            regional_promoted
        }
    }
}

pub(super) struct RegionalFailoverRound<'a> {
    pub(super) dead_node_id: &'a str,
    pub(super) cfg: crate::cluster::regional_failover::RegionalFailoverConfig,
    pub(super) controller: crate::cluster::regional_failover::RegionalFailoverController,
    pub(super) live_peers: HashSet<String>,
    pub(super) draining: BTreeSet<String>,
}

pub(super) struct RegionalPromotionInput<'a> {
    pub(super) current_owner_id: String,
    pub(super) candidate: String,
    pub(super) required_sibling_donor: Option<(String, u64)>,
    pub(super) target_lsn: u64,
    pub(super) new_epoch: u64,
    pub(super) recovery_plan: Option<crate::cluster::manual_recovery::ManualRecoveryPlan>,
    pub(super) probes:
        &'a BTreeMap<String, Result<crate::cluster::manual_recovery::ReplicaCursorProbe, String>>,
    pub(super) removed_regions: &'a BTreeSet<String>,
    pub(super) fail_closed_halt: crate::cluster::regional_failover::StrictWriteHaltReason,
}

pub(super) struct PreparedRegionalPromotion {
    pub(super) wire: WireRangeOwnership,
    pub(super) evidence: crate::cluster::hot_mirror_failover::HotMirrorFailoverEvidence,
    pub(super) key: (String, u64),
    pub(super) post_spec: crate::cluster::strict_durability::StrictQuorumSpec,
    pub(super) fail_closed_halt: crate::cluster::regional_failover::StrictWriteHaltReason,
}

pub(super) fn collect_surviving_strict_replicas(
    spec: &crate::cluster::strict_durability::StrictQuorumSpec,
    dead_node_id: &str,
    removed_regions: &BTreeSet<String>,
    probes: &BTreeMap<String, Result<crate::cluster::manual_recovery::ReplicaCursorProbe, String>>,
) -> Vec<crate::cluster::strict_durability::ReplicaDescriptor> {
    use crate::cluster::strict_durability::{ReplicaDescriptor, ReplicaDurabilityClass};
    let mut surviving = Vec::new();
    if spec.owner_id != dead_node_id
        && !removed_regions.contains(&spec.owner_region)
        && probes.get(&spec.owner_id).is_some_and(Result::is_ok)
    {
        surviving.push(ReplicaDescriptor::new(
            spec.owner_id.clone(),
            spec.owner_region.clone(),
            ReplicaDurabilityClass::FullDurable,
        ));
    }
    for replica in spec
        .local_replicas
        .iter()
        .chain(spec.remote_replicas.iter())
    {
        if replica.node_id == dead_node_id || removed_regions.contains(&replica.region) {
            continue;
        }
        if replica.is_strict_data_eligible()
            && !probes.get(&replica.node_id).is_some_and(Result::is_ok)
        {
            continue;
        }
        surviving.push(replica.clone());
    }
    surviving
}

pub(super) fn apply_regional_promotion_to_scratch(
    scratch: &mut ShardOwnershipCatalog,
    range: &RangeOwnership,
    candidate: &str,
    sealed_term: u64,
    target_lsn: u64,
    expected_new_epoch: u64,
) -> Result<
    (
        WireRangeOwnership,
        crate::cluster::hot_mirror_failover::HotMirrorFailoverEvidence,
    ),
    String,
> {
    let candidate_identity = node_identity_for_id(candidate);
    let hm_plan = {
        let watermark = CommitWatermark {
            term: sealed_term,
            lsn: target_lsn,
        };
        let inputs = HotMirrorInputs::new(
            scratch,
            range.collection().clone(),
            range.range_id(),
            watermark,
        )
        .with_catch_up(CatchUpEvidence {
            candidate: candidate_identity.clone(),
            applied_term: sealed_term,
            applied_lsn: target_lsn,
        });
        plan_hot_mirror_failover(&inputs).map_err(|err| err.to_string())?
    };
    let evidence = execute_hot_mirror_failover(scratch, &hm_plan, &candidate_identity)
        .map_err(|err| err.to_string())?;
    let updated = scratch
        .range(range.collection(), range.range_id())
        .cloned()
        .ok_or_else(|| "missing promoted range in scratch catalog".to_owned())?;
    if updated.epoch().value() != expected_new_epoch {
        return Err(format!(
            "promoted epoch mismatch: expected {expected_new_epoch}, observed {}",
            updated.epoch().value()
        ));
    }
    Ok((WireRangeOwnership::from_range(&updated), evidence))
}

pub(super) fn collect_permitted_owner_regions(
    spec: &crate::cluster::strict_durability::StrictQuorumSpec,
    dead_node_id: &str,
    draining: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut permitted_owner_regions = BTreeSet::new();
    let mut all_eligible_regions = BTreeSet::new();
    all_eligible_regions.insert(spec.owner_region.clone());
    if spec.owner_id != dead_node_id && !draining.contains(&spec.owner_id) {
        permitted_owner_regions.insert(spec.owner_region.clone());
    }
    for replica in spec
        .eligible_local_replicas()
        .into_iter()
        .chain(spec.eligible_remote_replicas())
    {
        all_eligible_regions.insert(replica.region.clone());
        if replica.node_id != dead_node_id && !draining.contains(&replica.node_id) {
            permitted_owner_regions.insert(replica.region.clone());
        }
    }
    if permitted_owner_regions.is_empty() {
        all_eligible_regions
    } else {
        permitted_owner_regions
    }
}

pub(super) fn parse_replica_durability_class(
    raw: &str,
) -> Result<crate::cluster::strict_durability::ReplicaDurabilityClass, String> {
    use crate::cluster::strict_durability::ReplicaDurabilityClass;
    match raw.trim() {
        "full_durable" => Ok(ReplicaDurabilityClass::FullDurable),
        "async_wal" => Ok(ReplicaDurabilityClass::AsyncWal),
        "in_memory" => Ok(ReplicaDurabilityClass::InMemory),
        "witness" => Ok(ReplicaDurabilityClass::Witness),
        "archive" => Ok(ReplicaDurabilityClass::Archive),
        "relay" => Ok(ReplicaDurabilityClass::Relay),
        other => Err(format!("unknown replica durability_class {other:?}")),
    }
}

pub(super) fn build_fail_closed_halt_reason(
    spec: &crate::cluster::strict_durability::StrictQuorumSpec,
    probes: &BTreeMap<String, Result<crate::cluster::manual_recovery::ReplicaCursorProbe, String>>,
    removed_regions: &BTreeSet<String>,
) -> crate::cluster::regional_failover::StrictWriteHaltReason {
    use crate::cluster::regional_failover::{
        StrictWriteHaltReason, MIN_SURVIVING_STRICT_DATA_REGIONS,
    };
    let required_data_regions = 1usize
        .saturating_add(spec.remote_write_regions_min)
        .max(MIN_SURVIVING_STRICT_DATA_REGIONS);
    let mut surviving_data_regions: BTreeSet<String> = probes
        .values()
        .filter_map(|res| res.as_ref().ok())
        .filter(|probe| {
            probe.durability_class.is_strict_data_eligible()
                && probe.gap_free
                && !removed_regions.contains(&probe.region)
        })
        .map(|probe| probe.region.clone())
        .collect();
    if surviving_data_regions.len() >= required_data_regions {
        surviving_data_regions.clear();
    }
    StrictWriteHaltReason::InsufficientSurvivingDataRegions {
        required_data_regions,
        surviving_data_regions,
    }
}
