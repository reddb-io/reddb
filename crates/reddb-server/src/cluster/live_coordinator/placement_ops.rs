use super::*;

impl LiveClusterCoordinator {
    pub(super) fn initial_replication_factor(&self, collection: &str, members: usize) -> usize {
        self.tiering_policies
            .read()
            .get(collection)
            .and_then(|p| p.replication_factor)
            .map(usize::from)
            .unwrap_or_else(|| self.config.replication_factor.clamp(1, members))
    }
    pub(super) fn is_peer_witness(&self, node_id: &str) -> bool {
        let normalized = node_id.strip_prefix("CN=").unwrap_or(node_id);
        if normalized == self.config.node_id && !self.supervisor.boots_data_plane() {
            return true;
        }
        if self
            .peers
            .read()
            .get(normalized)
            .is_some_and(|peer| peer.is_witness)
        {
            return true;
        }
        if self
            .config
            .peers
            .iter()
            .any(|peer| peer.node_id == normalized && peer.is_witness)
        {
            return true;
        }
        self.supervisor.remote_peers().iter().any(|peer| {
            peer.id == normalized
                && matches!(peer.kind, crate::replication::election::MemberKind::Witness)
        })
    }
    pub(super) fn reject_witness_range_placement(
        &self,
        range: &WireRangeOwnership,
    ) -> Result<(), String> {
        if self.is_peer_witness(&range.owner_id) {
            return Err(format!(
                "cannot place witness member `{}` as owner for `{}` range {}",
                range.owner_id, range.collection, range.range_id
            ));
        }
        for mirror_id in &range.hot_mirror_replicas {
            if self.is_peer_witness(mirror_id) {
                return Err(format!(
                    "cannot place witness member `{mirror_id}` as hot-mirror replica for `{}` range {}",
                    range.collection, range.range_id
                ));
            }
        }
        Ok(())
    }
    pub(crate) async fn guard_placement_proposal(
        &self,
        payload: &[u8],
    ) -> Result<Option<tokio::sync::MutexGuard<'_, ()>>, String> {
        use ClusterCatalogEvent::{
            BeginDrainMember, EstablishCollection, EstablishPartitionedCollection, FailoverRanges,
            ForceRemoveMember, RemoveMember, SetTieringPolicy, UpdateRange,
        };
        let proposal = match serde_json::from_slice::<ClusterCatalogEvent>(payload) {
            Ok(ClusterCatalogEvent::RegisterPeers { .. })
                if self.supervisor.inventory_id().is_some() =>
            {
                return Err("managed clusters require individual admission".into());
            }
            Ok(ClusterCatalogEvent::JoinMember { peer }) => {
                if self.supervisor.inventory_id().is_some() {
                    self.check_inventory_peer(&peer)?;
                }
                if !peer.failure_domains.is_empty() {
                    crate::cluster::failure_domain::FailureDomainMap::from_map(
                        peer.failure_domains,
                    )
                    .map_err(|err| err.to_string())?;
                }
                return Ok(None);
            }
            Ok(UpdateRange { range }) => FailoverRanges {
                ranges: vec![range],
            },
            Ok(
                event @ (SetTieringPolicy { .. }
                | EstablishCollection { .. }
                | EstablishPartitionedCollection { .. }
                | FailoverRanges { .. }
                | BeginDrainMember { .. }
                | RemoveMember { .. }
                | ForceRemoveMember { .. }),
            ) => event,
            _ => return Ok(None),
        };
        let guard = self.placement_proposal.lock().await;
        self.sync_from_supervisor_log();
        let spread_key = self
            .config
            .spread_key
            .as_ref()
            .map(crate::cluster::failure_domain::SpreadLevel::as_key);
        if let FailoverRanges { ranges } = proposal {
            let active = self.active_backfills.lock();
            let catalog = self.catalog.read();
            let domains = self.failure_domains.read();
            let draining = self.draining_peers.read();
            for range in ranges {
                self.reject_witness_range_placement(&range)?;
                let id = CollectionId::new(&range.collection).map_err(|e| e.to_string())?;
                let current = catalog
                    .range(&id, RangeId::new(range.range_id))
                    .ok_or("missing predecessor for range update")?;
                if current.version().value().checked_add(1) != Some(range.catalog_version) {
                    return Err("stale placement proposal".into());
                }
                if active.contains(&(
                    range.owner_id.clone(),
                    range.collection.clone(),
                    range.range_id,
                )) {
                    return Err("cannot transfer ownership to an active backfill target".into());
                }
                let prev_owner = node_id_from_identity(current.owner());
                if range.owner_id != prev_owner && draining.contains(&range.owner_id) {
                    return Err(format!(
                        "cannot transfer ownership of `{}` range {} to draining member `{}`",
                        range.collection, range.range_id, range.owner_id
                    ));
                }
                for mirror_id in &range.hot_mirror_replicas {
                    if draining.contains(mirror_id)
                        && current.role_of(&node_identity_for_id(mirror_id)) == RangeRole::NoCopy
                    {
                        return Err(format!(
                            "cannot add draining member `{mirror_id}` as mirror for `{}` range {}",
                            range.collection, range.range_id
                        ));
                    }
                }
                if let Some(key) = spread_key {
                    if range.hot_mirror_replicas.len() >= current.hot_mirror_replicas().len() {
                        let mut seen_domains = BTreeSet::new();
                        for holder in std::iter::once(range.owner_id.as_str())
                            .chain(range.hot_mirror_replicas.iter().map(String::as_str))
                        {
                            let Some(val) = domains.domain_value(holder, key) else {
                                return Err(format!(
                                    "range update for `{}` range {} includes member `{holder}` without `{key}` failure domain",
                                    range.collection, range.range_id
                                ));
                            };
                            if !seen_domains.insert(val) {
                                return Err(format!(
                                    "range update for `{}` range {} co-locates replicas in `{key}={val}`",
                                    range.collection, range.range_id
                                ));
                            }
                        }
                    }
                }
            }
            return Ok(Some(guard));
        }
        let draining = self.draining_peers.read().clone();
        let members = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && !draining.contains(&p.node_id))
            .count();
        match proposal {
            BeginDrainMember { node_id } => {
                if node_id.trim().is_empty() || !self.peers.read().contains_key(&node_id) {
                    return Err(format!("member `{node_id}` is not a cluster member"));
                }
                let views = self.member_layout_views();
                let max_placed_rf = self.max_placed_replication_factor();
                crate::cluster::failure_domain::validate_drain_feasibility(
                    &views,
                    &node_id,
                    max_placed_rf,
                    spread_key,
                )
                .map_err(|err| err.to_string())?;
            }
            RemoveMember { node_id } => {
                let mut membership = self.membership_catalog_snapshot();
                let catalog = self.catalog.read();
                crate::cluster::drain::commit_drain_removal(
                    &node_identity_for_id(&node_id),
                    &mut membership,
                    &catalog,
                )
                .map_err(|err| err.to_string())?;
            }
            ForceRemoveMember {
                node_id,
                operator,
                reason,
                promoted_ranges,
                replica_drops,
            } => {
                crate::cluster::drain::ForceRemoveOrder::new(
                    crate::cluster::drain::ForceCapability::granted(operator),
                    node_identity_for_id(&node_id),
                    reason,
                )
                .map_err(|err| err.to_string())?;
                if !self.peers.read().contains_key(&node_id) {
                    return Err(format!("member `{node_id}` is not a cluster member"));
                }
                let catalog = self.catalog.read();
                for range in promoted_ranges.iter().chain(replica_drops.iter()) {
                    self.reject_witness_range_placement(range)?;
                    let id = CollectionId::new(&range.collection).map_err(|e| e.to_string())?;
                    let current = catalog
                        .range(&id, RangeId::new(range.range_id))
                        .ok_or("missing predecessor for force-remove range update")?;
                    if current.version().value().checked_add(1) != Some(range.catalog_version) {
                        return Err("stale placement proposal".into());
                    }
                }
            }
            SetTieringPolicy { policy } => {
                policy.validate()?;
                if let Some(rf) = policy.replication_factor.map(usize::from) {
                    if rf > members {
                        return Err(format!(
                            "replication_factor {rf} requires {rf} data members, only {members} configured"
                        ));
                    }
                    if let Some(key) = spread_key {
                        crate::cluster::failure_domain::validate_collection_placement(
                            &self.member_layout_views(),
                            rf,
                            Some(key),
                            None,
                        )
                        .map_err(|err| err.to_string())?;
                    }
                    let id = CollectionId::new(&policy.collection).map_err(|e| e.to_string())?;
                    if self
                        .catalog
                        .read()
                        .ranges_for(&id)
                        .any(|range| range.placement().replication_factor() != rf)
                    {
                        return Err(format!(
                            "cannot change replication_factor for already placed collection `{id}`"
                        ));
                    }
                }
            }
            EstablishCollection {
                collection, ranges, ..
            } => {
                let (local_colocation, local_policy) = {
                    let store = self.placement_policies.read();
                    let colocation = store
                        .resolve_colocation_root("default", &collection)
                        .map_err(|err| err.to_string())?;
                    let has_policy = store.database_policy("default").is_some()
                        || store.collection_policy("default", &collection).is_some();
                    let policy = if has_policy {
                        Some(
                            store
                                .resolve_effective_policy("default", &collection, None)
                                .map_err(|err| err.to_string())?,
                        )
                    } else {
                        None
                    };
                    (colocation, policy)
                };
                if local_colocation.is_some() || local_policy.is_some() {
                    let live_views = self.live_member_layout_views();
                    self.validate_proposed_collection_placement(
                        &collection,
                        &ranges,
                        &[],
                        local_colocation.as_deref(),
                        local_policy.as_ref(),
                        &BTreeMap::new(),
                        &live_views,
                        &draining,
                        members,
                        spread_key,
                    )?;
                } else {
                    let rf = if spread_key.is_some() {
                        self.tiering_policies
                            .read()
                            .get(&collection)
                            .and_then(|p| p.replication_factor)
                            .map(usize::from)
                            .unwrap_or_else(|| self.config.replication_factor.max(1))
                    } else {
                        self.initial_replication_factor(&collection, members)
                    };
                    if rf > members
                        || ranges.iter().any(|r| {
                            usize::from(r.replication_factor) != rf
                                || r.hot_mirror_replicas.len() + 1 != rf
                        })
                    {
                        return Err(format!(
                            "placement for `{collection}` must match replication_factor {rf} on the leader"
                        ));
                    }
                    for r in &ranges {
                        self.reject_witness_range_placement(r)?;
                        for holder in std::iter::once(r.owner_id.as_str())
                            .chain(r.hot_mirror_replicas.iter().map(String::as_str))
                        {
                            if draining.contains(holder) {
                                return Err(format!(
                                    "placement for `{collection}` range {} targets draining member `{holder}`",
                                    r.range_id
                                ));
                            }
                        }
                    }
                    if let Some(key) = spread_key {
                        crate::cluster::failure_domain::validate_collection_placement(
                            &self.member_layout_views(),
                            rf,
                            Some(key),
                            None,
                        )
                        .map_err(|err| err.to_string())?;
                        let domains = self.failure_domains.read();
                        for r in &ranges {
                            let mut seen_domains = BTreeSet::new();
                            for holder in std::iter::once(r.owner_id.as_str())
                                .chain(r.hot_mirror_replicas.iter().map(String::as_str))
                            {
                                let Some(val) = domains.domain_value(holder, key) else {
                                    return Err(format!(
                                        "placement for `{collection}` range {} includes member `{holder}` without `{key}` failure domain",
                                        r.range_id
                                    ));
                                };
                                if !seen_domains.insert(val) {
                                    return Err(format!(
                                        "placement for `{collection}` range {} co-locates replicas in `{key}={val}`",
                                        r.range_id
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            EstablishPartitionedCollection {
                collection,
                ranges,
                range_metadata,
                colocated_with,
                effective_policy,
                partition_policies,
                ..
            } => {
                let live_views = self.live_member_layout_views();
                self.validate_proposed_collection_placement(
                    &collection,
                    &ranges,
                    &range_metadata,
                    colocated_with.as_deref(),
                    effective_policy.as_ref(),
                    &partition_policies,
                    &live_views,
                    &draining,
                    members,
                    spread_key,
                )?;
            }
            _ => unreachable!(),
        }
        Ok(Some(guard))
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn validate_proposed_collection_placement(
        &self,
        collection: &str,
        ranges: &[WireRangeOwnership],
        range_metadata: &[WireRangePartitionMeta],
        colocated_with: Option<&str>,
        effective_policy: Option<&crate::cluster::placement_policy::EffectivePlacementPolicy>,
        partition_policies: &BTreeMap<
            String,
            crate::cluster::placement_policy::EffectivePlacementPolicy,
        >,
        live_views: &[crate::cluster::failure_domain::MemberLayoutView],
        draining: &BTreeSet<String>,
        members: usize,
        cluster_spread_key: Option<&str>,
    ) -> Result<(), String> {
        if ranges.is_empty() {
            return Err(format!(
                "placement for `{collection}` must include >= 1 range"
            ));
        }
        let views_by_id: BTreeMap<&str, &crate::cluster::failure_domain::MemberLayoutView> =
            live_views.iter().map(|v| (v.node_id.as_str(), v)).collect();
        let meta_by_id: BTreeMap<u64, &WireRangePartitionMeta> =
            range_metadata.iter().map(|m| (m.range_id, m)).collect();
        for r in ranges {
            self.reject_witness_range_placement(r)?;
            for holder in std::iter::once(r.owner_id.as_str())
                .chain(r.hot_mirror_replicas.iter().map(String::as_str))
            {
                if draining.contains(holder) {
                    return Err(format!(
                        "placement for `{collection}` range {} targets draining member `{holder}`",
                        r.range_id
                    ));
                }
                let Some(view) = views_by_id.get(holder) else {
                    return Err(format!(
                        "placement for `{collection}` range {} targets unknown member `{holder}`",
                        r.range_id
                    ));
                };
                if !view.is_active_data_member() {
                    return Err(format!(
                        "placement for `{collection}` range {} targets inactive or witness member `{holder}`",
                        r.range_id
                    ));
                }
            }
        }
        let validate_range_against_policy =
            |r: &WireRangeOwnership,
             policy: &crate::cluster::placement_policy::EffectivePlacementPolicy|
             -> Result<(), String> {
                crate::cluster::placement_policy::validate_policy_against_topology(
                    policy, live_views,
                )
                .map_err(|err| err.to_string())?;
                let total_copies = 1usize.saturating_add(r.hot_mirror_replicas.len());
                if total_copies < policy.replication_factor() {
                    return Err(format!(
                        "placement for `{collection}` range {} has {total_copies} copies, below policy RF {}",
                        r.range_id,
                        policy.replication_factor()
                    ));
                }
                let owner_view = views_by_id
                    .get(r.owner_id.as_str())
                    .copied()
                    .ok_or_else(|| format!("unknown owner `{}`", r.owner_id))?;
                if let Some(fixed_home) = policy.fixed_home.as_deref() {
                    if owner_view.failure_domains.region() != Some(fixed_home) {
                        return Err(format!(
                            "placement for `{collection}` range {} owner `{}` is outside fixed_home {fixed_home:?}",
                            r.range_id, r.owner_id
                        ));
                    }
                }
                if let Some(owner_region) = owner_view.failure_domains.region() {
                    if !policy.is_owner_region_permitted(owner_region) {
                        return Err(format!(
                            "placement for `{collection}` range {} owner region {owner_region:?} is not permitted by policy",
                            r.range_id
                        ));
                    }
                } else if policy.owner_regions.is_some() || policy.replica_regions.is_some() {
                    return Err(format!(
                        "placement for `{collection}` range {} owner `{}` lacks region label required by residency policy",
                        r.range_id, r.owner_id
                    ));
                }
                let mut copy_views = Vec::with_capacity(total_copies);
                copy_views.push(owner_view);
                for mirror_id in &r.hot_mirror_replicas {
                    let mirror_view = views_by_id
                        .get(mirror_id.as_str())
                        .copied()
                        .ok_or_else(|| format!("unknown mirror `{mirror_id}`"))?;
                    if let Some(reg) = mirror_view.failure_domains.region() {
                        if !policy.is_replica_region_permitted(reg) {
                            return Err(format!(
                                "placement for `{collection}` range {} mirror region {reg:?} is not permitted by policy",
                                r.range_id
                            ));
                        }
                    } else if policy.replica_regions.is_some() {
                        return Err(format!(
                            "placement for `{collection}` range {} mirror `{mirror_id}` lacks region label required by residency policy",
                            r.range_id
                        ));
                    }
                    copy_views.push(mirror_view);
                }
                let covered_regions: BTreeSet<&str> = copy_views
                    .iter()
                    .filter_map(|v| v.failure_domains.region())
                    .collect();
                if policy.min_regions > 1 && covered_regions.len() < policy.min_regions {
                    return Err(format!(
                        "placement for `{collection}` range {} spans {} regions, below min_regions {}",
                        r.range_id,
                        covered_regions.len(),
                        policy.min_regions
                    ));
                }
                if let Some(required) = policy.required_regions.as_ref() {
                    for req_region in required {
                        if !covered_regions.contains(req_region.as_str()) {
                            return Err(format!(
                                "placement for `{collection}` range {} does not cover required region {req_region:?}",
                                r.range_id
                            ));
                        }
                    }
                }
                if let Some(spread) = policy.spread_level() {
                    let key = spread.as_key();
                    let mut seen = BTreeSet::new();
                    for v in &copy_views {
                        let Some(val) = v.failure_domains.domain_value(key) else {
                            return Err(format!(
                                "placement for `{collection}` range {} member `{}` missing `{key}` failure domain",
                                r.range_id, v.node_id
                            ));
                        };
                        if !seen.insert(val) {
                            return Err(format!(
                                "placement for `{collection}` range {} co-locates copies in `{key}={val}`",
                                r.range_id
                            ));
                        }
                    }
                }
                Ok(())
            };
        if let Some(anchor_name) = colocated_with {
            let anchor_id = CollectionId::new(anchor_name).map_err(|e| e.to_string())?;
            let mut anchor_ranges: Vec<RangeOwnership> = self
                .catalog
                .read()
                .ranges_for(&anchor_id)
                .cloned()
                .collect();
            if anchor_ranges.is_empty() {
                return Err(format!(
                    "cannot colocate `{collection}` with `{anchor_name}`: anchor collection has no placed ranges"
                ));
            }
            anchor_ranges
                .sort_unstable_by(crate::cluster::ownership::cmp_range_ownership_by_bounds);
            if anchor_ranges.len() != ranges.len() {
                return Err(format!(
                    "cannot colocate `{collection}` with `{anchor_name}`: anchor has {} ranges, proposed {}",
                    anchor_ranges.len(),
                    ranges.len()
                ));
            }
            for (r, anchor) in ranges.iter().zip(anchor_ranges.iter()) {
                let anchor_owner = node_id_from_identity(anchor.owner());
                let anchor_mirrors: BTreeSet<String> = anchor
                    .hot_mirror_replicas()
                    .iter()
                    .map(node_id_from_identity)
                    .collect();
                let proposed_mirrors: BTreeSet<&String> = r.hot_mirror_replicas.iter().collect();
                let mirrors_match = r.hot_mirror_replicas.len() == anchor_mirrors.len()
                    && proposed_mirrors.len() == anchor_mirrors.len()
                    && anchor_mirrors.iter().all(|m| proposed_mirrors.contains(m));
                if r.owner_id != anchor_owner || !mirrors_match {
                    return Err(format!(
                        "colocated placement for `{collection}` range {} does not match anchor `{anchor_name}` range {}",
                        r.range_id,
                        anchor.range_id()
                    ));
                }
                let pid = meta_by_id
                    .get(&r.range_id)
                    .and_then(|m| m.logical_partition_id.as_deref())
                    .or_else(|| anchor.logical_partition_id());
                if let Some(policy) = pid
                    .and_then(|p| partition_policies.get(p))
                    .or(effective_policy)
                {
                    validate_range_against_policy(r, policy)?;
                }
            }
            return Ok(());
        }
        if effective_policy.is_some() || !partition_policies.is_empty() {
            for r in ranges {
                let pid = meta_by_id
                    .get(&r.range_id)
                    .and_then(|m| m.logical_partition_id.as_deref());
                if let Some(policy) = pid
                    .and_then(|p| partition_policies.get(p))
                    .or(effective_policy)
                {
                    if usize::from(r.replication_factor) != policy.replication_factor()
                        || r.hot_mirror_replicas.len() + 1 != policy.replication_factor()
                    {
                        return Err(format!(
                            "placement for `{collection}` range {} must match policy replication_factor {}",
                            r.range_id,
                            policy.replication_factor()
                        ));
                    }
                    validate_range_against_policy(r, policy)?;
                }
            }
            return Ok(());
        }
        let rf = if cluster_spread_key.is_some() {
            self.tiering_policies
                .read()
                .get(collection)
                .and_then(|p| p.replication_factor)
                .map(usize::from)
                .unwrap_or_else(|| self.config.replication_factor.max(1))
        } else {
            self.initial_replication_factor(collection, members)
        };
        if rf > members
            || ranges.iter().any(|r| {
                usize::from(r.replication_factor) != rf || r.hot_mirror_replicas.len() + 1 != rf
            })
        {
            return Err(format!(
                "placement for `{collection}` must match replication_factor {rf} on the leader"
            ));
        }
        if let Some(key) = cluster_spread_key {
            crate::cluster::failure_domain::validate_collection_placement(
                live_views,
                rf,
                Some(key),
                None,
            )
            .map_err(|err| err.to_string())?;
            let domains = self.failure_domains.read();
            for r in ranges {
                let mut seen_domains = BTreeSet::new();
                for holder in std::iter::once(r.owner_id.as_str())
                    .chain(r.hot_mirror_replicas.iter().map(String::as_str))
                {
                    let Some(val) = domains.domain_value(holder, key) else {
                        return Err(format!(
                            "placement for `{collection}` range {} includes member `{holder}` without `{key}` failure domain",
                            r.range_id
                        ));
                    };
                    if !seen_domains.insert(val) {
                        return Err(format!(
                            "placement for `{collection}` range {} co-locates replicas in `{key}={val}`",
                            r.range_id
                        ));
                    }
                }
            }
        }
        Ok(())
    }
    pub async fn set_tiering_policy(
        self: &Arc<Self>,
        mut policy: WireTieringPolicy,
    ) -> RedDBResult<WireTieringPolicy> {
        policy.collection = policy.collection.trim().to_string();
        policy.validate().map_err(RedDBError::InvalidOperation)?;
        let event = ClusterCatalogEvent::SetTieringPolicy {
            policy: policy.clone(),
        };
        let payload =
            serde_json::to_vec(&event).map_err(|e| RedDBError::Internal(e.to_string()))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "cluster failed to commit SetTieringPolicy: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= reply.index {
                return Ok(policy);
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Internal(
                    "tiering policy committed but local catalog has not caught up".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    pub fn set_tiering_policy_blocking(
        self: &Arc<Self>,
        policy: WireTieringPolicy,
    ) -> RedDBResult<WireTieringPolicy> {
        self.block_on_cluster(self.set_tiering_policy(policy))?
    }
    pub async fn ensure_collection_placed(
        self: &Arc<Self>,
        collection: &str,
        shard_column: &str,
    ) -> RedDBResult<()> {
        self.ensure_collection_placed_with_options(collection, shard_column, None)
            .await
    }
    pub async fn ensure_collection_placed_with_options(
        self: &Arc<Self>,
        collection: &str,
        shard_column: &str,
        time_bucket_ns: Option<u64>,
    ) -> RedDBResult<()> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        if self.catalog.read().ranges_for(&coll_id).next().is_some() {
            self.shard_columns
                .write()
                .entry(collection.to_string())
                .or_insert_with(|| shard_column.to_string());
            if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
                self.hypertable_time_buckets
                    .write()
                    .entry(collection.to_string())
                    .or_insert(interval);
            }
            if self
                .partition_catalog
                .read()
                .collection_spec(collection)
                .is_none()
            {
                if let Some(scheme) = self
                    .collection_partition_schemes
                    .read()
                    .get(collection)
                    .cloned()
                {
                    let placed: Vec<RangeOwnership> =
                        self.catalog.read().ranges_for(&coll_id).cloned().collect();
                    if let Some((spec, mappings)) =
                        self.build_partition_mappings_for_existing_ranges(&scheme, &placed)
                    {
                        let _ = self
                            .partition_catalog
                            .write()
                            .register_collection(collection, spec, mappings);
                        self.publish_topology_snapshot();
                    }
                }
            }
            return Ok(());
        }
        let colocation_root = self
            .placement_policies
            .read()
            .resolve_colocation_root("default", collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let pre_registered_catalog = {
            let pc = self.partition_catalog.read();
            match (
                pc.collection_spec(collection),
                pc.collection_ranges(collection),
            ) {
                (Some(spec), Some(ranges)) => Some((spec.clone(), ranges.to_vec())),
                _ => None,
            }
        };
        let registered_scheme = self
            .collection_partition_schemes
            .read()
            .get(collection)
            .cloned();
        let has_db_or_coll_policy = {
            let store = self.placement_policies.read();
            store.database_policy("default").is_some()
                || store.collection_policy("default", collection).is_some()
        };
        if colocation_root.is_some()
            || has_db_or_coll_policy
            || pre_registered_catalog.is_some()
            || registered_scheme.is_some()
        {
            return self
                .ensure_collection_placed_with_policy_or_partitioning(
                    &coll_id,
                    collection,
                    shard_column,
                    time_bucket_ns,
                    colocation_root,
                    pre_registered_catalog,
                    registered_scheme,
                )
                .await;
        }
        let draining = self.draining_peers.read().clone();
        let data_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && !draining.contains(&p.node_id))
            .cloned()
            .collect();
        if data_peers.is_empty() {
            return Err(RedDBError::InvalidConfig(
                "cluster has no active non-draining data members configured".into(),
            ));
        }
        let member_count = data_peers.len();
        let num_ranges = if self.config.ranges_per_collection > 0 {
            self.config.ranges_per_collection
        } else {
            member_count.max(1)
        }
        .clamp(1, usize::from(PRODUCTION_HASH_SLOT_COUNT));
        let spread_key = self
            .config
            .spread_key
            .as_ref()
            .map(crate::cluster::failure_domain::SpreadLevel::as_key);
        let rf = if spread_key.is_some() {
            self.tiering_policies
                .read()
                .get(collection)
                .and_then(|p| p.replication_factor)
                .map(usize::from)
                .unwrap_or_else(|| self.config.replication_factor.max(1))
        } else {
            self.initial_replication_factor(collection, member_count)
        };
        if rf > member_count {
            return Err(RedDBError::InvalidConfig(format!(
                "replication_factor {rf} for `{collection}` exceeds {member_count} data members"
            )));
        }
        let strict_views = if let Some(key) = spread_key {
            let views = self.member_layout_views();
            crate::cluster::failure_domain::validate_collection_placement(
                &views,
                rf,
                Some(key),
                None,
            )
            .map_err(|err| {
                RedDBError::InvalidConfig(format!("cannot place `{collection}`: {err}"))
            })?;
            Some(views)
        } else {
            None
        };
        let disk_pressured = self.disk_pressured_peers();
        let owner_peers = Self::select_initial_owner_peers(&data_peers, &disk_pressured);
        let owner_count = owner_peers.len();
        let first_owner = self.catalog.read().range_count() % owner_count;
        let mut wire_ranges = Vec::with_capacity(num_ranges);
        for idx in 0..num_ranges {
            let slot_start =
                ((idx as u32 * u32::from(PRODUCTION_HASH_SLOT_COUNT)) / num_ranges as u32) as u16;
            let slot_end = if idx + 1 == num_ranges {
                PRODUCTION_HASH_SLOT_COUNT
            } else {
                (((idx + 1) as u32 * u32::from(PRODUCTION_HASH_SLOT_COUNT)) / num_ranges as u32)
                    as u16
            };
            let owner_idx = (first_owner + idx) % owner_count;
            let owner_id = owner_peers[owner_idx].node_id.clone();
            let replicas = if let (Some(key), Some(views)) = (spread_key, strict_views.as_deref()) {
                crate::cluster::failure_domain::select_strict_spread_mirrors(
                    &owner_id,
                    views,
                    rf,
                    Some(key),
                    None,
                )
                .map_err(|err| {
                    RedDBError::InvalidConfig(format!(
                        "cannot satisfy strict `{key}` spread for `{collection}` range {}: {err}",
                        idx + 1
                    ))
                })?
            } else {
                let candidates =
                    Self::ordered_mirror_candidates(&data_peers, &owner_id, &disk_pressured);
                let domains = self.failure_domains.read();
                let chosen = domains.mirrors(&owner_id, candidates.into_iter(), rf - 1);
                if idx == 0
                    && chosen.iter().enumerate().any(|(i, id)| {
                        let prior = std::iter::once(owner_id.as_str())
                            .chain(chosen[..i].iter().map(String::as_str));
                        domains.occupied(id, prior)
                    })
                {
                    tracing::warn!(
                        collection,
                        rf,
                        "not enough distinct failure domains for all copies"
                    );
                }
                chosen
            };
            wire_ranges.push(WireRangeOwnership {
                collection: collection.to_string(),
                range_id: (idx + 1) as u64,
                shard_key_mode: "hash".to_string(),
                slot_start,
                slot_end,
                owner_id,
                hot_mirror_replicas: replicas,
                replication_factor: rf as u16,
                ownership_epoch: 1,
                catalog_version: 1,
            });
        }
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: collection.to_string(),
            shard_column: shard_column.to_string(),
            shard_key_mode: "hash".to_string(),
            ranges: wire_ranges,
            time_bucket_ns,
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize catalog event: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose collection placement: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "collection placement not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.catalog.read().ranges_for(&coll_id).next().is_some() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        Ok(())
    }
    pub(super) fn slot_bounds_for_span(
        slot_start: u16,
        slot_end: u16,
    ) -> Result<RangeBounds, String> {
        let lower = if slot_start == 0 {
            RangeBound::Min
        } else {
            RangeBound::key(slot_start.to_be_bytes())
        };
        let upper = if slot_end >= PRODUCTION_HASH_SLOT_COUNT {
            RangeBound::Max
        } else {
            RangeBound::key(slot_end.to_be_bytes())
        };
        RangeBounds::new(lower, upper).map_err(|err| err.to_string())
    }
    pub(super) fn synthetic_slot_span(idx: usize, total: usize) -> (u16, u16) {
        let total_u32 = u32::try_from(total.max(1)).unwrap_or(u32::MAX);
        let idx_u32 = u32::try_from(idx).unwrap_or(0);
        let slots = u32::from(PRODUCTION_HASH_SLOT_COUNT);
        let start = u16::try_from((idx_u32.saturating_mul(slots)) / total_u32).unwrap_or(0);
        let end = if idx.saturating_add(1) >= total {
            PRODUCTION_HASH_SLOT_COUNT
        } else {
            u16::try_from(((idx_u32.saturating_add(1)).saturating_mul(slots)) / total_u32)
                .unwrap_or(PRODUCTION_HASH_SLOT_COUNT)
        };
        if start < end {
            (start, end)
        } else {
            (
                start.min(PRODUCTION_HASH_SLOT_COUNT.saturating_sub(1)),
                PRODUCTION_HASH_SLOT_COUNT,
            )
        }
    }
    pub(super) fn is_ordered_partition_spec(
        spec: &crate::cluster::partitioning::PartitionSpec,
    ) -> bool {
        use crate::cluster::partitioning::PartitionSpec;
        match spec {
            PartitionSpec::Hash { .. } => false,
            PartitionSpec::Range { .. } | PartitionSpec::List { .. } => true,
            PartitionSpec::Composite { scheme, .. } => {
                scheme.list_level().is_some() || scheme.time_range_level().is_some()
            }
        }
    }
    pub(super) fn build_partition_mappings_for_existing_ranges(
        &self,
        scheme: &crate::cluster::partitioning::CompositePartitionScheme,
        placed: &[RangeOwnership],
    ) -> Option<(
        crate::cluster::partitioning::PartitionSpec,
        Vec<crate::cluster::partitioning::PartitionRangeMapping>,
    )> {
        use crate::cluster::partitioning::{
            PartitionRangeMapping, PartitionSpec, PhysicalRangeBinding,
        };
        if placed.is_empty() {
            return None;
        }
        if scheme.list_level().is_none() && scheme.time_range_level().is_none() {
            let (col, _) = scheme.hash_level()?;
            let bucket_count = u16::try_from(placed.len()).ok()?;
            let mut mappings = Vec::with_capacity(placed.len());
            for range in placed {
                let wire = WireRangeOwnership::from_range(range);
                let binding = PhysicalRangeBinding {
                    range_id: wire.range_id,
                    owner_id: wire.owner_id,
                    epoch: wire.ownership_epoch.max(1),
                    slot_start: wire.slot_start,
                    slot_end: wire.slot_end,
                };
                mappings.push(PartitionRangeMapping::for_hash_binding(&binding).ok()?);
            }
            return Some((
                PartitionSpec::Hash {
                    column: col.to_owned(),
                    bucket_count,
                },
                mappings,
            ));
        }
        let (_, _, built_spec, mut built_mappings) =
            self.build_specs_and_mappings_from_scheme(scheme).ok()?;
        if built_mappings.len() != placed.len() {
            return None;
        }
        let mut sorted_placed: Vec<&RangeOwnership> = placed.iter().collect();
        sorted_placed
            .sort_unstable_by(crate::cluster::ownership::cmp_range_ownership_ref_by_bounds);
        for (idx, mapping) in built_mappings.iter_mut().enumerate() {
            let matched = sorted_placed
                .iter()
                .copied()
                .find(|r| r.range_bounds().unwrap_or_else(|| r.bounds()) == &mapping.range_bounds)
                .or_else(|| sorted_placed.get(idx).copied())?;
            mapping.range_id = matched.range_id().value();
            mapping.owner_id = node_id_from_identity(matched.owner());
            mapping.epoch = matched.epoch().value().max(1);
        }
        Some((built_spec, built_mappings))
    }
    pub(super) fn build_specs_and_mappings_from_scheme(
        &self,
        scheme: &crate::cluster::partitioning::CompositePartitionScheme,
    ) -> RedDBResult<(
        ShardKeyMode,
        Vec<crate::cluster::placement::PlannedRangeSpec>,
        crate::cluster::partitioning::PartitionSpec,
        Vec<crate::cluster::partitioning::PartitionRangeMapping>,
    )> {
        use crate::cluster::partitioning::{
            hash_bucket_slot_span, CompositeKeyPrefix, LogicalPartitionId, PartitionRangeMapping,
            PartitionSpec, PhysicalRangeBinding, DEFAULT_LIST_GROUP,
        };
        use crate::cluster::placement::PlannedRangeSpec;
        let list_level = scheme.list_level();
        let time_level = scheme.time_range_level();
        let hash_level = scheme.hash_level();
        if list_level.is_none() && time_level.is_none() {
            let Some((col, bucket_count)) = hash_level else {
                return Err(RedDBError::InvalidOperation(
                    "partition scheme has no valid levels".to_string(),
                ));
            };
            let buckets = bucket_count.clamp(1, PRODUCTION_HASH_SLOT_COUNT);
            let mut specs = Vec::with_capacity(usize::from(buckets));
            let mut mappings = Vec::with_capacity(usize::from(buckets));
            for bucket in 0..buckets {
                let (slot_start, slot_end) = hash_bucket_slot_span(bucket, buckets)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                let range_id = u64::from(bucket) + 1;
                let bounds = Self::slot_bounds_for_span(slot_start, slot_end)
                    .map_err(RedDBError::InvalidOperation)?;
                specs.push(PlannedRangeSpec::new(
                    RangeId::new(range_id),
                    ShardKeyMode::Hash,
                    bounds,
                ));
                let binding = PhysicalRangeBinding {
                    range_id,
                    owner_id: "placeholder".to_owned(),
                    epoch: 1,
                    slot_start,
                    slot_end,
                };
                mappings.push(
                    PartitionRangeMapping::for_hash_binding(&binding)
                        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?,
                );
            }
            return Ok((
                ShardKeyMode::Hash,
                specs,
                PartitionSpec::Hash {
                    column: col.to_owned(),
                    bucket_count: buckets,
                },
                mappings,
            ));
        }
        let catalog_entries: Vec<crate::cluster::partitioning::PartitionEntry> = {
            let pc = self.partition_catalog.read();
            if pc.scheme() == scheme && !pc.is_empty() {
                pc.partitions().cloned().collect()
            } else {
                Vec::new()
            }
        };
        if !catalog_entries.is_empty() {
            let mut specs = Vec::new();
            let mut mappings = Vec::new();
            for entry in &catalog_entries {
                for binding in &entry.ranges {
                    let mapping = PartitionRangeMapping::from_composite_binding(
                        entry.logical_partition_id.clone(),
                        &entry.prefix,
                        binding,
                    )
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                    let spec = PlannedRangeSpec::new(
                        RangeId::new(mapping.range_id),
                        ShardKeyMode::Ordered,
                        mapping.range_bounds.clone(),
                    )
                    .with_range_bounds(mapping.range_bounds.clone())
                    .with_logical_partition_id(entry.logical_partition_id.as_str());
                    specs.push(spec);
                    mappings.push(mapping);
                }
            }
            return Ok((
                ShardKeyMode::Ordered,
                specs,
                PartitionSpec::from_composite(scheme.clone()),
                mappings,
            ));
        }
        if let (Some((list_col, groups, allow_default)), None, None) =
            (list_level, time_level, hash_level)
        {
            let mut group_names: Vec<String> = groups.keys().cloned().collect();
            if allow_default {
                group_names.push(DEFAULT_LIST_GROUP.to_owned());
            }
            let mut specs = Vec::with_capacity(group_names.len());
            let mut mappings = Vec::with_capacity(group_names.len());
            for (idx, group) in group_names.into_iter().enumerate() {
                let range_id = u64::try_from(idx + 1).unwrap_or(u64::MAX);
                let pid = LogicalPartitionId::new(group.clone())
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                let mapping = PartitionRangeMapping::for_list_group(
                    range_id,
                    pid,
                    "placeholder",
                    1,
                    group.clone(),
                    None,
                )
                .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                let spec = PlannedRangeSpec::new(
                    RangeId::new(range_id),
                    ShardKeyMode::Ordered,
                    mapping.range_bounds.clone(),
                )
                .with_range_bounds(mapping.range_bounds.clone())
                .with_logical_partition_id(group);
                specs.push(spec);
                mappings.push(mapping);
            }
            return Ok((
                ShardKeyMode::Ordered,
                specs,
                PartitionSpec::List {
                    column: list_col.to_owned(),
                    groups: groups.clone(),
                    allow_default,
                    has_null_partition: false,
                },
                mappings,
            ));
        }
        if let (Some((_, groups, allow_default)), None, Some((_, bucket_count))) =
            (list_level, time_level, hash_level)
        {
            let buckets = bucket_count.clamp(1, PRODUCTION_HASH_SLOT_COUNT);
            let mut group_names: Vec<String> = groups.keys().cloned().collect();
            if allow_default {
                group_names.push(DEFAULT_LIST_GROUP.to_owned());
            }
            let mut specs =
                Vec::with_capacity(group_names.len().saturating_mul(usize::from(buckets)));
            let mut mappings = Vec::with_capacity(specs.capacity());
            let mut next_range_id = 1u64;
            for group in group_names {
                let pid = LogicalPartitionId::new(group.clone())
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                let prefix = CompositeKeyPrefix {
                    list_group: Some(group.clone()),
                    window_start_ns: None,
                    window_end_ns: None,
                    hash_slot: None,
                };
                for bucket in 0..buckets {
                    let (slot_start, slot_end) = hash_bucket_slot_span(bucket, buckets)
                        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                    let range_id = next_range_id;
                    next_range_id = next_range_id.saturating_add(1);
                    let binding = PhysicalRangeBinding {
                        range_id,
                        owner_id: "placeholder".to_owned(),
                        epoch: 1,
                        slot_start,
                        slot_end,
                    };
                    let mapping = PartitionRangeMapping::from_composite_binding(
                        pid.clone(),
                        &prefix,
                        &binding,
                    )
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                    let spec = PlannedRangeSpec::new(
                        RangeId::new(range_id),
                        ShardKeyMode::Ordered,
                        mapping.range_bounds.clone(),
                    )
                    .with_range_bounds(mapping.range_bounds.clone())
                    .with_logical_partition_id(group.clone());
                    specs.push(spec);
                    mappings.push(mapping);
                }
            }
            return Ok((
                ShardKeyMode::Ordered,
                specs,
                PartitionSpec::from_composite(scheme.clone()),
                mappings,
            ));
        }
        if let (None, Some((range_col, window_ns, retention_cutoff_ns)), None) =
            (list_level, time_level, hash_level)
        {
            let pid = LogicalPartitionId::new("default")
                .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
            let mut mapping =
                PartitionRangeMapping::for_int_range(1, Some(pid), "placeholder", 1, None, None)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
            mapping.int_range = None;
            let spec = PlannedRangeSpec::new(
                RangeId::new(1),
                ShardKeyMode::Ordered,
                mapping.range_bounds.clone(),
            )
            .with_range_bounds(mapping.range_bounds.clone())
            .with_logical_partition_id("default");
            return Ok((
                ShardKeyMode::Ordered,
                vec![spec],
                PartitionSpec::Range {
                    column: range_col.to_owned(),
                    window_ns: Some(window_ns),
                    retention_cutoff_ns,
                    has_null_partition: false,
                },
                vec![mapping],
            ));
        }
        if let Some((_, window_ns, _)) = time_level {
            let buckets = hash_level
                .map(|(_, b)| b.clamp(1, PRODUCTION_HASH_SLOT_COUNT))
                .unwrap_or(1);
            let group_list: Vec<Option<String>> = match list_level {
                Some((_, groups, allow_default)) => {
                    let mut names: Vec<Option<String>> = groups.keys().cloned().map(Some).collect();
                    if allow_default {
                        names.push(Some(DEFAULT_LIST_GROUP.to_owned()));
                    }
                    names
                }
                None => vec![None],
            };
            let mut specs = Vec::new();
            let mut mappings = Vec::new();
            let mut next_range_id = 1u64;
            for group in group_list {
                let label = match &group {
                    Some(g) => format!("{g}:w0"),
                    None => "w0".to_owned(),
                };
                let pid = LogicalPartitionId::new(label.clone())
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                let prefix = CompositeKeyPrefix {
                    list_group: group,
                    window_start_ns: Some(0),
                    window_end_ns: Some(window_ns),
                    hash_slot: None,
                };
                for bucket in 0..buckets {
                    let (slot_start, slot_end) = hash_bucket_slot_span(bucket, buckets)
                        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                    let range_id = next_range_id;
                    next_range_id = next_range_id.saturating_add(1);
                    let binding = PhysicalRangeBinding {
                        range_id,
                        owner_id: "placeholder".to_owned(),
                        epoch: 1,
                        slot_start,
                        slot_end,
                    };
                    let mapping = PartitionRangeMapping::from_composite_binding(
                        pid.clone(),
                        &prefix,
                        &binding,
                    )
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                    let spec = PlannedRangeSpec::new(
                        RangeId::new(range_id),
                        ShardKeyMode::Ordered,
                        mapping.range_bounds.clone(),
                    )
                    .with_range_bounds(mapping.range_bounds.clone())
                    .with_logical_partition_id(label.clone());
                    specs.push(spec);
                    mappings.push(mapping);
                }
            }
            return Ok((
                ShardKeyMode::Ordered,
                specs,
                PartitionSpec::from_composite(scheme.clone()),
                mappings,
            ));
        }
        Err(RedDBError::InvalidOperation(
            "unsupported partition scheme configuration".to_string(),
        ))
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn ensure_collection_placed_with_policy_or_partitioning(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        collection: &str,
        shard_column: &str,
        time_bucket_ns: Option<u64>,
        colocation_root: Option<String>,
        pre_registered_catalog: Option<(
            crate::cluster::partitioning::PartitionSpec,
            Vec<crate::cluster::partitioning::PartitionRangeMapping>,
        )>,
        registered_scheme: Option<crate::cluster::partitioning::CompositePartitionScheme>,
    ) -> RedDBResult<()> {
        use crate::cluster::placement::{plan_collection_placement_with_policy, PlannedRangeSpec};
        let draining = self.draining_peers.read().clone();
        let data_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && !draining.contains(&p.node_id))
            .cloned()
            .collect();
        if data_peers.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "cluster has no active non-draining data members configured".into(),
            ));
        }
        let member_count = data_peers.len();
        let default_num_ranges = if self.config.ranges_per_collection > 0 {
            self.config.ranges_per_collection
        } else {
            member_count.max(1)
        }
        .clamp(1, usize::from(PRODUCTION_HASH_SLOT_COUNT));
        let (mode, planned_specs, mut target_partition_spec, mut target_partition_mappings): (
            ShardKeyMode,
            Vec<PlannedRangeSpec>,
            Option<crate::cluster::partitioning::PartitionSpec>,
            Vec<crate::cluster::partitioning::PartitionRangeMapping>,
        ) = if let Some(ref anchor_name) = colocation_root {
            let anchor_id = CollectionId::new(anchor_name)
                .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
            let mut anchor_ranges: Vec<RangeOwnership> = self
                .catalog
                .read()
                .ranges_for(&anchor_id)
                .cloned()
                .collect();
            if anchor_ranges.is_empty() {
                return Err(RedDBError::InvalidOperation(format!(
                    "cannot colocate collection `{collection}` with `{anchor_name}`: anchor collection has no placed ranges"
                )));
            }
            anchor_ranges
                .sort_unstable_by(crate::cluster::ownership::cmp_range_ownership_by_bounds);
            let mode = anchor_ranges[0].shard_key_mode();
            let mut specs = Vec::with_capacity(anchor_ranges.len());
            for (idx, anchor) in anchor_ranges.iter().enumerate() {
                let range_id = u64::try_from(idx + 1).unwrap_or(u64::MAX);
                let mut spec =
                    PlannedRangeSpec::new(RangeId::new(range_id), mode, anchor.bounds().clone());
                if let Some(rb) = anchor.range_bounds() {
                    spec = spec.with_range_bounds(rb.clone());
                }
                if let Some(pid) = anchor.logical_partition_id() {
                    spec = spec.with_logical_partition_id(pid);
                }
                specs.push(spec);
            }
            let (part_spec, part_maps) = if let Some((s, m)) = pre_registered_catalog {
                (Some(s), m)
            } else if let Some(ref scheme) = registered_scheme {
                let (_, _, built_spec, mut built_maps) =
                    self.build_specs_and_mappings_from_scheme(scheme)?;
                if built_maps.len() == specs.len() {
                    for (idx, mapping) in built_maps.iter_mut().enumerate() {
                        if let Some(matched) = specs.iter().find(|sp| {
                            sp.range_bounds.as_ref().unwrap_or(&sp.bounds) == &mapping.range_bounds
                        }) {
                            mapping.range_id = matched.range_id.value();
                        } else if let Some(sp) = specs.get(idx) {
                            mapping.range_id = sp.range_id.value();
                        }
                    }
                    (Some(built_spec), built_maps)
                } else {
                    (None, Vec::new())
                }
            } else {
                let anchor_part = {
                    let pc = self.partition_catalog.read();
                    match (
                        pc.collection_spec(anchor_name),
                        pc.collection_ranges(anchor_name),
                    ) {
                        (Some(s), Some(m)) if m.len() == specs.len() => {
                            Some((s.clone(), m.to_vec()))
                        }
                        _ => None,
                    }
                };
                if let Some((s, mut m)) = anchor_part {
                    for (idx, mapping) in m.iter_mut().enumerate() {
                        if let Some(matched) = specs.iter().find(|sp| {
                            sp.range_bounds.as_ref().unwrap_or(&sp.bounds) == &mapping.range_bounds
                        }) {
                            mapping.range_id = matched.range_id.value();
                        } else if let Some(sp) = specs.get(idx) {
                            mapping.range_id = sp.range_id.value();
                        }
                    }
                    (Some(s), m)
                } else {
                    (None, Vec::new())
                }
            };
            (mode, specs, part_spec, part_maps)
        } else if let Some((spec, existing_mappings)) = pre_registered_catalog {
            let is_ordered = Self::is_ordered_partition_spec(&spec);
            let mode = if is_ordered {
                ShardKeyMode::Ordered
            } else {
                ShardKeyMode::Hash
            };
            let mut specs = Vec::with_capacity(existing_mappings.len());
            for (idx, mapping) in existing_mappings.iter().enumerate() {
                let bounds = if is_ordered {
                    mapping.range_bounds.clone()
                } else {
                    let (lo, hi) = mapping
                        .slot_span
                        .unwrap_or_else(|| Self::synthetic_slot_span(idx, existing_mappings.len()));
                    Self::slot_bounds_for_span(lo, hi).map_err(RedDBError::InvalidOperation)?
                };
                let mut planned =
                    PlannedRangeSpec::new(RangeId::new(mapping.range_id), mode, bounds);
                if is_ordered {
                    planned = planned.with_range_bounds(mapping.range_bounds.clone());
                }
                if let Some(ref pid) = mapping.logical_partition_id {
                    planned = planned.with_logical_partition_id(pid.as_str());
                }
                specs.push(planned);
            }
            (mode, specs, Some(spec), existing_mappings)
        } else if let Some(ref scheme) = registered_scheme {
            let (mode, specs, part_spec, part_maps) =
                self.build_specs_and_mappings_from_scheme(scheme)?;
            (mode, specs, Some(part_spec), part_maps)
        } else {
            let mut specs = Vec::with_capacity(default_num_ranges);
            for idx in 0..default_num_ranges {
                let (slot_start, slot_end) = Self::synthetic_slot_span(idx, default_num_ranges);
                let range_id = u64::try_from(idx + 1).unwrap_or(u64::MAX);
                let bounds = Self::slot_bounds_for_span(slot_start, slot_end)
                    .map_err(RedDBError::InvalidOperation)?;
                specs.push(PlannedRangeSpec::new(
                    RangeId::new(range_id),
                    ShardKeyMode::Hash,
                    bounds,
                ));
            }
            (ShardKeyMode::Hash, specs, None, Vec::new())
        };
        let policy_store = self.placement_policies.read().clone();
        let has_explicit_policy = colocation_root.is_some()
            || policy_store.database_policy("default").is_some()
            || policy_store
                .collection_policy("default", collection)
                .is_some()
            || planned_specs.iter().any(|s| {
                s.logical_partition_id.as_deref().is_some_and(|pid| {
                    policy_store
                        .partition_policy("default", collection, pid)
                        .is_some()
                })
            });
        let live_views = self.live_member_layout_views();
        let placed_ranges: Vec<RangeOwnership> = if has_explicit_policy {
            let catalog_snapshot = self.catalog.read().clone();
            let plan = plan_collection_placement_with_policy(
                "default",
                coll_id,
                &planned_specs,
                &policy_store,
                &catalog_snapshot,
                &live_views,
            )
            .map_err(|err| {
                RedDBError::InvalidOperation(format!(
                    "placement policy cannot be satisfied for `{collection}`: {err}"
                ))
            })?;
            plan.ranges
        } else {
            let spread_key = self
                .config
                .spread_key
                .as_ref()
                .map(crate::cluster::failure_domain::SpreadLevel::as_key);
            let rf = if spread_key.is_some() {
                self.tiering_policies
                    .read()
                    .get(collection)
                    .and_then(|p| p.replication_factor)
                    .map(usize::from)
                    .unwrap_or_else(|| self.config.replication_factor.max(1))
            } else {
                self.initial_replication_factor(collection, member_count)
            };
            if rf > member_count {
                return Err(RedDBError::InvalidOperation(format!(
                    "replication_factor {rf} for `{collection}` exceeds {member_count} data members"
                )));
            }
            if let Some(key) = spread_key {
                crate::cluster::failure_domain::validate_collection_placement(
                    &live_views,
                    rf,
                    Some(key),
                    None,
                )
                .map_err(|err| {
                    RedDBError::InvalidOperation(format!("cannot place `{collection}`: {err}"))
                })?;
            }
            let disk_pressured = self.disk_pressured_peers();
            let owner_peers = Self::select_initial_owner_peers(&data_peers, &disk_pressured);
            let owner_count = owner_peers.len();
            let first_owner = self.catalog.read().range_count() % owner_count;
            let pre_owner_by_id: BTreeMap<u64, &str> = target_partition_mappings
                .iter()
                .map(|m| (m.range_id, m.owner_id.as_str()))
                .collect();
            let mut ranges = Vec::with_capacity(planned_specs.len());
            for (idx, spec) in planned_specs.iter().enumerate() {
                let preferred_owner = pre_owner_by_id
                    .get(&spec.range_id.value())
                    .copied()
                    .filter(|oid| owner_peers.iter().any(|p| p.node_id == *oid));
                let owner_idx = preferred_owner
                    .and_then(|oid| owner_peers.iter().position(|p| p.node_id == oid))
                    .unwrap_or((first_owner + idx) % owner_count);
                let owner_id = owner_peers[owner_idx].node_id.clone();
                let mirror_ids = if let Some(key) = spread_key {
                    crate::cluster::failure_domain::select_strict_spread_mirrors(
                        &owner_id,
                        &live_views,
                        rf,
                        Some(key),
                        None,
                    )
                    .map_err(|err| {
                        RedDBError::InvalidOperation(format!(
                            "cannot satisfy strict `{key}` spread for `{collection}` range {}: {err}",
                            spec.range_id
                        ))
                    })?
                } else {
                    let candidates =
                        Self::ordered_mirror_candidates(&data_peers, &owner_id, &disk_pressured);
                    self.failure_domains
                        .read()
                        .mirrors(&owner_id, candidates.into_iter(), rf - 1)
                };
                let owner_ident = node_identity_for_id(&owner_id);
                let replica_idents: Vec<NodeIdentity> = mirror_ids
                    .iter()
                    .map(|id| node_identity_for_id(id))
                    .collect();
                let mut entry = RangeOwnership::establish(
                    coll_id.clone(),
                    spec.range_id,
                    spec.shard_key_mode,
                    spec.bounds.clone(),
                    owner_ident,
                    replica_idents,
                    PlacementMetadata::with_replication_factor(rf),
                );
                if let Some(ref rb) = spec.range_bounds {
                    entry = entry.with_range_bounds(rb.clone());
                }
                if let Some(ref pid) = spec.logical_partition_id {
                    entry = entry.with_logical_partition_id(pid.clone());
                }
                ranges.push(entry);
            }
            ranges
        };
        let total_placed = placed_ranges.len();
        let mut wire_ranges = Vec::with_capacity(total_placed);
        let mut range_metadata = Vec::with_capacity(total_placed);
        let mut placed_owner_by_id: BTreeMap<u64, String> = BTreeMap::new();
        for range in &placed_ranges {
            let owner_id = node_id_from_identity(range.owner());
            let mirrors: Vec<String> = range
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect();
            let rf_u16 =
                u16::try_from(range.placement().replication_factor().max(1)).unwrap_or(u16::MAX);
            let w = WireRangeOwnership::from_range(range);
            let (slot_start, slot_end) = (w.slot_start, w.slot_end);
            let rid = range.range_id().value();
            placed_owner_by_id.insert(rid, owner_id.clone());
            wire_ranges.push(WireRangeOwnership {
                collection: collection.to_string(),
                range_id: rid,
                shard_key_mode: match mode {
                    ShardKeyMode::Hash => "hash".to_string(),
                    ShardKeyMode::Ordered => "ordered".to_string(),
                },
                slot_start,
                slot_end,
                owner_id,
                hot_mirror_replicas: mirrors,
                replication_factor: rf_u16,
                ownership_epoch: 1,
                catalog_version: 1,
            });
            let meta_bounds = range
                .range_bounds()
                .cloned()
                .or_else(|| (mode == ShardKeyMode::Ordered).then(|| range.bounds().clone()));
            let meta_pid = range.logical_partition_id().map(ToOwned::to_owned);
            if meta_bounds.is_some() || meta_pid.is_some() {
                range_metadata.push(WireRangePartitionMeta {
                    range_id: rid,
                    range_bounds: meta_bounds,
                    logical_partition_id: meta_pid,
                });
            }
        }
        for mapping in &mut target_partition_mappings {
            if let Some(owner_id) = placed_owner_by_id.get(&mapping.range_id) {
                mapping.owner_id = owner_id.clone();
                mapping.epoch = 1;
            }
        }
        if target_partition_spec.is_some() && target_partition_mappings.is_empty() {
            target_partition_spec = None;
        }
        let effective_policy = if has_explicit_policy {
            Some(
                policy_store
                    .resolve_effective_policy("default", collection, None)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?,
            )
        } else {
            None
        };
        let mut partition_policies = BTreeMap::new();
        if has_explicit_policy {
            for meta in &range_metadata {
                if let Some(ref pid) = meta.logical_partition_id {
                    if !partition_policies.contains_key(pid) {
                        let eff = policy_store
                            .resolve_effective_policy("default", collection, Some(pid))
                            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
                        partition_policies.insert(pid.clone(), eff);
                    }
                }
            }
        }
        let event = ClusterCatalogEvent::EstablishPartitionedCollection {
            collection: collection.to_string(),
            shard_column: shard_column.to_string(),
            shard_key_mode: match mode {
                ShardKeyMode::Hash => "hash".to_string(),
                ShardKeyMode::Ordered => "ordered".to_string(),
            },
            ranges: wire_ranges,
            time_bucket_ns,
            range_metadata,
            colocated_with: colocation_root,
            effective_policy,
            partition_policies,
            partition_spec: target_partition_spec,
            partition_mappings: target_partition_mappings,
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize catalog event: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose collection placement: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::InvalidOperation(format!(
                "collection placement rejected by cluster leader: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.catalog.read().ranges_for(coll_id).next().is_some() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        Ok(())
    }
}
