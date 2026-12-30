use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use parking_lot::Mutex;

use crate::cluster::ownership::{
    CollectionId, RangeBounds, RangeId, RangeOwnership, ShardKeyMode, ShardOwnershipCatalog,
};
use crate::cluster::placement_policy::PlacementPolicyStore;

pub const DEFAULT_POLICY_DATABASE: &str = "default";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleRangeTxnBinding {
    pub anchor_collection: String,
    pub anchor_range_id: u64,
    pub anchor_epoch: u64,
    pub anchor_owner_id: String,
    pub anchor_logical_partition_id: Option<String>,
    pub colocation_group: Option<String>,
    pub touched_collections: BTreeSet<String>,
    pub touched_write_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SingleRangeTxnDecision {
    Allowed(SingleRangeTxnBinding),
    RejectCrossRange {
        reason: String,
    },
    RejectNotOwner {
        owner_id: String,
        reason: String,
    },
    RejectNotColocated {
        anchor_collection: String,
        target_collection: String,
        reason: String,
    },
    RejectEpochChanged {
        expected_epoch: u64,
        actual_epoch: u64,
    },
}

impl SingleRangeTxnDecision {
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allowed(_))
    }

    pub fn binding(&self) -> Option<&SingleRangeTxnBinding> {
        match self {
            Self::Allowed(binding) => Some(binding),
            _ => None,
        }
    }
}

impl fmt::Display for SingleRangeTxnDecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allowed(binding) => write!(
                f,
                "single-range transaction allowed on {}/{} (owner={}, epoch={}, writes={})",
                binding.anchor_collection,
                binding.anchor_range_id,
                binding.anchor_owner_id,
                binding.anchor_epoch,
                binding.touched_write_count,
            ),
            Self::RejectCrossRange { reason } => {
                write!(f, "cross-range transaction rejected: {reason}")
            }
            Self::RejectNotOwner { owner_id, reason } => {
                write!(
                    f,
                    "single-range transaction rejected (owner={owner_id}): {reason}"
                )
            }
            Self::RejectNotColocated {
                anchor_collection,
                target_collection,
                reason,
            } => write!(
                f,
                "multi-table transaction rejected ({anchor_collection} -> {target_collection}): {reason}"
            ),
            Self::RejectEpochChanged {
                expected_epoch,
                actual_epoch,
            } => write!(
                f,
                "single-range transaction rejected: ownership epoch changed from {expected_epoch} to {actual_epoch}"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BoundRangeState {
    range_id: u64,
    epoch: u64,
    shard_key_mode: ShardKeyMode,
    bounds: RangeBounds,
    range_bounds: Option<RangeBounds>,
    logical_partition_id: Option<String>,
}

impl BoundRangeState {
    fn from_ownership(range: &RangeOwnership) -> Self {
        Self {
            range_id: range.range_id().value(),
            epoch: range.epoch().value(),
            shard_key_mode: range.shard_key_mode(),
            bounds: range.bounds().clone(),
            range_bounds: range.range_bounds().cloned(),
            logical_partition_id: range.logical_partition_id().map(str::to_owned),
        }
    }
}

#[derive(Debug, Clone)]
struct ActiveSingleRangeTxn {
    binding: SingleRangeTxnBinding,
    anchor_state: BoundRangeState,
    bound_ranges: BTreeMap<String, BoundRangeState>,
}

#[derive(Debug)]
pub struct SingleRangeTxnRegistry {
    database: String,
    active: Mutex<HashMap<u64, ActiveSingleRangeTxn>>,
}

impl Default for SingleRangeTxnRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SingleRangeTxnRegistry {
    pub fn new() -> Self {
        Self::with_database(DEFAULT_POLICY_DATABASE)
    }

    pub fn with_database(database: impl Into<String>) -> Self {
        let raw = database.into();
        let normalized = raw.trim();
        let database = if normalized.is_empty() {
            DEFAULT_POLICY_DATABASE.to_owned()
        } else {
            normalized.to_owned()
        };
        Self {
            database,
            active: Mutex::new(HashMap::new()),
        }
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn admit_target(
        &self,
        connection_id: u64,
        local_node_id: &str,
        target_collection: &str,
        target_range: &RangeOwnership,
        policy_store: Option<&PlacementPolicyStore>,
    ) -> SingleRangeTxnDecision {
        self.admit_target_in_database(
            connection_id,
            &self.database,
            local_node_id,
            target_collection,
            target_range,
            policy_store,
        )
    }

    pub fn admit_target_in_database(
        &self,
        connection_id: u64,
        database: &str,
        local_node_id: &str,
        target_collection: &str,
        target_range: &RangeOwnership,
        policy_store: Option<&PlacementPolicyStore>,
    ) -> SingleRangeTxnDecision {
        let local_owner = normalize_node_id(local_node_id);
        let target_owner = normalize_node_id(target_range.owner().as_str());

        if local_owner.is_empty() || target_owner != local_owner {
            return SingleRangeTxnDecision::RejectNotOwner {
                owner_id: target_owner.to_owned(),
                reason: format!(
                    "target {target_collection}/{} is owned by {target_owner:?}, local node is {local_owner:?}",
                    target_range.range_id().value()
                ),
            };
        }

        if target_range.collection().as_str() != target_collection {
            return SingleRangeTxnDecision::RejectCrossRange {
                reason: format!(
                    "routed range belongs to collection {:?}, does not match target collection {:?}",
                    target_range.collection().as_str(),
                    target_collection
                ),
            };
        }

        let mut active = self.active.lock();
        let Some(existing) = active.get_mut(&connection_id) else {
            let colocation_group = policy_store.and_then(|store| {
                resolve_explicit_colocation_group(store, database, target_collection)
                    .ok()
                    .flatten()
            });
            let anchor_state = BoundRangeState::from_ownership(target_range);
            let mut touched_collections = BTreeSet::new();
            touched_collections.insert(target_collection.to_owned());
            let binding = SingleRangeTxnBinding {
                anchor_collection: target_collection.to_owned(),
                anchor_range_id: anchor_state.range_id,
                anchor_epoch: anchor_state.epoch,
                anchor_owner_id: target_owner.to_owned(),
                anchor_logical_partition_id: anchor_state.logical_partition_id.clone(),
                colocation_group,
                touched_collections,
                touched_write_count: 1,
            };
            let mut bound_ranges = BTreeMap::new();
            bound_ranges.insert(target_collection.to_owned(), anchor_state.clone());
            active.insert(
                connection_id,
                ActiveSingleRangeTxn {
                    binding: binding.clone(),
                    anchor_state,
                    bound_ranges,
                },
            );
            return SingleRangeTxnDecision::Allowed(binding);
        };

        if existing.binding.anchor_owner_id.as_str() != target_owner {
            return SingleRangeTxnDecision::RejectNotOwner {
                owner_id: target_owner.to_owned(),
                reason: format!(
                    "transaction anchor is owned by {:?}, target {target_collection}/{} is owned by {target_owner:?}",
                    existing.binding.anchor_owner_id,
                    target_range.range_id().value()
                ),
            };
        }

        if let Some((bound_range_id, bound_epoch)) = existing
            .bound_ranges
            .get(target_collection)
            .map(|bound| (bound.range_id, bound.epoch))
        {
            return admit_already_bound_collection(
                existing,
                target_collection,
                target_range,
                bound_range_id,
                bound_epoch,
            );
        }

        admit_colocated_collection(
            existing,
            database,
            target_collection,
            target_range,
            policy_store,
        )
    }

    pub fn active_binding(&self, connection_id: u64) -> Option<SingleRangeTxnBinding> {
        self.active
            .lock()
            .get(&connection_id)
            .map(|state| state.binding.clone())
    }

    pub fn active_txn_count(&self) -> usize {
        self.active.lock().len()
    }

    pub fn commit_or_rollback(&self, connection_id: u64) -> Option<SingleRangeTxnBinding> {
        self.active
            .lock()
            .remove(&connection_id)
            .map(|state| state.binding)
    }

    pub fn verify_commit_epochs(
        &self,
        connection_id: u64,
        catalog: &ShardOwnershipCatalog,
    ) -> Result<(), String> {
        let active = self.active.lock();
        let Some(state) = active.get(&connection_id) else {
            return Ok(());
        };
        for (collection_name, bound) in &state.bound_ranges {
            let collection_id = CollectionId::new(collection_name)
                .map_err(|err| format!("invalid bound collection {collection_name:?}: {err}"))?;
            let Some(current) = catalog.range(&collection_id, RangeId::new(bound.range_id)) else {
                return Err(format!(
                    "bound range {collection_name}/{} is missing from ownership catalog before commit \
                     (expected epoch {})",
                    bound.range_id, bound.epoch
                ));
            };
            let actual_epoch = current.epoch().value();
            if actual_epoch != bound.epoch {
                return Err(format!(
                    "ownership epoch changed for bound range {collection_name}/{} before commit: \
                     expected epoch {}, actual epoch {}",
                    bound.range_id, bound.epoch, actual_epoch
                ));
            }
            let current_owner = normalize_node_id(current.owner().as_str());
            if current_owner != state.binding.anchor_owner_id.as_str() {
                return Err(format!(
                    "owner changed for bound range {collection_name}/{} before commit: \
                     expected owner {:?}, actual owner {:?}",
                    bound.range_id, state.binding.anchor_owner_id, current_owner
                ));
            }
        }
        Ok(())
    }
}

fn admit_already_bound_collection(
    existing: &mut ActiveSingleRangeTxn,
    target_collection: &str,
    target_range: &RangeOwnership,
    bound_range_id: u64,
    bound_epoch: u64,
) -> SingleRangeTxnDecision {
    let target_range_id = target_range.range_id().value();
    if target_range_id != bound_range_id {
        return SingleRangeTxnDecision::RejectCrossRange {
            reason: format!(
                "collection {target_collection:?} is bound to range {bound_range_id}, cannot span range {target_range_id}",
            ),
        };
    }
    let actual_epoch = target_range.epoch().value();
    if actual_epoch != bound_epoch {
        return SingleRangeTxnDecision::RejectEpochChanged {
            expected_epoch: bound_epoch,
            actual_epoch,
        };
    }
    existing.binding.touched_write_count = existing.binding.touched_write_count.saturating_add(1);
    SingleRangeTxnDecision::Allowed(existing.binding.clone())
}

fn admit_colocated_collection(
    existing: &mut ActiveSingleRangeTxn,
    database: &str,
    target_collection: &str,
    target_range: &RangeOwnership,
    policy_store: Option<&PlacementPolicyStore>,
) -> SingleRangeTxnDecision {
    let anchor_collection = existing.binding.anchor_collection.as_str();
    let Some(store) = policy_store else {
        return SingleRangeTxnDecision::RejectNotColocated {
            anchor_collection: anchor_collection.to_owned(),
            target_collection: target_collection.to_owned(),
            reason: "no placement policy store available to verify explicit colocation".to_owned(),
        };
    };

    let anchor_group = match resolve_explicit_colocation_group(store, database, anchor_collection) {
        Ok(Some(root)) => root,
        Ok(None) => {
            return SingleRangeTxnDecision::RejectNotColocated {
                anchor_collection: anchor_collection.to_owned(),
                target_collection: target_collection.to_owned(),
                reason: format!(
                    "anchor collection {anchor_collection:?} has no explicit colocate_with group in database {database:?}"
                ),
            };
        }
        Err(err) => {
            return SingleRangeTxnDecision::RejectNotColocated {
                anchor_collection: anchor_collection.to_owned(),
                target_collection: target_collection.to_owned(),
                reason: format!("invalid colocation policy for {anchor_collection:?}: {err}"),
            };
        }
    };

    let target_group = match resolve_explicit_colocation_group(store, database, target_collection) {
        Ok(Some(root)) => root,
        Ok(None) => {
            return SingleRangeTxnDecision::RejectNotColocated {
                anchor_collection: anchor_collection.to_owned(),
                target_collection: target_collection.to_owned(),
                reason: format!(
                    "target collection {target_collection:?} is not explicitly colocated with {anchor_collection:?} in database {database:?}"
                ),
            };
        }
        Err(err) => {
            return SingleRangeTxnDecision::RejectNotColocated {
                anchor_collection: anchor_collection.to_owned(),
                target_collection: target_collection.to_owned(),
                reason: format!("invalid colocation policy for {target_collection:?}: {err}"),
            };
        }
    };

    if anchor_group != target_group {
        return SingleRangeTxnDecision::RejectNotColocated {
            anchor_collection: anchor_collection.to_owned(),
            target_collection: target_collection.to_owned(),
            reason: format!(
                "collections belong to different colocation roots ({anchor_group:?} vs {target_group:?})"
            ),
        };
    }

    if let Some(bound_group) = existing.binding.colocation_group.as_deref() {
        if bound_group != anchor_group.as_str() {
            return SingleRangeTxnDecision::RejectNotColocated {
                anchor_collection: anchor_collection.to_owned(),
                target_collection: target_collection.to_owned(),
                reason: format!(
                    "colocation root changed mid-transaction from {bound_group:?} to {anchor_group:?}"
                ),
            };
        }
    }

    if let Err(reason) = verify_partition_alignment(&existing.anchor_state, target_range) {
        return SingleRangeTxnDecision::RejectCrossRange { reason };
    }

    let bound_state = BoundRangeState::from_ownership(target_range);
    existing.binding.colocation_group = Some(anchor_group);
    existing
        .binding
        .touched_collections
        .insert(target_collection.to_owned());
    existing.binding.touched_write_count = existing.binding.touched_write_count.saturating_add(1);
    existing
        .bound_ranges
        .insert(target_collection.to_owned(), bound_state);
    assert!(
        existing.binding.touched_collections.len() == existing.bound_ranges.len(),
        "invariant: touched_collections and bound_ranges track the exact same collection set"
    );
    SingleRangeTxnDecision::Allowed(existing.binding.clone())
}

fn resolve_explicit_colocation_group(
    store: &PlacementPolicyStore,
    database: &str,
    collection: &str,
) -> Result<Option<String>, String> {
    if let Some(root) = store
        .resolve_colocation_root(database, collection)
        .map_err(|err| err.to_string())?
    {
        return Ok(Some(root));
    }
    let members = store
        .colocation_group_members(database, collection)
        .map_err(|err| err.to_string())?;
    if members.contains(collection) {
        Ok(Some(collection.to_owned()))
    } else {
        Ok(None)
    }
}

fn verify_partition_alignment(
    anchor: &BoundRangeState,
    target_range: &RangeOwnership,
) -> Result<(), String> {
    if anchor.shard_key_mode != target_range.shard_key_mode() {
        return Err(format!(
            "shard key mode mismatch between colocated ranges: {:?} vs {:?}",
            anchor.shard_key_mode,
            target_range.shard_key_mode()
        ));
    }

    match (
        anchor.logical_partition_id.as_deref(),
        target_range.logical_partition_id(),
    ) {
        (Some(anchor_part), Some(target_part)) => {
            if anchor_part != target_part {
                return Err(format!(
                    "logical partition mismatch between colocated ranges: {anchor_part:?} vs {target_part:?}"
                ));
            }
            if anchor.bounds != *target_range.bounds()
                || anchor.range_bounds.as_ref() != target_range.range_bounds()
            {
                return Err(format!(
                    "partition bounds mismatch for logical partition {anchor_part:?}: {} vs {}",
                    anchor.bounds,
                    target_range.bounds()
                ));
            }
            Ok(())
        }
        (Some(anchor_part), None) => Err(format!(
            "anchor has logical_partition_id {anchor_part:?} but target range has none"
        )),
        (None, Some(target_part)) => Err(format!(
            "target range has logical_partition_id {target_part:?} but anchor has none"
        )),
        (None, None) => {
            if anchor.bounds != *target_range.bounds()
                || anchor.range_bounds.as_ref() != target_range.range_bounds()
            {
                return Err(format!(
                    "slot/key range mismatch between hash-colocated ranges: {} vs {}",
                    anchor.bounds,
                    target_range.bounds()
                ));
            }
            let is_unsplit_full =
                anchor.bounds == RangeBounds::full() && anchor.range_bounds.is_none();
            if is_unsplit_full && anchor.range_id != target_range.range_id().value() {
                return Err(format!(
                    "range_id mismatch between unsplit colocated ranges: {} vs {}",
                    anchor.range_id,
                    target_range.range_id().value()
                ));
            }
            Ok(())
        }
    }
}

fn normalize_node_id(raw: &str) -> &str {
    let trimmed = raw.trim();
    trimmed.strip_prefix("CN=").unwrap_or(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::identity::NodeIdentity;
    use crate::cluster::ownership::{PlacementMetadata, RangeBound};

    fn node(name: &str) -> NodeIdentity {
        NodeIdentity::from_certificate_subject(format!("CN={name}")).expect("valid test node id")
    }

    fn slot_bounds(slot_start: u16, slot_end: u16) -> RangeBounds {
        let lower = if slot_start == 0 {
            RangeBound::Min
        } else {
            RangeBound::key(slot_start.to_be_bytes())
        };
        let upper = RangeBound::key(slot_end.to_be_bytes());
        RangeBounds::new(lower, upper).expect("valid slot bounds")
    }

    fn make_range(
        collection: &str,
        range_id: u64,
        owner: &str,
        replicas: &[&str],
        bounds: RangeBounds,
        logical_partition_id: Option<&str>,
    ) -> RangeOwnership {
        let mut range = RangeOwnership::establish(
            CollectionId::new(collection).expect("valid collection id"),
            RangeId::new(range_id),
            ShardKeyMode::Hash,
            bounds,
            node(owner),
            replicas.iter().map(|replica| node(replica)),
            PlacementMetadata::with_replication_factor(1 + replicas.len()),
        );
        if let Some(partition) = logical_partition_id {
            range = range.with_logical_partition_id(partition);
        }
        range
    }

    fn ai_credits_policy_store() -> PlacementPolicyStore {
        let mut store = PlacementPolicyStore::new();
        store
            .set_colocate_with(DEFAULT_POLICY_DATABASE, "credit_holds", "credit_accounts")
            .expect("colocate credit_holds with credit_accounts");
        store
            .set_colocate_with(DEFAULT_POLICY_DATABASE, "credit_ledger", "credit_accounts")
            .expect("colocate credit_ledger with credit_accounts");
        store
    }

    #[test]
    fn single_range_multi_statement_txn_allows_repeated_writes_on_same_range() {
        let registry = SingleRangeTxnRegistry::new();
        let range = make_range(
            "credit_accounts",
            1,
            "node-a",
            &["node-b", "node-c"],
            slot_bounds(0, 1024),
            Some("tenant:acme"),
        );

        let first = registry.admit_target(42, "node-a", "credit_accounts", &range, None);
        assert!(first.is_allowed());
        assert_eq!(
            first.binding().expect("first binding").touched_write_count,
            1
        );

        let second = registry.admit_target(42, "CN=node-a", "credit_accounts", &range, None);
        let binding = second
            .binding()
            .expect("second write on same range allowed");
        assert_eq!(binding.anchor_collection, "credit_accounts");
        assert_eq!(binding.anchor_range_id, 1);
        assert_eq!(binding.anchor_epoch, 1);
        assert_eq!(binding.anchor_owner_id, "node-a");
        assert_eq!(
            binding.anchor_logical_partition_id.as_deref(),
            Some("tenant:acme")
        );
        assert_eq!(
            binding.touched_collections,
            BTreeSet::from(["credit_accounts".to_owned()])
        );
        assert_eq!(binding.touched_write_count, 2);

        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(range)
            .expect("register range in catalog");
        assert!(registry.verify_commit_epochs(42, &catalog).is_ok());

        let cleaned = registry
            .commit_or_rollback(42)
            .expect("binding cleaned up on commit");
        assert_eq!(cleaned.touched_write_count, 2);
        assert_eq!(registry.active_txn_count(), 0);
    }

    #[test]
    fn colocated_ai_credits_escrow_allows_accounts_holds_and_ledger_on_same_partition() {
        let registry = SingleRangeTxnRegistry::new();
        let policy_store = ai_credits_policy_store();
        let bounds = slot_bounds(0, 2048);

        let accounts_range = make_range(
            "credit_accounts",
            1,
            "node-us-1",
            &["node-eu-1", "node-ap-1"],
            bounds.clone(),
            Some("org:42"),
        );
        let holds_range = make_range(
            "credit_holds",
            1,
            "node-us-1",
            &["node-eu-1", "node-ap-1"],
            bounds.clone(),
            Some("org:42"),
        );
        let ledger_range = make_range(
            "credit_ledger",
            1,
            "node-us-1",
            &["node-eu-1", "node-ap-1"],
            bounds,
            Some("org:42"),
        );

        let d1 = registry.admit_target(
            100,
            "node-us-1",
            "credit_accounts",
            &accounts_range,
            Some(&policy_store),
        );
        assert!(d1.is_allowed());

        let d2 = registry.admit_target(
            100,
            "node-us-1",
            "credit_holds",
            &holds_range,
            Some(&policy_store),
        );
        assert!(d2.is_allowed());

        let d3 = registry.admit_target(
            100,
            "node-us-1",
            "credit_ledger",
            &ledger_range,
            Some(&policy_store),
        );
        let binding = d3.binding().expect("3-table colocated escrow allowed");
        assert_eq!(binding.colocation_group.as_deref(), Some("credit_accounts"));
        assert_eq!(
            binding.touched_collections,
            BTreeSet::from([
                "credit_accounts".to_owned(),
                "credit_holds".to_owned(),
                "credit_ledger".to_owned(),
            ])
        );
        assert_eq!(binding.touched_write_count, 3);

        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(accounts_range)
            .expect("apply accounts range");
        catalog
            .apply_update(holds_range)
            .expect("apply holds range");
        catalog
            .apply_update(ledger_range)
            .expect("apply ledger range");
        assert!(registry.verify_commit_epochs(100, &catalog).is_ok());

        let child_first_d1 = registry.admit_target(
            101,
            "node-us-1",
            "credit_holds",
            catalog
                .range(
                    &CollectionId::new("credit_holds").expect("valid id"),
                    RangeId::new(1),
                )
                .expect("holds range exists"),
            Some(&policy_store),
        );
        assert!(child_first_d1.is_allowed());
        let child_first_d2 = registry.admit_target(
            101,
            "node-us-1",
            "credit_accounts",
            catalog
                .range(
                    &CollectionId::new("credit_accounts").expect("valid id"),
                    RangeId::new(1),
                )
                .expect("accounts range exists"),
            Some(&policy_store),
        );
        assert!(child_first_d2.is_allowed());
    }

    #[test]
    fn colocated_hash_slot_range_allows_matching_bounds_and_rejects_mismatched_bounds() {
        let registry = SingleRangeTxnRegistry::new();
        let policy_store = ai_credits_policy_store();

        let accounts_r1 = make_range(
            "credit_accounts",
            1,
            "node-a",
            &["node-b"],
            slot_bounds(0, 2048),
            None,
        );
        let holds_r1 = make_range(
            "credit_holds",
            1,
            "node-a",
            &["node-b"],
            slot_bounds(0, 2048),
            None,
        );
        let ledger_r2 = make_range(
            "credit_ledger",
            2,
            "node-a",
            &["node-b"],
            slot_bounds(2048, 4096),
            None,
        );

        assert!(registry
            .admit_target(
                7,
                "node-a",
                "credit_accounts",
                &accounts_r1,
                Some(&policy_store)
            )
            .is_allowed());
        assert!(registry
            .admit_target(7, "node-a", "credit_holds", &holds_r1, Some(&policy_store))
            .is_allowed());

        let mismatched = registry.admit_target(
            7,
            "node-a",
            "credit_ledger",
            &ledger_r2,
            Some(&policy_store),
        );
        assert!(matches!(
            mismatched,
            SingleRangeTxnDecision::RejectCrossRange { .. }
        ));
    }

    #[test]
    fn unrelated_non_colocated_table_on_same_node_is_rejected_fail_closed() {
        let registry = SingleRangeTxnRegistry::new();
        let policy_store = ai_credits_policy_store();
        let bounds = slot_bounds(0, 2048);

        let accounts_range = make_range(
            "credit_accounts",
            1,
            "node-a",
            &["node-b"],
            bounds.clone(),
            Some("org:42"),
        );
        let audit_logs_range = make_range(
            "audit_logs",
            1,
            "node-a",
            &["node-b"],
            bounds,
            Some("org:42"),
        );

        assert!(registry
            .admit_target(
                55,
                "node-a",
                "credit_accounts",
                &accounts_range,
                Some(&policy_store)
            )
            .is_allowed());

        let rejected_unrelated = registry.admit_target(
            55,
            "node-a",
            "audit_logs",
            &audit_logs_range,
            Some(&policy_store),
        );
        assert!(matches!(
            rejected_unrelated,
            SingleRangeTxnDecision::RejectNotColocated {
                ref anchor_collection,
                ref target_collection,
                ..
            } if anchor_collection.as_str() == "credit_accounts"
                && target_collection.as_str() == "audit_logs"
        ));

        let rejected_no_store = registry.admit_target(
            55,
            "node-a",
            "credit_holds",
            &make_range(
                "credit_holds",
                1,
                "node-a",
                &["node-b"],
                slot_bounds(0, 2048),
                Some("org:42"),
            ),
            None,
        );
        assert!(matches!(
            rejected_no_store,
            SingleRangeTxnDecision::RejectNotColocated { .. }
        ));
    }

    #[test]
    fn different_range_of_same_table_is_rejected_as_cross_range() {
        let registry = SingleRangeTxnRegistry::new();
        let r1 = make_range(
            "credit_accounts",
            1,
            "node-a",
            &["node-b"],
            slot_bounds(0, 2048),
            None,
        );
        let r2 = make_range(
            "credit_accounts",
            2,
            "node-a",
            &["node-b"],
            slot_bounds(2048, 4096),
            None,
        );

        assert!(registry
            .admit_target(9, "node-a", "credit_accounts", &r1, None)
            .is_allowed());
        let decision = registry.admit_target(9, "node-a", "credit_accounts", &r2, None);
        assert!(matches!(
            decision,
            SingleRangeTxnDecision::RejectCrossRange { .. }
        ));
    }

    #[test]
    fn remote_owner_target_is_rejected_not_owner() {
        let registry = SingleRangeTxnRegistry::new();
        let remote_range = make_range(
            "credit_accounts",
            1,
            "node-remote",
            &["node-local"],
            slot_bounds(0, 2048),
            None,
        );

        let decision =
            registry.admit_target(12, "node-local", "credit_accounts", &remote_range, None);
        assert!(matches!(
            decision,
            SingleRangeTxnDecision::RejectNotOwner { ref owner_id, .. }
                if owner_id.as_str() == "node-remote"
        ));
        assert!(registry.active_binding(12).is_none());
    }

    #[test]
    fn single_range_txn_rejects_commit_after_owner_kill_epoch_change() {
        let registry = SingleRangeTxnRegistry::new();
        let policy_store = ai_credits_policy_store();
        let bounds = slot_bounds(0, 2048);

        let accounts_v1 = make_range(
            "credit_accounts",
            1,
            "node-us-1",
            &["node-eu-1", "node-ap-1"],
            bounds.clone(),
            Some("org:99"),
        );
        let holds_v1 = make_range(
            "credit_holds",
            1,
            "node-us-1",
            &["node-eu-1", "node-ap-1"],
            bounds,
            Some("org:99"),
        );

        assert!(registry
            .admit_target(
                77,
                "node-us-1",
                "credit_accounts",
                &accounts_v1,
                Some(&policy_store)
            )
            .is_allowed());
        assert!(registry
            .admit_target(
                77,
                "node-us-1",
                "credit_holds",
                &holds_v1,
                Some(&policy_store)
            )
            .is_allowed());

        let accounts_v2 = accounts_v1.transfer_to(node("node-us-1"), [node("node-eu-1")]);
        assert_eq!(accounts_v2.epoch().value(), 2);

        let mid_txn_epoch_change = registry.admit_target(
            77,
            "node-us-1",
            "credit_accounts",
            &accounts_v2,
            Some(&policy_store),
        );
        assert_eq!(
            mid_txn_epoch_change,
            SingleRangeTxnDecision::RejectEpochChanged {
                expected_epoch: 1,
                actual_epoch: 2,
            }
        );

        let holds_killed_promoted = holds_v1.transfer_to(node("node-eu-1"), [node("node-ap-1")]);
        assert_eq!(holds_killed_promoted.epoch().value(), 2);

        let mut catalog = ShardOwnershipCatalog::new();
        catalog
            .apply_update(accounts_v1)
            .expect("apply initial accounts");
        catalog.apply_update(holds_v1).expect("apply initial holds");
        assert!(registry.verify_commit_epochs(77, &catalog).is_ok());

        catalog
            .apply_update(holds_killed_promoted)
            .expect("simulate owner kill and promotion bumping epoch");
        let commit_err = registry
            .verify_commit_epochs(77, &catalog)
            .expect_err("commit must fail closed after epoch bump");
        assert!(commit_err.contains("credit_holds/1"));
        assert!(commit_err.contains("expected epoch 1"));
        assert!(commit_err.contains("actual epoch 2"));

        let _ = registry.commit_or_rollback(77);
        assert_eq!(registry.active_txn_count(), 0);
    }
}
