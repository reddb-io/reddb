//! Execution of probabilistic data structure commands (HLL, SKETCH, FILTER)

use super::*;
use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use reddb_types::encoding::hex;

#[path = "vcs_probabilistic.rs"]
mod vcs;

const PROB_HLL_STATE_PREFIX: &str = "probabilistic.hll.";
const PROB_SKETCH_STATE_PREFIX: &str = "probabilistic.sketch.";
const PROB_FILTER_STATE_PREFIX: &str = "probabilistic.filter.";
const PROB_ENCODING_MARKER_KEY: &str = "probabilistic.state_encoding";
const PROB_STATE_KIND_FIELD: &str = "prob_kind";
const PROB_STATE_VERSION_FIELD: &str = "prob_version";

/// Single internal range-sharded system collection storing all standalone
/// probabilistic sketch state (`HLL`, `CountMinSketch`, `CuckooFilter`) per
/// ADR 0087. Keyed by `"key" = sketch_name` with monotonic `prob_version` and
/// raw binary `"value"` blobs so every sketch gets RF=3 cluster failover
/// without polluting `red.collections` or `red.config`.
pub(crate) const SKETCHES_STATE_COLLECTION: &str = "red.sketches.state";

fn prob_kind_tag_for_prefix(prefix: &str) -> Option<&'static str> {
    match prefix {
        PROB_HLL_STATE_PREFIX => Some("hll"),
        PROB_SKETCH_STATE_PREFIX => Some("sketch"),
        PROB_FILTER_STATE_PREFIX => Some("filter"),
        _ => None,
    }
}

fn prob_kind_tag_for_wal_kind(kind: u8) -> Option<&'static str> {
    match kind {
        PROB_WAL_KIND_HLL => Some("hll"),
        PROB_WAL_KIND_SKETCH => Some("sketch"),
        PROB_WAL_KIND_FILTER => Some("filter"),
        _ => None,
    }
}

fn prob_wal_kind_for_tag(tag: &str) -> Option<u8> {
    [
        PROB_WAL_KIND_HLL,
        PROB_WAL_KIND_SKETCH,
        PROB_WAL_KIND_FILTER,
    ]
    .into_iter()
    .find(|kind| prob_kind_tag_for_wal_kind(*kind) == Some(tag))
}

/// The sketch whose whole state `entity` holds, a row of
/// [`SKETCHES_STATE_COLLECTION`].
pub(crate) fn sketch_of_state_row(entity: &UnifiedEntity) -> Option<(u8, String)> {
    let EntityData::Row(row) = &entity.data else {
        return None;
    };
    let (Some(Value::Text(name)), Some(Value::Text(tag))) =
        (row.get_field("key"), row.get_field(PROB_STATE_KIND_FIELD))
    else {
        return None;
    };
    Some((prob_wal_kind_for_tag(tag)?, name.to_string()))
}

/// Of two stored rows of a sketch the one with the higher version counts.
fn sketch_row_version(entity: &UnifiedEntity) -> u64 {
    let EntityData::Row(row) = &entity.data else {
        return 0;
    };
    match row.get_field(PROB_STATE_VERSION_FIELD) {
        Some(Value::UnsignedInteger(version)) => *version,
        Some(Value::Integer(version)) if *version > 0 => *version as u64,
        _ => 0,
    }
}

const PROB_ENCODING_RAW_V1: &str = "raw-v1";
const PROB_WAL_KIND_HLL: u8 = 1;
const PROB_WAL_KIND_SKETCH: u8 = 2;
const PROB_WAL_KIND_FILTER: u8 = 3;
const PROB_WAL_OP_ADD: u8 = 1;
const PROB_WAL_OP_DELETE: u8 = 2;
const PROB_WAL_OP_SNAPSHOT: u8 = 3;
const PROB_WAL_OP_DROP: u8 = 4;

fn probabilistic_read<'a, T>(lock: &'a RwLock<T>, _name: &str) -> RwLockReadGuard<'a, T> {
    lock.read()
}

fn probabilistic_write<'a, T>(lock: &'a RwLock<T>, _name: &str) -> RwLockWriteGuard<'a, T> {
    lock.write()
}

fn sketches_state_collection_contract() -> crate::physical::CollectionContract {
    let now = crate::utils::now_unix_millis() as u128;
    crate::physical::CollectionContract {
        graph_contract: None,
        name: SKETCHES_STATE_COLLECTION.to_string(),
        description: Some("Internal replicated state backing red.sketches (ADR 0087)".to_string()),
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::KV,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
    }
}

fn hll_precision_mismatch_error(
    operation: &str,
    expected_name: &str,
    expected_precision: u8,
    actual_name: &str,
    actual_precision: u8,
) -> RedDBError {
    RedDBError::Query(format!(
        "HLL {operation} requires matching precision; '{expected_name}' uses precision {expected_precision}, but '{actual_name}' uses precision {actual_precision}"
    ))
}

enum ProbabilisticReadProjection {
    Cardinality { label: String },
    Freq { element: String, label: String },
    Contains { element: String, label: String },
}

struct ProbabilisticStateEntry {
    name: String,
    bytes: Vec<u8>,
}

/// Largest state one CREATE may reserve. The size comes from the statement, so
/// it is checked before anything is allocated.
const MAX_PROBABILISTIC_STATE_BYTES: usize = 64 * 1024 * 1024;
/// A sketch keeps `WIDTH x DEPTH` 64-bit counters.
const MAX_SKETCH_COUNTERS: usize = MAX_PROBABILISTIC_STATE_BYTES / std::mem::size_of::<u64>();
/// A filter keeps one byte per item, rounded up to a power of two of buckets.
const MAX_FILTER_CAPACITY: usize = MAX_PROBABILISTIC_STATE_BYTES / 2;

impl RedDBRuntime {
    pub(crate) fn load_probabilistic_state(&self) -> RedDBResult<()> {
        // 1. Read-only backward-compatibility fallback for legacy databases that
        //    persisted probabilistic blobs in `red.config`. Never write new
        //    probabilistic state back into `red.config`.
        let reject_legacy_hex = self.probabilistic_raw_encoding_marker()?;
        {
            let entries = self.latest_probabilistic_state_entries(
                PROB_HLL_STATE_PREFIX,
                "HLL",
                reject_legacy_hex,
            )?;
            let mut hlls =
                probabilistic_write(&self.inner.probabilistic.hlls, "probabilistic HLL store");
            for entry in entries {
                let Some(hll) =
                    crate::storage::primitives::hyperloglog::HyperLogLog::from_bytes(entry.bytes)
                else {
                    return Err(RedDBError::Internal(format!(
                        "invalid persisted HLL state for '{}'",
                        entry.name
                    )));
                };
                self.mark_sketch_unsaved(PROB_WAL_KIND_HLL, &entry.name);
                hlls.insert(entry.name, hll);
            }
        }

        {
            let entries = self.latest_probabilistic_state_entries(
                PROB_SKETCH_STATE_PREFIX,
                "SKETCH",
                reject_legacy_hex,
            )?;
            let mut sketches = probabilistic_write(
                &self.inner.probabilistic.sketches,
                "probabilistic sketch store",
            );
            for entry in entries {
                let sketch =
                    crate::storage::primitives::count_min_sketch::CountMinSketch::from_bytes(
                        &entry.bytes,
                    )
                    .ok_or_else(|| {
                        RedDBError::Internal(format!(
                            "invalid persisted SKETCH state for '{}'",
                            entry.name
                        ))
                    })?;
                self.mark_sketch_unsaved(PROB_WAL_KIND_SKETCH, &entry.name);
                sketches.insert(entry.name, sketch);
            }
        }

        {
            let entries = self.latest_probabilistic_state_entries(
                PROB_FILTER_STATE_PREFIX,
                "FILTER",
                reject_legacy_hex,
            )?;
            let mut filters = probabilistic_write(
                &self.inner.probabilistic.filters,
                "probabilistic filter store",
            );
            for entry in entries {
                let filter = crate::storage::primitives::cuckoo_filter::CuckooFilter::from_bytes(
                    &entry.bytes,
                )
                .ok_or_else(|| {
                    RedDBError::Internal(format!(
                        "invalid persisted FILTER state for '{}'",
                        entry.name
                    ))
                })?;
                self.mark_sketch_unsaved(PROB_WAL_KIND_FILTER, &entry.name);
                filters.insert(entry.name, filter);
            }
        }

        // 2. Load authoritative state from each probabilistic structure's own
        //    collection (`<name>`), overriding any legacy `red.config` fallback.
        self.load_probabilistic_collection_states()?;
        // 3. Apply what the log holds beyond the stored rows. In a cluster and
        //    on a primary every change writes the row, so there is nothing.
        self.apply_replayed_probabilistic_deltas()?;
        Ok(())
    }

    fn load_probabilistic_collection_states(&self) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let store = db.store();

        // 1. Canonical ADR 0087 single system collection `red.sketches.state`.
        //    Dropped sketches count too: an older row must not bring one back.
        let mut stored = std::collections::BTreeSet::new();
        if let Some(manager) = store.get_collection(SKETCHES_STATE_COLLECTION) {
            let mut latest_by_name: std::collections::BTreeMap<
                String,
                ((u64, u64, u64), String, Option<Vec<u8>>),
            > = std::collections::BTreeMap::new();
            manager.try_for_each_entity(usize::MAX, |entity| {
                if !crate::storage::SegmentManager::scan_entity_visible(None, entity) {
                    return true;
                }
                let EntityData::Row(row) = &entity.data else {
                    return true;
                };
                let Some(Value::Text(name)) = row.get_field("key") else {
                    return true;
                };
                let Some(Value::Text(kind)) = row.get_field(PROB_STATE_KIND_FIELD) else {
                    return true;
                };
                let payload = match row.get_field("value") {
                    Some(Value::Blob(bytes)) => Some(bytes.clone()),
                    Some(Value::Null) => None,
                    _ => return true,
                };
                let version = sketch_row_version(entity);
                let id = entity.id.raw();
                let order_key = (version, id & ((1u64 << 48) - 1), id);
                let entry = latest_by_name.entry(name.to_string());
                match entry {
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        slot.insert((order_key, kind.to_string(), payload));
                    }
                    std::collections::btree_map::Entry::Occupied(mut slot) => {
                        if order_key > slot.get().0 {
                            slot.insert((order_key, kind.to_string(), payload));
                        }
                    }
                }
                true
            })?;
            // A kill can come after a row and before its record for the replicas.
            // The first checkpoint of a primary writes every row again.
            let send_again = self.primary_replication().is_some();
            for (name, (_, kind, payload)) in latest_by_name {
                self.install_probabilistic_state(&kind, &name, payload.as_deref());
                match prob_wal_kind_for_tag(&kind) {
                    Some(kind) if send_again => self.mark_sketch_unsaved(kind, &name),
                    _ => self.mark_sketch_saved(&kind, &name),
                }
                stored.insert(name);
            }
        }

        // 2. Sketches of v1.61 and older, each in its own collection. They are
        //    newer than a value in `red.config`. `move_old_sketches` moves them.
        let snapshot = db.catalog_model_snapshot();
        for coll in snapshot.collections {
            if coll.name == SKETCHES_STATE_COLLECTION
                || coll.declared_model.is_some()
                || stored.contains(&coll.name)
            {
                continue;
            }
            if coll.entities > 16 {
                continue;
            }
            let Some(manager) = store.get_collection(&coll.name) else {
                continue;
            };
            let mut latest: Option<((u64, u64, u64), String, Vec<u8>)> = None;
            manager.try_for_each_entity(usize::MAX, |entity| {
                if !crate::storage::SegmentManager::scan_entity_visible(None, entity) {
                    return true;
                }
                let EntityData::Row(row) = &entity.data else {
                    return true;
                };
                let Some(Value::Text(kind)) = row.get_field(PROB_STATE_KIND_FIELD) else {
                    return true;
                };
                let Some(Value::Blob(bytes)) = row.get_field("value") else {
                    return true;
                };
                let version = match row.get_field(PROB_STATE_VERSION_FIELD) {
                    Some(Value::UnsignedInteger(v)) => *v,
                    Some(Value::Integer(v)) if *v > 0 => *v as u64,
                    _ => 0,
                };
                let id = entity.id.raw();
                let order_key = (version, id & ((1u64 << 48) - 1), id);
                if latest.as_ref().is_none_or(|(prev, _, _)| order_key > *prev) {
                    latest = Some((order_key, kind.to_string(), bytes.clone()));
                }
                true
            })?;
            if let Some((_, kind, bytes)) = latest {
                self.install_probabilistic_state(&kind, &coll.name, Some(&bytes));
                if let Some(kind) = prob_wal_kind_for_tag(&kind) {
                    self.mark_sketch_unsaved(kind, &coll.name);
                }
            }
        }
        Ok(())
    }

    /// Move the sketches of v1.61 and older into `red.sketches.state`, then drop
    /// the collection each of them had. A start that is killed on the way leaves
    /// the rest to the next one: such a collection has no declaration, a live
    /// sketch has its name, and it holds nothing else.
    pub(super) fn move_old_sketches(&self) -> RedDBResult<()> {
        let db = self.db();
        if db.options().read_only
            || self.write_gate().is_read_only()
            || db.options().storage_profile.deploy_profile == crate::storage::DeployProfile::Cluster
        {
            return Ok(());
        }
        let store = db.store();
        let mut old = Vec::new();
        for name in store.list_collections() {
            if self.sketch_kind_for(&name).is_none() || db.collection_contract(&name).is_some() {
                continue;
            }
            let Some(manager) = store.get_collection(&name) else {
                continue;
            };
            let mut only_state = true;
            manager.try_for_each_entity(usize::MAX, |entity| {
                only_state = matches!(
                    &entity.data,
                    EntityData::Row(row) if row.get_field(PROB_STATE_KIND_FIELD).is_some()
                );
                only_state
            })?;
            if only_state {
                old.push(name);
            }
        }
        if old.is_empty() {
            return Ok(());
        }
        self.persist_probabilistic_snapshots()?;
        let _publication = store.vault_publication_lock.lock();
        for name in &old {
            self.publish_collection_drop(name)?;
            access_rules::remove_stored_collection(&db, name)?;
            db.remove_collection_contract(name)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        tracing::info!(sketches = %old.join(", "), "moved sketches of an older version to red.sketches");
        Ok(())
    }

    fn install_probabilistic_state(&self, kind: &str, name: &str, bytes: Option<&[u8]>) {
        match (kind, bytes) {
            ("hll", Some(raw)) => {
                if let Some(hll) =
                    crate::storage::primitives::hyperloglog::HyperLogLog::from_bytes(raw.to_vec())
                {
                    let mut hlls = probabilistic_write(
                        &self.inner.probabilistic.hlls,
                        "probabilistic HLL store",
                    );
                    hlls.insert(name.to_string(), hll);
                }
            }
            ("hll", None) => {
                let mut hlls =
                    probabilistic_write(&self.inner.probabilistic.hlls, "probabilistic HLL store");
                hlls.remove(name);
            }
            ("sketch", Some(raw)) => {
                if let Some(sketch) =
                    crate::storage::primitives::count_min_sketch::CountMinSketch::from_bytes(raw)
                {
                    let mut sketches = probabilistic_write(
                        &self.inner.probabilistic.sketches,
                        "probabilistic sketch store",
                    );
                    sketches.insert(name.to_string(), sketch);
                }
            }
            ("sketch", None) => {
                let mut sketches = probabilistic_write(
                    &self.inner.probabilistic.sketches,
                    "probabilistic sketch store",
                );
                sketches.remove(name);
            }
            ("filter", Some(raw)) => {
                if let Some(filter) =
                    crate::storage::primitives::cuckoo_filter::CuckooFilter::from_bytes(raw)
                {
                    let mut filters = probabilistic_write(
                        &self.inner.probabilistic.filters,
                        "probabilistic filter store",
                    );
                    filters.insert(name.to_string(), filter);
                }
            }
            ("filter", None) => {
                let mut filters = probabilistic_write(
                    &self.inner.probabilistic.filters,
                    "probabilistic filter store",
                );
                filters.remove(name);
            }
            _ => {}
        }
    }

    /// Return the sketch kind (`"hll"`, `"sketch"`, `"filter"`) if a live
    /// standalone sketch with `name` exists in `red.sketches`.
    pub(crate) fn sketch_kind_for(&self, name: &str) -> Option<&'static str> {
        if probabilistic_read(&self.inner.probabilistic.hlls, "probabilistic HLL store")
            .contains_key(name)
        {
            return Some("hll");
        }
        if probabilistic_read(
            &self.inner.probabilistic.sketches,
            "probabilistic sketch store",
        )
        .contains_key(name)
        {
            return Some("sketch");
        }
        if probabilistic_read(
            &self.inner.probabilistic.filters,
            "probabilistic filter store",
        )
        .contains_key(name)
        {
            return Some("filter");
        }
        None
    }

    /// Snapshot all live standalone sketches for the `red.sketches` virtual view.
    pub(crate) fn list_sketch_entries(&self) -> Vec<(String, &'static str, u64, u64, String)> {
        let mut out = Vec::new();
        {
            let hlls =
                probabilistic_read(&self.inner.probabilistic.hlls, "probabilistic HLL store");
            for (name, hll) in hlls.iter() {
                out.push((
                    name.clone(),
                    "hll",
                    hll.count(),
                    hll.memory_bytes() as u64,
                    format!("precision={}", hll.precision()),
                ));
            }
        }
        {
            let sketches = probabilistic_read(
                &self.inner.probabilistic.sketches,
                "probabilistic sketch store",
            );
            for (name, sketch) in sketches.iter() {
                out.push((
                    name.clone(),
                    "sketch",
                    sketch.total(),
                    sketch.memory_bytes() as u64,
                    format!("width={},depth={}", sketch.width(), sketch.depth()),
                ));
            }
        }
        {
            let filters = probabilistic_read(
                &self.inner.probabilistic.filters,
                "probabilistic filter store",
            );
            for (name, filter) in filters.iter() {
                out.push((
                    name.clone(),
                    "filter",
                    filter.count() as u64,
                    filter.memory_bytes() as u64,
                    format!("capacity={}", filter.capacity()),
                ));
            }
        }
        out.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(right.1)));
        out
    }

    /// Synchronize replica / hot-mirror in-memory auxiliary state and collection
    /// contracts whenever logical replication or cluster mirroring applies a
    /// `Config`, `Queue`, `HLL`, `Sketch`, or `Filter` record.
    ///
    /// Returns `true` when the replicated record is a newly inserted
    /// `QueueMessage` so cluster mirrors can immediately wake parked
    /// `QueueSubscribe` / `QUEUE READ ... WAIT` consumers without waiting for
    /// the remote poll tick.
    pub(crate) fn sync_replicated_aux_state(
        &self,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
        operation: crate::replication::cdc::ChangeOperation,
    ) -> bool {
        if operation == crate::replication::cdc::ChangeOperation::Delete {
            return false;
        }
        if entity_kind == "config_row" {
            let _ = self.ensure_config_collection(collection);
            return false;
        }
        if entity_kind == "queue_meta" || collection == super::queue_storage_index::META_COLLECTION
        {
            self.sync_replicated_queue_meta(entity_id);
            return false;
        }
        if entity_kind == "queue_message" {
            self.ensure_replicated_queue_contract(collection);
            return operation == crate::replication::cdc::ChangeOperation::Insert;
        }
        let store = self.inner.db.snapshot().store();
        let Some(entity) = store.get(collection, EntityId::new(entity_id)) else {
            return false;
        };
        if matches!(&entity.data, EntityData::QueueMessage(_)) {
            self.ensure_replicated_queue_contract(collection);
            return operation == crate::replication::cdc::ChangeOperation::Insert;
        }
        let EntityData::Row(row) = &entity.data else {
            return false;
        };
        if collection == "red.config" {
            let Some(Value::Text(key)) = row.get_field("key") else {
                return false;
            };
            let (kind, encoded_name) = if let Some(rest) = key.strip_prefix(PROB_HLL_STATE_PREFIX) {
                ("hll", rest)
            } else if let Some(rest) = key.strip_prefix(PROB_SKETCH_STATE_PREFIX) {
                ("sketch", rest)
            } else if let Some(rest) = key.strip_prefix(PROB_FILTER_STATE_PREFIX) {
                ("filter", rest)
            } else {
                return false;
            };
            let Some(name) = hex::decode(encoded_name)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
            else {
                return false;
            };
            match row.get_field("value") {
                Some(Value::Blob(bytes)) => {
                    self.install_probabilistic_state(kind, &name, Some(bytes))
                }
                Some(Value::Null) => self.install_probabilistic_state(kind, &name, None),
                _ => {}
            }
            return false;
        }
        if let Some(Value::Text(kind)) = row.get_field(PROB_STATE_KIND_FIELD) {
            let sketch_name = match row.get_field("key") {
                Some(Value::Text(key)) => key.as_ref(),
                _ => collection,
            };
            match row.get_field("value") {
                Some(Value::Blob(bytes)) => {
                    self.install_probabilistic_state(kind, sketch_name, Some(bytes));
                }
                Some(Value::Null) => {
                    self.install_probabilistic_state(kind, sketch_name, None);
                }
                _ => {}
            }
            return false;
        }
        if row.get_field("key").is_some()
            && row.get_field("version").is_some()
            && row.get_field("value_type").is_some()
            && row.get_field("tombstone").is_some()
            && row.get_field("schema_version").is_some()
        {
            let _ = self.ensure_config_collection(collection);
        }
        false
    }

    fn latest_probabilistic_state_entries(
        &self,
        prefix: &str,
        kind: &str,
        reject_legacy_hex: bool,
    ) -> RedDBResult<Vec<ProbabilisticStateEntry>> {
        let Some(manager) = self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("red.config")
        else {
            return Ok(Vec::new());
        };
        let mut latest: std::collections::HashMap<String, (u64, Option<Value>)> =
            std::collections::HashMap::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            let EntityData::Row(row) = &entity.data else {
                return true;
            };
            let Some(Value::Text(key)) = row.get_field("key") else {
                return true;
            };
            let Some(encoded_name) = key.strip_prefix(prefix) else {
                return true;
            };
            let value = match row.get_field("value") {
                Some(Value::Blob(value)) => Some(Value::Blob(value.clone())),
                Some(Value::Text(value)) => Some(Value::Text(value.clone())),
                Some(Value::Null) => None,
                _ => return true,
            };
            let entity_id = entity.id.raw();
            match latest.get(encoded_name) {
                Some((existing_id, _)) if *existing_id > entity_id => {}
                _ => {
                    latest.insert(encoded_name.to_string(), (entity_id, value));
                }
            }
            true
        })?;

        let mut entries = Vec::new();
        for (encoded_name, (_, value)) in latest {
            let Some(value) = value else {
                continue;
            };
            let Some(name) = hex::decode(&encoded_name)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
            else {
                continue;
            };
            match value {
                Value::Blob(bytes) => entries.push(ProbabilisticStateEntry { name, bytes }),
                Value::Text(_) if reject_legacy_hex => {
                    return Err(RedDBError::Internal(format!(
                        "legacy hex-encoded {kind} state for '{name}' is rejected after probabilistic state migrated to raw bytes"
                    )));
                }
                Value::Text(data_hex) => {
                    let bytes = hex::decode(data_hex.as_ref()).map_err(|err| {
                        RedDBError::Internal(format!(
                            "invalid legacy hex-encoded {kind} state for '{name}': {err}"
                        ))
                    })?;
                    entries.push(ProbabilisticStateEntry { name, bytes });
                }
                _ => {}
            }
        }
        Ok(entries)
    }

    fn probabilistic_raw_encoding_marker(&self) -> RedDBResult<bool> {
        let Some(manager) = self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("red.config")
        else {
            return Ok(false);
        };
        let mut latest: Option<(u64, bool)> = None;
        manager.try_for_each_entity(usize::MAX, |entity| {
            let EntityData::Row(row) = &entity.data else {
                return true;
            };
            let Some(Value::Text(key)) = row.get_field("key") else {
                return true;
            };
            if key.as_ref() != PROB_ENCODING_MARKER_KEY {
                return true;
            }
            let is_raw = matches!(
                row.get_field("value"),
                Some(Value::Text(value)) if value.as_ref() == PROB_ENCODING_RAW_V1
            );
            let entity_id = entity.id.raw();
            match latest {
                Some((existing_id, _)) if existing_id > entity_id => {}
                _ => latest = Some((entity_id, is_raw)),
            }
            true
        })?;
        Ok(latest.map(|(_, is_raw)| is_raw).unwrap_or(false))
    }

    fn persist_probabilistic_blob(
        &self,
        prefix: &str,
        name: &str,
        bytes: &[u8],
    ) -> RedDBResult<()> {
        if let Some(kind_tag) = prob_kind_tag_for_prefix(prefix) {
            self.persist_probabilistic_collection_state(kind_tag, name, bytes)?;
        }
        Ok(())
    }

    fn ensure_sketches_state_collection(&self) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let store = db.store();
        if store.get_collection(SKETCHES_STATE_COLLECTION).is_none() {
            crate::runtime::ddl::polymorphic_resolver::create_if_missing(
                &db,
                SKETCHES_STATE_COLLECTION,
                crate::catalog::CollectionModel::KV,
            )?;
        }
        if db.collection_contract(SKETCHES_STATE_COLLECTION).is_none() {
            db.save_collection_contract(sketches_state_collection_contract())
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            db.persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(())
    }

    fn persist_probabilistic_collection_state(
        &self,
        kind_tag: &str,
        name: &str,
        bytes: &[u8],
    ) -> RedDBResult<()> {
        self.write_sketch_state_row(kind_tag, name, Some(bytes))
    }

    fn drop_probabilistic_collection_state(&self, kind_tag: &str, name: &str) -> RedDBResult<()> {
        if self.sketch_changes_write_the_row() {
            // Write a monotonic tombstone row so RF=3 mirrors / replicas drop
            // the sketch from memory cleanly via `sync_replicated_aux_state`.
            self.write_sketch_state_row(kind_tag, name, None)
        } else {
            let (rows, _) = self.sketch_state_rows(name)?;
            self.remove_sketch_rows(SKETCHES_STATE_COLLECTION, &rows)?;
            self.mark_sketch_saved(kind_tag, name);
            Ok(())
        }
    }

    /// Older versions of a replica stored a row of their own at a checkpoint,
    /// with a higher version than the rows of the primary, and showed it again
    /// after a restart. `changes` are applied, in their order; once they bring
    /// a new row of a sketch, the replica's own one goes.
    pub(crate) fn drop_own_sketch_rows(&self, changes: &[crate::replication::cdc::ChangeRecord]) {
        use crate::replication::cdc::{ChangeOperation, ChangeRecord};
        if !self.is_replica() {
            return;
        }
        let mut received = Vec::new();
        let mut note = |change: &ChangeRecord| {
            if change.collection == SKETCHES_STATE_COLLECTION
                && matches!(
                    change.operation,
                    ChangeOperation::Insert | ChangeOperation::Update
                )
            {
                received.push(EntityId::new(change.entity_id));
            }
        };
        for change in changes {
            note(change);
            for member in change.refresh_records.iter().flatten() {
                if let Ok(member) = ChangeRecord::decode(member) {
                    note(&member);
                }
            }
        }
        // Of several rows of one sketch the last one received counts.
        let mut done = std::collections::HashSet::new();
        for id in received.into_iter().rev() {
            let store = self.inner.db.snapshot().store();
            let Some(row) = store.get(SKETCHES_STATE_COLLECTION, id) else {
                continue;
            };
            let Some((kind, name)) = sketch_of_state_row(&row) else {
                continue;
            };
            if !done.insert(name.clone()) {
                continue;
            }
            if let Some(tag) = prob_kind_tag_for_wal_kind(kind) {
                self.mark_sketch_saved(tag, &name);
            }
            let removed = self.sketch_state_rows(&name).and_then(|(rows, _)| {
                for other in rows.into_iter().filter(|other| *other != id) {
                    let own = store
                        .get(SKETCHES_STATE_COLLECTION, other)
                        .is_some_and(|other| {
                            sketch_row_version(&other) >= sketch_row_version(&row)
                        });
                    if own {
                        store
                            .delete(SKETCHES_STATE_COLLECTION, other)
                            .map_err(|error| RedDBError::Internal(error.to_string()))?;
                    }
                }
                Ok(())
            });
            if let Err(error) = removed {
                tracing::error!(%error, sketch = %name, "an old row of a sketch stays");
            }
        }
    }

    /// The rows of one sketch and the highest version among them. More than
    /// one is left when a server is killed while it replaces a row.
    fn sketch_state_rows(&self, name: &str) -> RedDBResult<(Vec<EntityId>, u64)> {
        let store = self.inner.db.snapshot().store();
        let mut ids = Vec::new();
        let mut max_version = 0u64;
        let Some(manager) = store.get_collection(SKETCHES_STATE_COLLECTION) else {
            return Ok((ids, max_version));
        };
        manager.try_for_each_entity(usize::MAX, |entity| {
            if let EntityData::Row(row) = &entity.data {
                if row.get_field(PROB_STATE_KIND_FIELD).is_some()
                    && matches!(row.get_field("key"), Some(Value::Text(k)) if k.as_ref() == name)
                {
                    max_version = max_version.max(sketch_row_version(entity));
                    ids.push(entity.id);
                }
            }
            true
        })?;
        Ok((ids, max_version))
    }

    fn remove_sketch_rows(&self, collection: &str, ids: &[EntityId]) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        for id in ids {
            store.delete(collection, *id)?;
            self.cdc_emit(
                crate::replication::cdc::ChangeOperation::Delete,
                collection,
                id.raw(),
                "probabilistic_state",
            )?;
        }
        Ok(())
    }

    /// Stores the whole state of a sketch, `None` once it is dropped. The new
    /// row is there before the old one goes: whenever the server is killed, one
    /// of them is left, and of two the higher version counts.
    fn write_sketch_state_row(
        &self,
        kind_tag: &str,
        name: &str,
        bytes: Option<&[u8]>,
    ) -> RedDBResult<()> {
        self.ensure_sketches_state_collection()?;
        // Until the row and its record are written: if one of them fails, the
        // next checkpoint tries again.
        if let Some(kind) = prob_wal_kind_for_tag(kind_tag) {
            self.mark_sketch_unsaved(kind, name);
        }
        let (old_rows, max_version) = self.sketch_state_rows(name)?;
        let entity = Self::sketch_state_row(kind_tag, name, max_version.saturating_add(1), bytes);
        let store = self.inner.db.snapshot().store();
        let id = store
            .insert_auto(SKETCHES_STATE_COLLECTION, entity)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.cdc_emit(
            crate::replication::cdc::ChangeOperation::Insert,
            SKETCHES_STATE_COLLECTION,
            id.raw(),
            "probabilistic_state",
        )?;
        self.mark_sketch_saved(kind_tag, name);
        self.remove_sketch_rows(SKETCHES_STATE_COLLECTION, &old_rows)
    }

    fn sketch_state_row(
        kind_tag: &str,
        name: &str,
        version: u64,
        bytes: Option<&[u8]>,
    ) -> UnifiedEntity {
        let value_field = match bytes {
            Some(raw) => Value::Blob(raw.to_vec()),
            None => Value::Null,
        };
        UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: std::sync::Arc::from(SKETCHES_STATE_COLLECTION),
                row_id: 0,
            },
            EntityData::Row(crate::storage::RowData {
                columns: Vec::new(),
                named: Some(Box::new(
                    [
                        ("key".to_string(), Value::text(name.to_string())),
                        (
                            PROB_STATE_KIND_FIELD.to_string(),
                            Value::text(kind_tag.to_string()),
                        ),
                        (
                            PROB_STATE_VERSION_FIELD.to_string(),
                            Value::UnsignedInteger(version),
                        ),
                        ("value".to_string(), value_field),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        )
    }

    /// Remove any legacy `probabilistic.*` row from `red.config` if an upgraded
    /// database still had one, without inserting new rows into `red.config`.
    fn cleanup_legacy_probabilistic_config_key(&self, prefix: &str, name: &str) -> RedDBResult<()> {
        let key = format!("{prefix}{}", hex::encode(name.as_bytes()));
        self.compact_config_key(&key)?;
        Ok(())
    }

    /// Writes the row of every sketch that changed since its row was written.
    pub(crate) fn persist_probabilistic_snapshots(&self) -> RedDBResult<()> {
        // In cluster mode every probabilistic mutation is already persisted
        // atomically to its own replicated collection on the range owner and
        // quorum-replicated to mirrors. Local checkpoints must never mutate
        // replicated cluster collections or write blobs into `red.config`.
        if self.has_cluster_coordinator() {
            return Ok(());
        }
        let unsaved = self.inner.probabilistic.unsaved.lock().clone();
        for (kind, name) in unsaved {
            self.save_sketch(kind, &name)?;
        }
        Ok(())
    }

    fn save_sketch(&self, kind: u8, name: &str) -> RedDBResult<()> {
        let state = &self.inner.probabilistic;
        let (prefix, bytes) = match kind {
            PROB_WAL_KIND_HLL => (
                PROB_HLL_STATE_PREFIX,
                state.hlls.read().get(name).map(|h| h.as_bytes().to_vec()),
            ),
            PROB_WAL_KIND_SKETCH => (
                PROB_SKETCH_STATE_PREFIX,
                state.sketches.read().get(name).map(|s| s.as_bytes()),
            ),
            PROB_WAL_KIND_FILTER => (
                PROB_FILTER_STATE_PREFIX,
                state.filters.read().get(name).map(|f| f.as_bytes()),
            ),
            _ => {
                return Err(RedDBError::Internal(
                    "unknown probabilistic WAL kind".into(),
                ))
            }
        };
        if let Some(bytes) = bytes {
            self.append_probabilistic_snapshot_delta(kind, name, bytes.clone())?;
            #[cfg(test)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_PROBABILISTIC_SNAPSHOT_WAL").is_some() {
                std::process::exit(213);
            }
            self.persist_probabilistic_blob(prefix, name, &bytes)?;
            self.cleanup_legacy_probabilistic_config_key(prefix, name)?;
            #[cfg(test)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_PROBABILISTIC_SNAPSHOT_BLOB").is_some() {
                std::process::exit(214);
            }
        } else {
            self.append_probabilistic_drop_delta(kind, name)?;
            if let Some(tag) = prob_kind_tag_for_wal_kind(kind) {
                self.drop_probabilistic_collection_state(tag, name)?;
            }
            self.cleanup_legacy_probabilistic_config_key(prefix, name)?;
        }
        Ok(())
    }

    fn mark_sketch_unsaved(&self, kind: u8, name: &str) {
        let mut unsaved = self.inner.probabilistic.unsaved.lock();
        unsaved.insert((kind, name.to_string()));
    }

    fn mark_sketch_saved(&self, tag: &str, name: &str) {
        if let Some(kind) = prob_wal_kind_for_tag(tag) {
            let mut unsaved = self.inner.probabilistic.unsaved.lock();
            unsaved.remove(&(kind, name.to_string()));
        }
    }

    /// In a cluster and on a primary every change of a sketch stores its whole
    /// state in a row, which the other servers get. A single server stores the
    /// change alone in its log, and the row at the next checkpoint.
    fn sketch_changes_write_the_row(&self) -> bool {
        self.primary_replication().is_some() || self.has_cluster_coordinator()
    }

    fn append_probabilistic_add_delta(
        &self,
        kind: u8,
        name: &str,
        operands: Vec<Vec<u8>>,
    ) -> RedDBResult<()> {
        self.append_probabilistic_delta(kind, PROB_WAL_OP_ADD, name, operands)
    }

    fn append_probabilistic_snapshot_delta(
        &self,
        kind: u8,
        name: &str,
        bytes: Vec<u8>,
    ) -> RedDBResult<()> {
        self.append_probabilistic_delta(kind, PROB_WAL_OP_SNAPSHOT, name, vec![bytes])
    }

    fn append_probabilistic_drop_delta(&self, kind: u8, name: &str) -> RedDBResult<()> {
        self.append_probabilistic_delta(kind, PROB_WAL_OP_DROP, name, Vec::new())
    }

    fn append_probabilistic_delete_delta(
        &self,
        kind: u8,
        name: &str,
        operands: Vec<Vec<u8>>,
    ) -> RedDBResult<()> {
        self.append_probabilistic_delta(kind, PROB_WAL_OP_DELETE, name, operands)
    }

    fn append_probabilistic_delta(
        &self,
        kind: u8,
        operation: u8,
        name: &str,
        operands: Vec<Vec<u8>>,
    ) -> RedDBResult<()> {
        // The row holds the change already. With both in the log, the next
        // start would count it twice.
        if self.sketch_changes_write_the_row() {
            return Ok(());
        }
        self.inner
            .db
            .snapshot()
            .store()
            .append_probabilistic_delta_record(kind, operation, name, operands)
            .map_err(|err| {
                RedDBError::Internal(format!("append probabilistic WAL delta: {err}"))
            })?;
        self.mark_sketch_unsaved(kind, name);
        Ok(())
    }

    fn apply_replayed_probabilistic_deltas(&self) -> RedDBResult<()> {
        let deltas = self
            .inner
            .db
            .snapshot()
            .store()
            .take_replayed_probabilistic_deltas();
        // A later snapshot or drop replaces all prior state for that object.
        // Ignore earlier deltas: its persisted base may already reflect the
        // later operation, and sketch increments are not idempotent.
        let mut reset_at = std::collections::HashMap::new();
        for (index, (kind, operation, name, _)) in deltas.iter().enumerate() {
            if matches!(*operation, PROB_WAL_OP_SNAPSHOT | PROB_WAL_OP_DROP) {
                reset_at.insert((*kind, name.clone()), index);
            }
        }
        for (index, (kind, operation, name, operands)) in deltas.into_iter().enumerate() {
            if reset_at
                .get(&(kind, name.clone()))
                .is_some_and(|reset| index < *reset)
            {
                continue;
            }
            let present = match kind {
                PROB_WAL_KIND_HLL => self.inner.probabilistic.hlls.read().contains_key(&name),
                PROB_WAL_KIND_SKETCH => {
                    self.inner.probabilistic.sketches.read().contains_key(&name)
                }
                PROB_WAL_KIND_FILTER => self.inner.probabilistic.filters.read().contains_key(&name),
                _ => {
                    return Err(RedDBError::Internal(
                        "unknown probabilistic WAL kind".into(),
                    ))
                }
            };
            if matches!(operation, PROB_WAL_OP_ADD | PROB_WAL_OP_DELETE) && !present {
                // Older versions removed the row of a sketch before they wrote
                // the new one. One lost sketch must not keep all the rest away.
                let kind = prob_kind_tag_for_wal_kind(kind).unwrap_or("unknown");
                self.leave_out_sketch_change(format!(
                    "probabilistic WAL mutation has no base state for {kind} '{name}'"
                ));
                continue;
            }
            if operation == PROB_WAL_OP_DROP && !operands.is_empty() {
                return Err(RedDBError::Internal(
                    "invalid probabilistic WAL drop".into(),
                ));
            }
            self.apply_replayed_probabilistic_delta(kind, operation, &name, operands)?;
            self.inner.probabilistic.unsaved.lock().insert((kind, name));
        }
        Ok(())
    }

    /// A start goes on without a change that it cannot apply.
    fn leave_out_sketch_change(&self, reason: String) {
        tracing::error!(%reason, "a change of a sketch in the log is left out");
        self.inner
            .probabilistic
            .left_out
            .lock()
            .get_or_insert(reason);
    }

    /// Materialize runtime-owned WAL state on an isolated offline recovery copy.
    /// It must not report success for a copy that lacks a change.
    pub(crate) fn persist_offline_probabilistic_recovery(
        &self,
        deltas: Vec<(u8, u8, String, Vec<Vec<u8>>)>,
    ) -> RedDBResult<()> {
        if let Some(reason) = self.inner.probabilistic.left_out.lock().take() {
            return Err(RedDBError::Internal(reason));
        }
        let mut touched = std::collections::BTreeSet::new();
        for (kind, _, name, _) in deltas {
            if !matches!(
                kind,
                PROB_WAL_KIND_HLL | PROB_WAL_KIND_SKETCH | PROB_WAL_KIND_FILTER
            ) {
                return Err(RedDBError::Internal(
                    "unknown probabilistic WAL kind".into(),
                ));
            }
            touched.insert((kind, name));
        }
        for (kind, name) in touched {
            self.save_sketch(kind, &name)?;
        }
        Ok(())
    }

    fn apply_replayed_probabilistic_delta(
        &self,
        kind: u8,
        operation: u8,
        name: &str,
        operands: Vec<Vec<u8>>,
    ) -> RedDBResult<()> {
        match (kind, operation) {
            (PROB_WAL_KIND_HLL, PROB_WAL_OP_SNAPSHOT) => {
                let bytes = single_probabilistic_operand(operands, "HLL snapshot")?;
                let hll = crate::storage::primitives::hyperloglog::HyperLogLog::from_bytes(bytes)
                    .ok_or_else(|| {
                    RedDBError::Internal(format!("invalid WAL HLL snapshot for '{name}'"))
                })?;
                let mut hlls =
                    probabilistic_write(&self.inner.probabilistic.hlls, "probabilistic HLL store");
                hlls.insert(name.to_string(), hll);
            }
            (PROB_WAL_KIND_HLL, PROB_WAL_OP_ADD) => {
                let mut hlls =
                    probabilistic_write(&self.inner.probabilistic.hlls, "probabilistic HLL store");
                if let Some(hll) = hlls.get_mut(name) {
                    for element in operands {
                        hll.add(&element);
                    }
                }
            }
            (PROB_WAL_KIND_HLL, PROB_WAL_OP_DROP) => {
                let mut hlls =
                    probabilistic_write(&self.inner.probabilistic.hlls, "probabilistic HLL store");
                hlls.remove(name);
            }
            (PROB_WAL_KIND_SKETCH, PROB_WAL_OP_SNAPSHOT) => {
                let bytes = single_probabilistic_operand(operands, "SKETCH snapshot")?;
                let sketch =
                    crate::storage::primitives::count_min_sketch::CountMinSketch::from_bytes(
                        &bytes,
                    )
                    .ok_or_else(|| {
                        RedDBError::Internal(format!("invalid WAL SKETCH snapshot for '{name}'"))
                    })?;
                let mut sketches = probabilistic_write(
                    &self.inner.probabilistic.sketches,
                    "probabilistic sketch store",
                );
                sketches.insert(name.to_string(), sketch);
            }
            (PROB_WAL_KIND_SKETCH, PROB_WAL_OP_ADD) => {
                let (element, count) = sketch_add_operands(operands)?;
                let mut sketches = probabilistic_write(
                    &self.inner.probabilistic.sketches,
                    "probabilistic sketch store",
                );
                if let Some(sketch) = sketches.get_mut(name) {
                    sketch.add(&element, count);
                }
            }
            (PROB_WAL_KIND_SKETCH, PROB_WAL_OP_DROP) => {
                let mut sketches = probabilistic_write(
                    &self.inner.probabilistic.sketches,
                    "probabilistic sketch store",
                );
                sketches.remove(name);
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_SNAPSHOT) => {
                let bytes = single_probabilistic_operand(operands, "FILTER snapshot")?;
                let filter =
                    crate::storage::primitives::cuckoo_filter::CuckooFilter::from_bytes(&bytes)
                        .ok_or_else(|| {
                            RedDBError::Internal(format!(
                                "invalid WAL FILTER snapshot for '{name}'"
                            ))
                        })?;
                let mut filters = probabilistic_write(
                    &self.inner.probabilistic.filters,
                    "probabilistic filter store",
                );
                filters.insert(name.to_string(), filter);
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_ADD) => {
                let element = single_probabilistic_operand(operands, "FILTER ADD")?;
                let mut filters = probabilistic_write(
                    &self.inner.probabilistic.filters,
                    "probabilistic filter store",
                );
                if let Some(filter) = filters.get_mut(name) {
                    // In older versions a refused element left the filter
                    // changed, so their log can hold one element too many.
                    if !filter.insert(&element) {
                        self.leave_out_sketch_change(format!(
                            "probabilistic WAL adds an element to the full filter '{name}'"
                        ));
                    }
                }
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_DELETE) => {
                let element = single_probabilistic_operand(operands, "FILTER DELETE")?;
                let mut filters = probabilistic_write(
                    &self.inner.probabilistic.filters,
                    "probabilistic filter store",
                );
                if let Some(filter) = filters.get_mut(name) {
                    let _ = filter.delete(&element);
                }
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_DROP) => {
                let mut filters = probabilistic_write(
                    &self.inner.probabilistic.filters,
                    "probabilistic filter store",
                );
                filters.remove(name);
            }
            _ => {
                return Err(RedDBError::Internal(format!(
                    "unknown probabilistic WAL delta kind={kind} operation={operation}"
                )));
            }
        }
        Ok(())
    }

    fn compact_config_key(&self, key: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection("red.config") else {
            return Ok(());
        };
        let mut ids = Vec::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            if let EntityData::Row(row) = &entity.data {
                if matches!(row.get_field("key"), Some(Value::Text(candidate)) if candidate.as_ref() == key) {
                    ids.push(entity.id);
                }
            }
            true
        })?;
        self.remove_sketch_rows("red.config", &ids)
    }

    pub(crate) fn execute_probabilistic_select(
        &self,
        query: &TableQuery,
    ) -> RedDBResult<Option<UnifiedResult>> {
        let projections = reddb_rql::sql_lowering::effective_table_projections(query);
        let mut read_projections = Vec::new();
        for projection in &projections {
            if let Some(read_projection) =
                parse_probabilistic_read_projection(projection, read_projections.len())?
            {
                read_projections.push(read_projection);
            }
        }

        let Some(actual_kind) = self.sketch_kind_for(&query.table) else {
            return if read_projections.is_empty() {
                Ok(None)
            } else if let Some(contract) =
                self.inner.db.snapshot().collection_contract(&query.table)
            {
                let projection = &read_projections[0];
                let expected = match projection {
                    ProbabilisticReadProjection::Cardinality { .. } => "hll",
                    ProbabilisticReadProjection::Freq { .. } => "sketch",
                    ProbabilisticReadProjection::Contains { .. } => "filter",
                };
                Err(RedDBError::Query(format!(
                    "{} is only supported for {} collections; '{}' is {}",
                    probabilistic_projection_form(projection),
                    expected,
                    query.table,
                    crate::runtime::ddl::polymorphic_resolver::model_name(contract.declared_model)
                )))
            } else {
                Err(RedDBError::NotFound(format!(
                    "probabilistic collection '{}' not found",
                    query.table
                )))
            };
        };

        if read_projections.is_empty() {
            return Err(RedDBError::Query(format!(
                "probabilistic collection '{}' supports SELECT CARDINALITY, FREQ(...), or CONTAINS(...) read forms",
                query.table
            )));
        }

        validate_probabilistic_read_kind(&query.table, actual_kind, &read_projections)?;
        let (columns, record) =
            self.materialize_probabilistic_select_row(&query.table, &read_projections)?;
        let mut result = UnifiedResult::with_columns(columns);
        if probabilistic_select_row_visible(self, query, &record) {
            result.push(record);
        }
        Ok(Some(result))
    }

    pub fn execute_probabilistic_command(
        &self,
        raw_query: &str,
        cmd: &ProbabilisticCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        // Mixed read/write surface: count/info/check are read-side and
        // must remain available on read-only replicas; create/add/
        // merge/delete/drop are mutations and must go through the gate.
        let is_mutation = matches!(
            cmd,
            ProbabilisticCommand::CreateHll { .. }
                | ProbabilisticCommand::HllAdd { .. }
                | ProbabilisticCommand::HllMerge { .. }
                | ProbabilisticCommand::DropHll { .. }
                | ProbabilisticCommand::CreateSketch { .. }
                | ProbabilisticCommand::SketchAdd { .. }
                | ProbabilisticCommand::SketchMerge { .. }
                | ProbabilisticCommand::DropSketch { .. }
                | ProbabilisticCommand::CreateFilter { .. }
                | ProbabilisticCommand::FilterAdd { .. }
                | ProbabilisticCommand::FilterDelete { .. }
                | ProbabilisticCommand::DropFilter { .. }
        );
        if is_mutation {
            self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
            if self.current_xid().is_some() {
                return Err(RedDBError::InvalidOperation(
                    "probabilistic sketch/filter mutations are not supported inside an explicit transaction"
                        .to_string(),
                ));
            }
        }
        // A runtime checkpoint takes this fence before serializing snapshots;
        // keep mutations and their WAL records within the same boundary.
        let store = self.inner.db.snapshot().store();
        let _publication = is_mutation.then(|| store.vault_publication_lock.lock());
        if let ProbabilisticCommand::CreateHll { name, .. }
        | ProbabilisticCommand::CreateSketch { name, .. }
        | ProbabilisticCommand::CreateFilter { name, .. } = cmd
        {
            if super::impl_ddl::is_system_schema_name(name) {
                return Err(RedDBError::Query("system schema is read-only".to_string()));
            }
        }
        if let Some(result) = self.execute_versioned_probabilistic(raw_query, cmd)? {
            return Ok(result);
        }
        self.execute_probabilistic_command_in_store(raw_query, cmd, &self.inner.probabilistic, true)
    }

    fn execute_probabilistic_command_in_store(
        &self,
        raw_query: &str,
        cmd: &ProbabilisticCommand,
        state: &super::probabilistic_store::ProbabilisticStore,
        persist_legacy: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        match cmd {
            // ── HyperLogLog ──────────────────────────────────────────
            ProbabilisticCommand::CreateHll {
                name,
                precision,
                if_not_exists,
            } => {
                let mut hlls = probabilistic_write(&state.hlls, "probabilistic HLL store");
                if hlls.contains_key(name) {
                    if *if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            raw_query.to_string(),
                            &format!("HLL '{}' already exists", name),
                            "create",
                        ));
                    }
                    return Err(RedDBError::Query(format!("HLL '{}' already exists", name)));
                }
                let hll = crate::storage::primitives::hyperloglog::HyperLogLog::with_precision(
                    *precision,
                )
                .ok_or_else(|| {
                    RedDBError::Query(format!(
                        "HLL precision must be between 4 and 18, got {precision}"
                    ))
                })?;
                if self
                    .inner
                    .db
                    .snapshot()
                    .store()
                    .get_collection(name)
                    .is_some()
                {
                    return Err(RedDBError::InvalidOperation(format!(
                        "collection '{}' already exists",
                        name
                    )));
                }
                if persist_legacy {
                    self.append_probabilistic_snapshot_delta(
                        PROB_WAL_KIND_HLL,
                        name,
                        hll.as_bytes().to_vec(),
                    )?;
                    self.persist_probabilistic_collection_state("hll", name, hll.as_bytes())?;
                    self.invalidate_result_cache();
                }
                hlls.insert(name.clone(), hll);
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("HLL '{}' created", name),
                    "create",
                ))
            }
            ProbabilisticCommand::HllAdd { name, elements } => {
                let mut hlls = probabilistic_write(&state.hlls, "probabilistic HLL store");
                let hll = hlls
                    .get_mut(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("HLL '{}' not found", name)))?;
                for elem in elements {
                    hll.add(elem.as_bytes());
                }
                if persist_legacy {
                    self.append_probabilistic_add_delta(
                        PROB_WAL_KIND_HLL,
                        name,
                        elements
                            .iter()
                            .map(|element| element.as_bytes().to_vec())
                            .collect(),
                    )?;
                    if self.sketch_changes_write_the_row() {
                        self.persist_probabilistic_blob(
                            PROB_HLL_STATE_PREFIX,
                            name,
                            hll.as_bytes(),
                        )?;
                    }
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{} element(s) added to HLL '{}'", elements.len(), name),
                    "insert",
                ))
            }
            ProbabilisticCommand::HllCount { names } => {
                let hlls = probabilistic_read(&state.hlls, "probabilistic HLL store");
                if names.is_empty() {
                    return Err(RedDBError::Query(
                        "HLL COUNT requires at least one HLL name".to_string(),
                    ));
                }
                if names.len() == 1 {
                    let hll = hlls.get(&names[0]).ok_or_else(|| {
                        RedDBError::NotFound(format!("HLL '{}' not found", names[0]))
                    })?;
                    let count = hll.count();
                    let mut result = UnifiedResult::with_columns(vec!["count".into()]);
                    let mut record = UnifiedRecord::new();
                    record.set("count", Value::UnsignedInteger(count));
                    result.push(record);
                    Ok(RuntimeQueryResult {
                        query: raw_query.to_string(),
                        mode: QueryMode::Sql,
                        statement: "hll_count",
                        engine: "runtime-probabilistic",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    })
                } else {
                    // Multi-HLL count = union count
                    let first_name = &names[0];
                    let first = hlls.get(first_name).ok_or_else(|| {
                        RedDBError::NotFound(format!("HLL '{}' not found", first_name))
                    })?;
                    let expected_precision = first.precision();
                    let mut merged =
                        crate::storage::primitives::hyperloglog::HyperLogLog::with_precision(
                            expected_precision,
                        )
                        .expect("loaded HLL precision is valid");
                    for name in names {
                        let hll = hlls.get(name).ok_or_else(|| {
                            RedDBError::NotFound(format!("HLL '{}' not found", name))
                        })?;
                        if hll.precision() != expected_precision {
                            return Err(hll_precision_mismatch_error(
                                "COUNT",
                                first_name,
                                expected_precision,
                                name,
                                hll.precision(),
                            ));
                        }
                        merged.merge(hll);
                    }
                    let count = merged.count();
                    let mut result = UnifiedResult::with_columns(vec!["count".into()]);
                    let mut record = UnifiedRecord::new();
                    record.set("count", Value::UnsignedInteger(count));
                    result.push(record);
                    Ok(RuntimeQueryResult {
                        query: raw_query.to_string(),
                        mode: QueryMode::Sql,
                        statement: "hll_count",
                        engine: "runtime-probabilistic",
                        result,
                        affected_rows: 0,
                        statement_type: "select",
                        bookmark: None,
                        notice: None,
                    })
                }
            }
            ProbabilisticCommand::HllMerge { dest, sources } => {
                let mut hlls = probabilistic_write(&state.hlls, "probabilistic HLL store");
                let first_src = sources.first().ok_or_else(|| {
                    RedDBError::Query("HLL MERGE requires at least one source HLL".to_string())
                })?;
                let first = hlls.get(first_src).ok_or_else(|| {
                    RedDBError::NotFound(format!("HLL '{}' not found", first_src))
                })?;
                let expected_precision = first.precision();
                let mut merged =
                    crate::storage::primitives::hyperloglog::HyperLogLog::with_precision(
                        expected_precision,
                    )
                    .expect("loaded HLL precision is valid");
                for src in sources {
                    let hll = hlls
                        .get(src)
                        .ok_or_else(|| RedDBError::NotFound(format!("HLL '{}' not found", src)))?;
                    if hll.precision() != expected_precision {
                        return Err(hll_precision_mismatch_error(
                            "MERGE",
                            first_src,
                            expected_precision,
                            src,
                            hll.precision(),
                        ));
                    }
                    merged.merge(hll);
                }
                if persist_legacy {
                    self.append_probabilistic_snapshot_delta(
                        PROB_WAL_KIND_HLL,
                        dest,
                        merged.as_bytes().to_vec(),
                    )?;
                }
                if persist_legacy {
                    self.persist_probabilistic_blob(
                        PROB_HLL_STATE_PREFIX,
                        dest,
                        merged.as_bytes(),
                    )?;
                }
                hlls.insert(dest.clone(), merged);
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "HLL '{}' created from merge of {}",
                        dest,
                        sources.join(", ")
                    ),
                    "create",
                ))
            }
            ProbabilisticCommand::HllInfo { name } => {
                let hlls = probabilistic_read(&state.hlls, "probabilistic HLL store");
                let hll = hlls
                    .get(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("HLL '{}' not found", name)))?;
                let mut result = UnifiedResult::with_columns(vec![
                    "name".into(),
                    "precision".into(),
                    "count".into(),
                    "memory_bytes".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("name", Value::text(name.clone()));
                record.set("precision", Value::UnsignedInteger(hll.precision() as u64));
                record.set("count", Value::UnsignedInteger(hll.count()));
                record.set(
                    "memory_bytes",
                    Value::UnsignedInteger(hll.memory_bytes() as u64),
                );
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "hll_info",
                    engine: "runtime-probabilistic",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            ProbabilisticCommand::DropHll { name, if_exists } => {
                let mut hlls = probabilistic_write(&state.hlls, "probabilistic HLL store");
                if hlls.remove(name).is_none() {
                    if *if_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            raw_query.to_string(),
                            &format!("HLL '{}' does not exist", name),
                            "drop",
                        ));
                    }
                    return Err(RedDBError::NotFound(format!("HLL '{}' not found", name)));
                }
                state
                    .unsaved
                    .lock()
                    .insert((PROB_WAL_KIND_HLL, name.clone()));
                if persist_legacy {
                    self.append_probabilistic_drop_delta(PROB_WAL_KIND_HLL, name)?;
                    self.drop_probabilistic_collection_state("hll", name)?;
                    self.cleanup_legacy_probabilistic_config_key(PROB_HLL_STATE_PREFIX, name)?;
                    self.invalidate_result_cache();
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("HLL '{}' dropped", name),
                    "drop",
                ))
            }

            // ── Count-Min Sketch ───────────────────────────────────────
            ProbabilisticCommand::CreateSketch {
                name,
                width,
                depth,
                if_not_exists,
            } => {
                if width
                    .checked_mul(*depth)
                    .is_none_or(|counters| counters > MAX_SKETCH_COUNTERS)
                {
                    return Err(RedDBError::Query(format!(
                        "SKETCH WIDTH x DEPTH must not exceed {MAX_SKETCH_COUNTERS} counters, got {width} x {depth}"
                    )));
                }
                let mut sketches =
                    probabilistic_write(&state.sketches, "probabilistic sketch store");
                if sketches.contains_key(name) {
                    if *if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            raw_query.to_string(),
                            &format!("SKETCH '{}' already exists", name),
                            "create",
                        ));
                    }
                    return Err(RedDBError::Query(format!(
                        "SKETCH '{}' already exists",
                        name
                    )));
                }
                if self
                    .inner
                    .db
                    .snapshot()
                    .store()
                    .get_collection(name)
                    .is_some()
                {
                    return Err(RedDBError::InvalidOperation(format!(
                        "collection '{}' already exists",
                        name
                    )));
                }
                let sketch = crate::storage::primitives::count_min_sketch::CountMinSketch::new(
                    *width, *depth,
                );
                if persist_legacy {
                    self.append_probabilistic_snapshot_delta(
                        PROB_WAL_KIND_SKETCH,
                        name,
                        sketch.as_bytes(),
                    )?;
                    self.persist_probabilistic_collection_state(
                        "sketch",
                        name,
                        &sketch.as_bytes(),
                    )?;
                    self.invalidate_result_cache();
                }
                sketches.insert(name.clone(), sketch);
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "SKETCH '{}' created (width={}, depth={})",
                        name, width, depth
                    ),
                    "create",
                ))
            }
            ProbabilisticCommand::SketchAdd {
                name,
                element,
                count,
            } => {
                let mut sketches =
                    probabilistic_write(&state.sketches, "probabilistic sketch store");
                let sketch = sketches
                    .get_mut(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("SKETCH '{}' not found", name)))?;
                sketch.add(element.as_bytes(), *count);
                if persist_legacy {
                    self.append_probabilistic_add_delta(
                        PROB_WAL_KIND_SKETCH,
                        name,
                        vec![element.as_bytes().to_vec(), count.to_le_bytes().to_vec()],
                    )?;
                    if self.sketch_changes_write_the_row() {
                        self.persist_probabilistic_blob(
                            PROB_SKETCH_STATE_PREFIX,
                            name,
                            &sketch.as_bytes(),
                        )?;
                    }
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("added {} to SKETCH '{}'", count, name),
                    "insert",
                ))
            }
            ProbabilisticCommand::SketchCount { name, element } => {
                let sketches = probabilistic_read(&state.sketches, "probabilistic sketch store");
                let sketch = sketches
                    .get(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("SKETCH '{}' not found", name)))?;
                let estimate = sketch.estimate(element.as_bytes());
                let mut result = UnifiedResult::with_columns(vec!["estimate".into()]);
                let mut record = UnifiedRecord::new();
                record.set("estimate", Value::UnsignedInteger(estimate));
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "sketch_count",
                    engine: "runtime-probabilistic",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            ProbabilisticCommand::SketchMerge { dest, sources } => {
                let mut sketches =
                    probabilistic_write(&state.sketches, "probabilistic sketch store");
                let first_src = sketches.get(&sources[0]).ok_or_else(|| {
                    RedDBError::NotFound(format!("SKETCH '{}' not found", sources[0]))
                })?;
                let mut merged = crate::storage::primitives::count_min_sketch::CountMinSketch::new(
                    first_src.width(),
                    first_src.depth(),
                );
                for src in sources {
                    let sketch = sketches.get(src).ok_or_else(|| {
                        RedDBError::NotFound(format!("SKETCH '{}' not found", src))
                    })?;
                    if !merged.merge(sketch) {
                        return Err(RedDBError::Query(format!(
                            "SKETCH '{}' has incompatible dimensions",
                            src
                        )));
                    }
                }
                if persist_legacy {
                    self.append_probabilistic_snapshot_delta(
                        PROB_WAL_KIND_SKETCH,
                        dest,
                        merged.as_bytes(),
                    )?;
                }
                if persist_legacy {
                    self.persist_probabilistic_blob(
                        PROB_SKETCH_STATE_PREFIX,
                        dest,
                        &merged.as_bytes(),
                    )?;
                }
                sketches.insert(dest.clone(), merged);
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "SKETCH '{}' created from merge of {}",
                        dest,
                        sources.join(", ")
                    ),
                    "create",
                ))
            }
            ProbabilisticCommand::SketchInfo { name } => {
                let sketches = probabilistic_read(&state.sketches, "probabilistic sketch store");
                let sketch = sketches
                    .get(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("SKETCH '{}' not found", name)))?;
                let mut result = UnifiedResult::with_columns(vec![
                    "name".into(),
                    "width".into(),
                    "depth".into(),
                    "total".into(),
                    "memory_bytes".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("name", Value::text(name.clone()));
                record.set("width", Value::UnsignedInteger(sketch.width() as u64));
                record.set("depth", Value::UnsignedInteger(sketch.depth() as u64));
                record.set("total", Value::UnsignedInteger(sketch.total()));
                record.set(
                    "memory_bytes",
                    Value::UnsignedInteger(sketch.memory_bytes() as u64),
                );
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "sketch_info",
                    engine: "runtime-probabilistic",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            ProbabilisticCommand::DropSketch { name, if_exists } => {
                let mut sketches =
                    probabilistic_write(&state.sketches, "probabilistic sketch store");
                if sketches.remove(name).is_none() {
                    if *if_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            raw_query.to_string(),
                            &format!("SKETCH '{}' does not exist", name),
                            "drop",
                        ));
                    }
                    return Err(RedDBError::NotFound(format!("SKETCH '{}' not found", name)));
                }
                state
                    .unsaved
                    .lock()
                    .insert((PROB_WAL_KIND_SKETCH, name.clone()));
                if persist_legacy {
                    self.append_probabilistic_drop_delta(PROB_WAL_KIND_SKETCH, name)?;
                    self.drop_probabilistic_collection_state("sketch", name)?;
                    self.cleanup_legacy_probabilistic_config_key(PROB_SKETCH_STATE_PREFIX, name)?;
                    self.invalidate_result_cache();
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("SKETCH '{}' dropped", name),
                    "drop",
                ))
            }

            // ── Cuckoo Filter ─────────────────────────────────────────
            ProbabilisticCommand::CreateFilter {
                name,
                capacity,
                if_not_exists,
            } => {
                if *capacity > MAX_FILTER_CAPACITY {
                    return Err(RedDBError::Query(format!(
                        "FILTER CAPACITY must not exceed {MAX_FILTER_CAPACITY}, got {capacity}"
                    )));
                }
                let mut filters = probabilistic_write(&state.filters, "probabilistic filter store");
                if filters.contains_key(name) {
                    if *if_not_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            raw_query.to_string(),
                            &format!("FILTER '{}' already exists", name),
                            "create",
                        ));
                    }
                    return Err(RedDBError::Query(format!(
                        "FILTER '{}' already exists",
                        name
                    )));
                }
                if self
                    .inner
                    .db
                    .snapshot()
                    .store()
                    .get_collection(name)
                    .is_some()
                {
                    return Err(RedDBError::InvalidOperation(format!(
                        "collection '{}' already exists",
                        name
                    )));
                }
                let filter =
                    crate::storage::primitives::cuckoo_filter::CuckooFilter::new(*capacity);
                if persist_legacy {
                    self.append_probabilistic_snapshot_delta(
                        PROB_WAL_KIND_FILTER,
                        name,
                        filter.as_bytes(),
                    )?;
                    self.persist_probabilistic_collection_state(
                        "filter",
                        name,
                        &filter.as_bytes(),
                    )?;
                    self.invalidate_result_cache();
                }
                filters.insert(name.clone(), filter);
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("FILTER '{}' created (capacity={})", name, capacity),
                    "create",
                ))
            }
            ProbabilisticCommand::FilterAdd { name, element } => {
                let mut filters = probabilistic_write(&state.filters, "probabilistic filter store");
                let filter = filters
                    .get_mut(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("FILTER '{}' not found", name)))?;
                if !filter.insert(element.as_bytes()) {
                    return Err(RedDBError::Query(format!("FILTER '{}' is full", name)));
                }
                if persist_legacy {
                    self.append_probabilistic_add_delta(
                        PROB_WAL_KIND_FILTER,
                        name,
                        vec![element.as_bytes().to_vec()],
                    )?;
                    if self.sketch_changes_write_the_row() {
                        self.persist_probabilistic_blob(
                            PROB_FILTER_STATE_PREFIX,
                            name,
                            &filter.as_bytes(),
                        )?;
                    }
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("element added to FILTER '{}'", name),
                    "insert",
                ))
            }
            ProbabilisticCommand::FilterCheck { name, element } => {
                let filters = probabilistic_read(&state.filters, "probabilistic filter store");
                let filter = filters
                    .get(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("FILTER '{}' not found", name)))?;
                let exists = filter.contains(element.as_bytes());
                let mut result = UnifiedResult::with_columns(vec!["exists".into()]);
                let mut record = UnifiedRecord::new();
                record.set("exists", Value::Boolean(exists));
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "filter_check",
                    engine: "runtime-probabilistic",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            ProbabilisticCommand::FilterDelete { name, element } => {
                let mut filters = probabilistic_write(&state.filters, "probabilistic filter store");
                let filter = filters
                    .get_mut(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("FILTER '{}' not found", name)))?;
                let removed = filter.delete(element.as_bytes());
                if persist_legacy {
                    self.append_probabilistic_delete_delta(
                        PROB_WAL_KIND_FILTER,
                        name,
                        vec![element.as_bytes().to_vec()],
                    )?;
                    if self.sketch_changes_write_the_row() {
                        self.persist_probabilistic_blob(
                            PROB_FILTER_STATE_PREFIX,
                            name,
                            &filter.as_bytes(),
                        )?;
                    }
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "element {} from FILTER '{}'",
                        if removed { "deleted" } else { "not found in" },
                        name
                    ),
                    "delete",
                ))
            }
            ProbabilisticCommand::FilterCount { name } => {
                let filters = probabilistic_read(&state.filters, "probabilistic filter store");
                let filter = filters
                    .get(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("FILTER '{}' not found", name)))?;
                let mut result = UnifiedResult::with_columns(vec!["count".into()]);
                let mut record = UnifiedRecord::new();
                record.set("count", Value::UnsignedInteger(filter.count() as u64));
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "filter_count",
                    engine: "runtime-probabilistic",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            ProbabilisticCommand::FilterInfo { name } => {
                let filters = probabilistic_read(&state.filters, "probabilistic filter store");
                let filter = filters
                    .get(name)
                    .ok_or_else(|| RedDBError::NotFound(format!("FILTER '{}' not found", name)))?;
                let mut result = UnifiedResult::with_columns(vec![
                    "name".into(),
                    "count".into(),
                    "load_factor".into(),
                    "memory_bytes".into(),
                ]);
                let mut record = UnifiedRecord::new();
                record.set("name", Value::text(name.clone()));
                record.set("count", Value::UnsignedInteger(filter.count() as u64));
                record.set("load_factor", Value::Float(filter.load_factor()));
                record.set(
                    "memory_bytes",
                    Value::UnsignedInteger(filter.memory_bytes() as u64),
                );
                result.push(record);
                Ok(RuntimeQueryResult {
                    query: raw_query.to_string(),
                    mode: QueryMode::Sql,
                    statement: "filter_info",
                    engine: "runtime-probabilistic",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
            }
            ProbabilisticCommand::DropFilter { name, if_exists } => {
                let mut filters = probabilistic_write(&state.filters, "probabilistic filter store");
                if filters.remove(name).is_none() {
                    if *if_exists {
                        return Ok(RuntimeQueryResult::ok_message(
                            raw_query.to_string(),
                            &format!("FILTER '{}' does not exist", name),
                            "drop",
                        ));
                    }
                    return Err(RedDBError::NotFound(format!("FILTER '{}' not found", name)));
                }
                state
                    .unsaved
                    .lock()
                    .insert((PROB_WAL_KIND_FILTER, name.clone()));
                if persist_legacy {
                    self.append_probabilistic_drop_delta(PROB_WAL_KIND_FILTER, name)?;
                    self.drop_probabilistic_collection_state("filter", name)?;
                    self.cleanup_legacy_probabilistic_config_key(PROB_FILTER_STATE_PREFIX, name)?;
                    self.invalidate_result_cache();
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("FILTER '{}' dropped", name),
                    "drop",
                ))
            }
        }
    }
}

fn parse_probabilistic_read_projection(
    projection: &Projection,
    index: usize,
) -> RedDBResult<Option<ProbabilisticReadProjection>> {
    if let Some(column) = projection_unqualified_column(projection) {
        if column.eq_ignore_ascii_case("CARDINALITY") {
            return Ok(Some(ProbabilisticReadProjection::Cardinality {
                label: probabilistic_projection_label(projection, "cardinality", index),
            }));
        }
    }

    let Some((function, args)) = projection_function(projection) else {
        return Ok(None);
    };
    if function.eq_ignore_ascii_case("FREQ") {
        let element = projection_single_text_arg(function, args)?;
        return Ok(Some(ProbabilisticReadProjection::Freq {
            element,
            label: probabilistic_projection_label(projection, "freq", index),
        }));
    }
    if function.eq_ignore_ascii_case("CONTAINS") && args.len() == 1 {
        let element = projection_single_text_arg(function, args)?;
        return Ok(Some(ProbabilisticReadProjection::Contains {
            element,
            label: probabilistic_projection_label(projection, "contains", index),
        }));
    }

    Ok(None)
}

fn single_probabilistic_operand(mut operands: Vec<Vec<u8>>, context: &str) -> RedDBResult<Vec<u8>> {
    if operands.len() != 1 {
        return Err(RedDBError::Internal(format!(
            "{context} WAL delta expected one operand, got {}",
            operands.len()
        )));
    }
    Ok(operands.remove(0))
}

fn sketch_add_operands(mut operands: Vec<Vec<u8>>) -> RedDBResult<(Vec<u8>, u64)> {
    if operands.len() != 2 {
        return Err(RedDBError::Internal(format!(
            "SKETCH ADD WAL delta expected two operands, got {}",
            operands.len()
        )));
    }
    let count_bytes = operands.remove(1);
    let count_array: [u8; 8] = count_bytes.as_slice().try_into().map_err(|_| {
        RedDBError::Internal(format!(
            "SKETCH ADD WAL delta count expected 8 bytes, got {}",
            count_bytes.len()
        ))
    })?;
    Ok((operands.remove(0), u64::from_le_bytes(count_array)))
}

fn validate_probabilistic_read_kind(
    collection: &str,
    actual_kind: &str,
    projections: &[ProbabilisticReadProjection],
) -> RedDBResult<()> {
    for projection in projections {
        let expected_kind = match projection {
            ProbabilisticReadProjection::Cardinality { .. } => "hll",
            ProbabilisticReadProjection::Freq { .. } => "sketch",
            ProbabilisticReadProjection::Contains { .. } => "filter",
        };
        if actual_kind != expected_kind {
            return Err(RedDBError::Query(format!(
                "{} is only supported for {} collections; '{}' is {}",
                probabilistic_projection_form(projection),
                expected_kind,
                collection,
                actual_kind
            )));
        }
    }
    Ok(())
}

impl RedDBRuntime {
    fn materialize_probabilistic_select_row(
        &self,
        collection: &str,
        projections: &[ProbabilisticReadProjection],
    ) -> RedDBResult<(Vec<String>, UnifiedRecord)> {
        let local = self
            .vcs_is_versioned(collection)?
            .then(|| self.probabilistic_view(&[collection]))
            .transpose()?;
        let state = local.as_ref().unwrap_or(&self.inner.probabilistic);
        let mut columns = Vec::with_capacity(projections.len());
        let mut record = UnifiedRecord::new();
        for projection in projections {
            match projection {
                ProbabilisticReadProjection::Cardinality { label } => {
                    let hlls = probabilistic_read(&state.hlls, "probabilistic HLL store");
                    let hll = hlls.get(collection).ok_or_else(|| {
                        RedDBError::NotFound(format!("HLL '{}' not found", collection))
                    })?;
                    columns.push(label.clone());
                    record.set(label, Value::UnsignedInteger(hll.count()));
                }
                ProbabilisticReadProjection::Freq { element, label } => {
                    let sketches =
                        probabilistic_read(&state.sketches, "probabilistic sketch store");
                    let sketch = sketches.get(collection).ok_or_else(|| {
                        RedDBError::NotFound(format!("SKETCH '{}' not found", collection))
                    })?;
                    columns.push(label.clone());
                    record.set(
                        label,
                        Value::UnsignedInteger(sketch.estimate(element.as_bytes())),
                    );
                }
                ProbabilisticReadProjection::Contains { element, label } => {
                    let filters = probabilistic_read(&state.filters, "probabilistic filter store");
                    let filter = filters.get(collection).ok_or_else(|| {
                        RedDBError::NotFound(format!("FILTER '{}' not found", collection))
                    })?;
                    columns.push(label.clone());
                    record.set(label, Value::Boolean(filter.contains(element.as_bytes())));
                }
            }
        }
        Ok((columns, record))
    }
}

fn probabilistic_select_row_visible(
    runtime: &RedDBRuntime,
    query: &TableQuery,
    record: &UnifiedRecord,
) -> bool {
    if query.limit == Some(0) || query.offset.is_some_and(|offset| offset > 0) {
        return false;
    }
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    reddb_rql::sql_lowering::effective_table_filter(query).is_none_or(|filter| {
        super::join_filter::evaluate_runtime_filter_with_db(
            Some(&runtime.inner.db.snapshot()),
            record,
            &filter,
            Some(table_name),
            Some(table_alias),
        )
    })
}

fn projection_unqualified_column(projection: &Projection) -> Option<&str> {
    match projection {
        Projection::Field(FieldRef::TableColumn { table, column }, _) if table.is_empty() => {
            Some(column.as_str())
        }
        Projection::Column(column) => Some(column.as_str()),
        Projection::Alias(column, _) => Some(column.as_str()),
        _ => None,
    }
}

fn projection_function(projection: &Projection) -> Option<(&str, &[Projection])> {
    match projection {
        Projection::Function(name, args) => {
            let function = name.split_once(':').map(|(name, _)| name).unwrap_or(name);
            Some((function, args.as_slice()))
        }
        _ => None,
    }
}

fn projection_single_text_arg(function: &str, args: &[Projection]) -> RedDBResult<String> {
    if args.len() != 1 {
        return Err(RedDBError::Query(format!(
            "{function}(...) expects exactly one string literal"
        )));
    }
    match &args[0] {
        Projection::Column(column) => reddb_rql::projection_literal::literal_text(column)
            .map(ToString::to_string)
            .ok_or_else(|| {
                RedDBError::Query(format!("{function}(...) expects a string literal argument"))
            }),
        _ => Err(RedDBError::Query(format!(
            "{function}(...) expects a string literal argument"
        ))),
    }
}

fn probabilistic_projection_label(projection: &Projection, base: &str, index: usize) -> String {
    match projection {
        Projection::Field(FieldRef::TableColumn { column, .. }, Some(alias))
            if alias.eq_ignore_ascii_case(column) =>
        {
            numbered_probabilistic_label(base, index)
        }
        Projection::Field(_, Some(alias)) => alias.clone(),
        Projection::Alias(column, alias) if column.eq_ignore_ascii_case(alias) => {
            numbered_probabilistic_label(base, index)
        }
        Projection::Alias(_, alias) => alias.clone(),
        Projection::Function(name, _) => name
            .split_once(':')
            .map(|(_, alias)| {
                if is_generated_probabilistic_function_label(alias, base) {
                    numbered_probabilistic_label(base, index)
                } else {
                    alias.to_string()
                }
            })
            .unwrap_or_else(|| numbered_probabilistic_label(base, index)),
        _ => numbered_probabilistic_label(base, index),
    }
}

fn is_generated_probabilistic_function_label(alias: &str, base: &str) -> bool {
    alias
        .get(..base.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(base))
        && alias[base.len()..].starts_with('(')
}

fn numbered_probabilistic_label(base: &str, index: usize) -> String {
    if index == 0 {
        base.to_string()
    } else {
        format!("{base}_{}", index + 1)
    }
}

fn probabilistic_projection_form(projection: &ProbabilisticReadProjection) -> &'static str {
    match projection {
        ProbabilisticReadProjection::Cardinality { .. } => "SELECT CARDINALITY",
        ProbabilisticReadProjection::Freq { .. } => "FREQ(...)",
        ProbabilisticReadProjection::Contains { .. } => "CONTAINS(...)",
    }
}

#[cfg(test)]
mod recovery_tests {
    use crate::{RedDBOptions, RedDBRuntime};

    #[test]
    fn probabilistic_checkpoint_serializes_concurrent_mutations() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("data.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime =
            std::sync::Arc::new(RedDBRuntime::with_options(options.clone()).expect("runtime"));
        runtime
            .execute_query("CREATE SKETCH frequencies")
            .expect("create sketch");
        runtime.checkpoint().expect("baseline checkpoint");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let mut workers = Vec::new();
        for _ in 0..2 {
            let runtime = std::sync::Arc::clone(&runtime);
            let barrier = std::sync::Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..10 {
                    runtime
                        .execute_query("SKETCH ADD frequencies 'red' 1")
                        .expect("add");
                }
            }));
        }
        barrier.wait();
        for _ in 0..3 {
            runtime.checkpoint().expect("concurrent checkpoint");
        }
        for worker in workers {
            worker.join().expect("worker");
        }
        runtime.checkpoint().expect("final checkpoint");
        runtime.graceful_shutdown(false).expect("shutdown");
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        let count = reopened
            .execute_query("SKETCH COUNT frequencies 'red'")
            .expect("sketch count");
        assert_eq!(
            count.result.records[0]
                .get("estimate")
                .expect("estimate")
                .display_string(),
            "20"
        );
        reopened
            .graceful_shutdown(false)
            .expect("reopened shutdown");
    }

    #[test]
    fn probabilistic_snapshot_recovery_survives_interruption() {
        const CHILD: &str = "REDDB_TEST_PROBABILISTIC_SNAPSHOT_PATH";
        const TEST: &str = "runtime::impl_probabilistic::recovery_tests::probabilistic_snapshot_recovery_survives_interruption";
        if let Some(path) = std::env::var_os(CHILD) {
            let options = RedDBOptions::persistent(std::path::PathBuf::from(path))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true);
            let runtime = RedDBRuntime::with_options(options).expect("runtime");
            for query in [
                "CREATE HLL visitors",
                "CREATE SKETCH frequencies",
                "CREATE FILTER seen",
            ] {
                runtime.execute_query(query).expect("create structure");
            }
            runtime.checkpoint().expect("baseline checkpoint");
            for query in [
                "HLL ADD visitors 'alice' 'bob' 'carol'",
                "SKETCH ADD frequencies 'red' 3",
                "FILTER ADD seen 'alice'",
                "CREATE TABLE ordinary (id INT)",
            ] {
                runtime.execute_query(query).expect("acknowledged mutation");
            }
            let hook = std::env::var("REDDB_TEST_PROBABILISTIC_SNAPSHOT_HOOK").expect("fault hook");
            std::env::set_var(hook, "1");
            runtime.checkpoint().expect("fault injection");
            panic!("snapshot interruption was not reached");
        }
        for (hook, code) in [
            ("REDDB_TEST_EXIT_AFTER_PROBABILISTIC_SNAPSHOT_WAL", 213),
            ("REDDB_TEST_EXIT_AFTER_PROBABILISTIC_SNAPSHOT_BLOB", 214),
        ] {
            let directory = tempfile::tempdir().expect("temporary database");
            let path = directory.path().join("data.rdb");
            let child =
                std::process::Command::new(std::env::current_exe().expect("test executable"))
                    .args(["--exact", TEST, "--nocapture"])
                    .env(CHILD, &path)
                    .env("REDDB_TEST_PROBABILISTIC_SNAPSHOT_HOOK", hook)
                    .output()
                    .expect("child process");
            assert_eq!(
                child.status.code(),
                Some(code),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            let options = RedDBOptions::persistent(&path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true);
            for _ in 0..2 {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("recover runtime");
                let hll = runtime
                    .execute_query("HLL COUNT visitors")
                    .expect("HLL count");
                assert_eq!(
                    hll.result.records[0]
                        .get("count")
                        .expect("count")
                        .display_string(),
                    "3"
                );
                let sketch = runtime
                    .execute_query("SKETCH COUNT frequencies 'red'")
                    .expect("sketch count");
                assert_eq!(
                    sketch.result.records[0]
                        .get("estimate")
                        .expect("estimate")
                        .display_string(),
                    "3"
                );
                let filter = runtime
                    .execute_query("FILTER CHECK seen 'alice'")
                    .expect("filter check");
                assert_eq!(
                    filter.result.records[0]
                        .get("exists")
                        .expect("exists")
                        .display_string(),
                    "true"
                );
                runtime.checkpoint().expect("recovered checkpoint");
                runtime.graceful_shutdown(false).expect("shutdown");
            }
        }
    }

    fn options_in(directory: &tempfile::TempDir) -> RedDBOptions {
        // The files of a server, not the single one of an embedded database.
        RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile")
    }

    fn answers(runtime: &RedDBRuntime) -> [String; 3] {
        [
            ("SKETCH COUNT frequencies 'red'", "estimate"),
            ("HLL COUNT visitors", "count"),
            ("FILTER CHECK seen 'carol'", "exists"),
        ]
        .map(|(question, column)| {
            let answer = runtime.execute_query(question).expect(question);
            let value = answer.result.records[0].get(column).expect(column);
            value.display_string()
        })
    }

    fn run_all(runtime: &RedDBRuntime, statements: &[&str]) {
        for sql in statements {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }

    fn open_replica(directory: &tempfile::TempDir) -> RedDBRuntime {
        let options = options_in(directory).with_background_work(false);
        let runtime = RedDBRuntime::with_options(options).expect("replica");
        let primary_addr = "127.0.0.1:1".to_string();
        let role = crate::replication::ReplicationRole::Replica { primary_addr };
        runtime.write_gate().set_role(role);
        runtime
    }

    /// Applies what the log of the primary has beyond `applier`.
    fn follow(
        primary: &RedDBRuntime,
        applier: &crate::replication::logical::LogicalChangeApplier,
        replica: &RedDBRuntime,
        one_by_one: bool,
    ) {
        use crate::replication::cdc::ChangeRecord;
        let log = primary.primary_replication().expect("primary");
        let records = log
            .wal_buffer
            .read_since(applier.last_applied_lsn(), usize::MAX);
        let changes: Vec<_> = records
            .iter()
            .map(|(_, bytes)| ChangeRecord::decode(bytes).expect("record"))
            .collect();
        for change in &changes {
            applier
                .apply(
                    &replica.db(),
                    change,
                    crate::replication::logical::ApplyMode::Replica,
                )
                .expect("apply");
            super::super::impl_replica_loop::sync_replicated_change_aux_state(replica, change);
            if one_by_one {
                replica.drop_own_sketch_rows(std::slice::from_ref(change));
            }
        }
        if !one_by_one {
            replica.drop_own_sketch_rows(&changes);
        }
    }

    const CREATE_ALL: &[&str] = &[
        "CREATE SKETCH frequencies",
        "CREATE HLL visitors",
        "CREATE FILTER seen",
    ];

    /// Servers that stop without a checkpoint, first on their own and then as a
    /// primary, where each change stores the whole sketch.
    #[test]
    fn a_change_counts_once_after_a_kill() {
        let primary = crate::replication::ReplicationConfig::primary;
        let single = crate::replication::ReplicationConfig::standalone;
        for [first, second] in [
            [primary(), primary()],
            [single(), primary()],
            [primary(), single()],
            [single(), single()],
        ] {
            let what = format!("{:?}, then {:?}", first.role, second.role);
            let directory = tempfile::tempdir().expect("directory");
            let options = options_in(&directory);
            let open = |replication: &crate::replication::ReplicationConfig| {
                let options = options.clone().with_replication(replication.clone());
                RedDBRuntime::with_options(options)
                    .unwrap_or_else(|error| panic!("{what}: {error}"))
            };
            let runtime = open(&first);
            run_all(&runtime, CREATE_ALL);
            run_all(&runtime, &["SKETCH ADD frequencies 'red' 1"]);
            runtime.checkpoint().expect("checkpoint");
            run_all(
                &runtime,
                &[
                    "SKETCH ADD frequencies 'red' 1",
                    "HLL ADD visitors 'alice' 'bob'",
                    "FILTER ADD seen 'carol'",
                    "FILTER ADD seen 'carol'",
                ],
            );
            drop(runtime);
            let runtime = open(&second);
            assert_eq!(answers(&runtime), ["2", "2", "true"], "{what}");
            run_all(
                &runtime,
                &[
                    "SKETCH ADD frequencies 'red' 1",
                    "HLL ADD visitors 'carol'",
                    "FILTER DELETE seen 'carol'",
                ],
            );
            assert_eq!(answers(&runtime), ["3", "3", "true"], "{what}");
            drop(runtime);
            let runtime = open(&second);
            assert_eq!(answers(&runtime), ["3", "3", "true"], "{what}");
            run_all(
                &runtime,
                &["FILTER DELETE seen 'carol'", "DROP HLL visitors"],
            );
            drop(runtime);
            let runtime = open(&first);
            assert!(
                runtime.execute_query("HLL COUNT visitors").is_err(),
                "{what}"
            );
            run_all(&runtime, &["CREATE HLL visitors"]);
            assert_eq!(answers(&runtime), ["3", "0", "false"], "{what}");
        }
    }

    /// What older versions leave in the log: a change next to the row that has
    /// it, and a change of a sketch whose row was removed to be written again.
    #[test]
    fn logs_of_older_versions_start_and_count_once() {
        let directory = tempfile::tempdir().expect("directory");
        let options = options_in(&directory);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        run_all(&runtime, CREATE_ALL);
        runtime.checkpoint().expect("checkpoint");
        run_all(&runtime, &["SKETCH ADD frequencies 'red' 3"]);
        let sketch = {
            let sketches = runtime.inner.probabilistic.sketches.read();
            sketches["frequencies"].as_bytes()
        };
        runtime
            .persist_probabilistic_collection_state("sketch", "frequencies", &sketch)
            .expect("row");
        let (rows, _) = runtime.sketch_state_rows("visitors").expect("rows");
        assert_eq!(rows.len(), 1);
        run_all(&runtime, &["HLL ADD visitors 'alice'"]);
        runtime
            .remove_sketch_rows(super::SKETCHES_STATE_COLLECTION, &rows)
            .expect("remove");
        drop(runtime);

        let runtime = RedDBRuntime::with_options(options).expect("start");
        assert!(runtime.execute_query("HLL COUNT visitors").is_err());
        run_all(&runtime, &["CREATE HLL visitors"]);
        assert_eq!(answers(&runtime), ["3", "0", "false"]);
    }

    /// A replica that ran an older version has a row of its own, with a higher
    /// version than the rows it gets.
    #[test]
    fn a_replica_shows_the_sketch_of_its_primary_after_a_restart() {
        use crate::replication::logical::LogicalChangeApplier;
        let directories = [(); 2].map(|_| tempfile::tempdir().expect("directory"));
        let primary = options_in(&directories[0])
            .with_replication(crate::replication::ReplicationConfig::primary());
        let primary = RedDBRuntime::with_options(primary).expect("primary");
        let open = || open_replica(&directories[1]);
        let replica = open();
        let applier = LogicalChangeApplier::new(0);
        let follow = |replica: &RedDBRuntime, one_by_one: bool| {
            follow(&primary, &applier, replica, one_by_one)
        };
        run_all(&primary, CREATE_ALL);
        run_all(&primary, &["FILTER ADD seen 'carol'"]);
        follow(&replica, true);
        for (one_by_one, count) in [(true, "3"), (false, "6")] {
            // What a checkpoint of an older version leaves.
            for (kind, name) in [("sketch", "frequencies"), ("hll", "visitors")] {
                let state = &replica.inner.probabilistic;
                let bytes = match kind {
                    "sketch" => state.sketches.read()[name].as_bytes(),
                    _ => state.hlls.read()[name].as_bytes().to_vec(),
                };
                for _ in 0..100 {
                    replica
                        .persist_probabilistic_collection_state(kind, name, &bytes)
                        .expect("row");
                }
            }
            run_all(
                &primary,
                &[
                    "SKETCH ADD frequencies 'red' 1",
                    "SKETCH ADD frequencies 'red' 2",
                    "HLL ADD visitors 'alice' 'bob'",
                ],
            );
            follow(&replica, one_by_one);
            assert_eq!(answers(&replica), [count, "2", "true"]);
            assert_eq!(answers(&primary), [count, "2", "true"]);
        }
        drop(replica);
        let replica = open();
        assert_eq!(answers(&replica), ["6", "2", "true"]);
        run_all(&primary, &["DROP HLL visitors"]);
        follow(&replica, true);
        drop(replica);
        let replica = open();
        assert!(replica.execute_query("HLL COUNT visitors").is_err());
    }

    /// A kill between the row of a change and its record: the replicas get the
    /// sketch with the first checkpoint after the start.
    #[test]
    fn a_replica_gets_a_change_that_a_kill_kept_from_it() {
        use crate::replication::logical::LogicalChangeApplier;
        let directories = [(); 2].map(|_| tempfile::tempdir().expect("directory"));
        let options = options_in(&directories[0])
            .with_replication(crate::replication::ReplicationConfig::primary());
        let open = || RedDBRuntime::with_options(options.clone()).expect("primary");
        let replica = open_replica(&directories[1]);
        let primary = open();
        run_all(&primary, CREATE_ALL);
        run_all(
            &primary,
            &[
                "CREATE HLL dropped",
                "SKETCH ADD frequencies 'red' 1",
                "HLL ADD visitors 'alice' 'bob'",
            ],
        );
        follow(&primary, &LogicalChangeApplier::new(0), &replica, true);
        assert_eq!(answers(&replica), ["1", "2", "false"]);
        run_all(&replica, &["HLL COUNT dropped"]);

        let changed = {
            let state = &primary.inner.probabilistic;
            let mut sketches = state.sketches.write();
            let sketch = sketches.get_mut("frequencies").expect("sketch");
            sketch.add(b"red", 5);
            let mut hlls = state.hlls.write();
            let hll = hlls.get_mut("visitors").expect("hll");
            hll.add(b"carol");
            let mut filters = state.filters.write();
            let filter = filters.get_mut("seen").expect("filter");
            assert!(filter.insert(b"carol"));
            [
                ("sketch", "frequencies", Some(sketch.as_bytes())),
                ("hll", "visitors", Some(hll.as_bytes().to_vec())),
                ("filter", "seen", Some(filter.as_bytes())),
                ("hll", "dropped", None),
            ]
        };
        for (kind, name, bytes) in changed {
            let (_, version) = primary.sketch_state_rows(name).expect("rows");
            let row = RedDBRuntime::sketch_state_row(kind, name, version + 1, bytes.as_deref());
            let store = primary.inner.db.snapshot().store();
            store
                .insert_auto(super::SKETCHES_STATE_COLLECTION, row)
                .expect("row");
        }
        drop(primary);
        // Until then a replica keeps what it had, also after a restart.
        drop(replica);
        let replica = open_replica(&directories[1]);
        assert_eq!(answers(&replica), ["1", "2", "false"]);

        let primary = open();
        assert_eq!(answers(&primary), ["6", "3", "true"]);
        primary.checkpoint().expect("checkpoint");
        follow(&primary, &LogicalChangeApplier::new(0), &replica, true);
        assert_eq!(answers(&replica), ["6", "3", "true"]);
        for runtime in [&primary, &replica] {
            let error = runtime.execute_query("HLL COUNT dropped");
            let error = error.err().expect("a dropped sketch");
            assert!(error.to_string().contains("not found"), "{error}");
        }
        // From now on a checkpoint writes only what changed.
        let rows = |name| primary.sketch_state_rows(name).expect("rows");
        let before = ["frequencies", "visitors", "seen", "dropped"].map(rows);
        primary.checkpoint().expect("checkpoint");
        assert_eq!(
            ["frequencies", "visitors", "seen", "dropped"].map(rows),
            before
        );
    }

    /// A sketch without its row, and a change of it in the log. The recovery
    /// refuses the folder. The server starts, and every read of that sketch is
    /// an error, never an empty answer or a zero.
    #[test]
    fn a_lost_sketch_is_an_error_for_the_recovery_and_for_every_read() {
        let directory = tempfile::tempdir().expect("directory");
        let source = directory.path().join("data.rdb");
        let options = RedDBOptions::persistent(&source)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let changes = [
            ("frequencies", "SKETCH ADD frequencies 'red' 1"),
            ("visitors", "HLL ADD visitors 'alice'"),
            ("seen", "FILTER ADD seen 'carol'"),
        ];
        for (number, (lost, _)) in changes.iter().enumerate() {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
            if number == 0 {
                run_all(&runtime, CREATE_ALL);
            }
            runtime.checkpoint().expect("checkpoint");
            for (_, change) in &changes[number..] {
                run_all(&runtime, &[*change]);
            }
            let (rows, _) = runtime.sketch_state_rows(lost).expect("rows");
            assert_eq!(rows.len(), 1, "{lost}");
            runtime
                .remove_sketch_rows(super::SKETCHES_STATE_COLLECTION, &rows)
                .expect("remove");
            drop(runtime);

            let recovered = directory.path().join(lost);
            let error = crate::storage::compact::recover_paged_wal(&source, &recovered)
                .expect_err("a change is lost");
            let error = error.to_string();
            assert!(
                error.contains("no base state") && error.contains(lost),
                "{error}"
            );
            assert!(!recovered.join("data.rdb").exists(), "{lost}");

            for after_a_checkpoint in [false, true] {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("start");
                let questions: &[&str] = match *lost {
                    "frequencies" => &[
                        "SKETCH COUNT frequencies 'red'",
                        "SKETCH INFO frequencies",
                        "SELECT FREQ('red') FROM frequencies",
                        "SKETCH ADD frequencies 'red' 1",
                    ],
                    "visitors" => &[
                        "HLL COUNT visitors",
                        "HLL INFO visitors",
                        "SELECT CARDINALITY FROM visitors",
                        "HLL ADD visitors 'alice'",
                    ],
                    _ => &[
                        "FILTER CHECK seen 'carol'",
                        "FILTER COUNT seen",
                        "FILTER INFO seen",
                        "SELECT CONTAINS('carol') FROM seen",
                        "FILTER ADD seen 'carol'",
                    ],
                };
                for question in questions {
                    let error = match runtime.execute_query(question) {
                        Ok(answer) => panic!("{question}: {:?}", answer.result.records),
                        Err(error) => error.to_string(),
                    };
                    assert!(
                        error.contains("not found"),
                        "{question}, {after_a_checkpoint}: {error}"
                    );
                }
                runtime.checkpoint().expect("checkpoint");
                drop(runtime);
            }
        }
    }

    /// What older versions could leave: a filter without room, and an element
    /// for it in the log.
    #[test]
    fn a_filter_without_room_does_not_stop_the_start() {
        let directory = tempfile::tempdir().expect("directory");
        let options = options_in(&directory);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        run_all(&runtime, &["CREATE FILTER small CAPACITY 4"]);
        let mut added = Vec::new();
        let refused = (0..100)
            .find(|number| {
                let sql = format!("FILTER ADD small 'element {number}'");
                let refused = runtime.execute_query(&sql).is_err();
                if !refused {
                    added.push(*number);
                }
                refused
            })
            .expect("a full filter");
        let element = format!("element {refused}").into_bytes();
        runtime
            .append_probabilistic_add_delta(super::PROB_WAL_KIND_FILTER, "small", vec![element])
            .expect("log");
        drop(runtime);
        let runtime = RedDBRuntime::with_options(options).expect("start");
        for number in added {
            let sql = format!("FILTER CHECK small 'element {number}'");
            let found = runtime.execute_query(&sql).expect(&sql);
            let found = found.result.records[0].get("exists").expect("exists");
            assert_eq!(found.display_string(), "true", "{sql}");
        }
    }

    /// A refused element once pushed out another one, which was then missing.
    #[test]
    fn a_refused_element_leaves_the_filter_as_it_was() {
        for replication in [
            crate::replication::ReplicationConfig::standalone(),
            crate::replication::ReplicationConfig::primary(),
        ] {
            let what = format!("{:?}", replication.role);
            let directory = tempfile::tempdir().expect("directory");
            let options = options_in(&directory).with_replication(replication);
            let open = || RedDBRuntime::with_options(options.clone()).expect("runtime");
            let mut runtime = open();
            run_all(&runtime, &["CREATE FILTER small CAPACITY 4"]);
            let state = |runtime: &RedDBRuntime| {
                let filters = runtime.inner.probabilistic.filters.read();
                filters["small"].as_bytes()
            };
            let mut added = Vec::new();
            let mut refused = 0;
            for number in 0..100 {
                let before = state(&runtime);
                let sql = format!("FILTER ADD small 'element {number}'");
                match runtime.execute_query(&sql) {
                    Ok(_) => added.push(number),
                    Err(error) => {
                        assert!(error.to_string().contains("is full"), "{what}: {error}");
                        assert_eq!(state(&runtime), before, "{what}: {sql}");
                        refused += 1;
                    }
                }
            }
            assert!(refused > 0 && !added.is_empty(), "{what}: {added:?}");
            let full = state(&runtime);
            for when in [
                "at once",
                "after a kill",
                "after a checkpoint and a restart",
            ] {
                if when != "at once" {
                    drop(runtime);
                    runtime = open();
                }
                assert_eq!(state(&runtime), full, "{what}, {when}");
                for number in &added {
                    let sql = format!("FILTER CHECK small 'element {number}'");
                    let found = runtime.execute_query(&sql).expect(&sql);
                    let found = found.result.records[0].get("exists").expect("exists");
                    assert_eq!(found.display_string(), "true", "{what}, {when}: {sql}");
                }
                if when == "after a kill" {
                    runtime.checkpoint().expect("checkpoint");
                }
            }
        }
    }

    #[test]
    fn a_checkpoint_leaves_unchanged_sketches_alone() {
        let directory = tempfile::tempdir().expect("directory");
        let options = options_in(&directory);
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        run_all(&runtime, CREATE_ALL);
        run_all(&runtime, &["SKETCH ADD frequencies 'red' 1"]);
        let version = |name| runtime.sketch_state_rows(name).expect("rows");
        let (changed, unchanged) = (version("frequencies"), version("seen"));
        for _ in 0..2 {
            runtime.checkpoint().expect("checkpoint");
            assert_eq!(version("seen"), unchanged);
            let (rows, saved) = version("frequencies");
            assert_eq!((rows.len(), saved), (1, changed.1 + 1));
        }
    }

    #[test]
    fn probabilistic_state_persists_in_own_collection_without_polluting_red_config() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("data.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);

        let assert_red_config_clean = |rt: &RedDBRuntime| {
            let store = rt.inner.db.snapshot().store();
            if let Some(manager) = store.get_collection("red.config") {
                let mut polluted = Vec::new();
                manager
                    .try_for_each_entity(usize::MAX, |entity| {
                        if let super::EntityData::Row(row) = &entity.data {
                            if let Some(super::Value::Text(key)) = row.get_field("key") {
                                if key.starts_with(super::PROB_HLL_STATE_PREFIX)
                                    || key.starts_with(super::PROB_SKETCH_STATE_PREFIX)
                                    || key.starts_with(super::PROB_FILTER_STATE_PREFIX)
                                    || key.as_ref() == super::PROB_ENCODING_MARKER_KEY
                                {
                                    polluted.push(key.to_string());
                                }
                            }
                        }
                        true
                    })
                    .expect("scan red.config");
                assert!(
                    polluted.is_empty(),
                    "red.config must not contain probabilistic keys, found: {polluted:?}"
                );
            }
        };

        let runtime = RedDBRuntime::with_options(options.clone()).expect("open runtime");
        for query in [
            "CREATE HLL active_tenants_hll",
            "CREATE SKETCH top_endpoints_sketch",
            "CREATE FILTER dedup_events_filter CAPACITY 5000",
            "HLL ADD active_tenants_hll 't1' 't2' 't3'",
            "SKETCH ADD top_endpoints_sketch '/v1/metrics' 15",
            "FILTER ADD dedup_events_filter 'evt-seed'",
        ] {
            runtime.execute_query(query).expect("seed query");
        }
        assert_red_config_clean(&runtime);
        runtime.checkpoint().expect("checkpoint 1");
        assert_red_config_clean(&runtime);

        // Post-checkpoint WAL deltas must replay cleanly on top of own-collection state.
        for query in [
            "HLL ADD active_tenants_hll 't4'",
            "SKETCH ADD top_endpoints_sketch '/v1/metrics' 5",
            "FILTER ADD dedup_events_filter 'evt-sigkill'",
        ] {
            runtime.execute_query(query).expect("delta query");
        }
        assert_red_config_clean(&runtime);
        drop(runtime);

        let reopened = RedDBRuntime::with_options(options.clone()).expect("reopen runtime");
        assert_red_config_clean(&reopened);
        let sketch = reopened
            .execute_query("SKETCH COUNT top_endpoints_sketch '/v1/metrics'")
            .expect("sketch count");
        assert_eq!(
            sketch.result.records[0]
                .get("estimate")
                .expect("estimate")
                .display_string(),
            "20"
        );
        for elem in ["evt-seed", "evt-sigkill"] {
            let filter = reopened
                .execute_query(&format!("FILTER CHECK dedup_events_filter '{elem}'"))
                .expect("filter check");
            assert_eq!(
                filter.result.records[0]
                    .get("exists")
                    .expect("exists")
                    .display_string(),
                "true"
            );
        }
        let hll = reopened
            .execute_query("HLL COUNT active_tenants_hll")
            .expect("hll count");
        assert_eq!(
            hll.result.records[0]
                .get("count")
                .expect("count")
                .display_string(),
            "4"
        );
        reopened
            .execute_query("DROP SKETCH top_endpoints_sketch")
            .expect("drop sketch");
        reopened.checkpoint().expect("checkpoint after drop");
        assert_red_config_clean(&reopened);
        reopened.graceful_shutdown(false).expect("shutdown");
        drop(reopened);

        let reopened_after_drop = RedDBRuntime::with_options(options).expect("reopen after drop");
        assert_red_config_clean(&reopened_after_drop);
        assert!(
            reopened_after_drop
                .execute_query("SKETCH COUNT top_endpoints_sketch '/v1/metrics'")
                .is_err(),
            "dropped sketch must stay dropped after restart"
        );
        reopened_after_drop
            .graceful_shutdown(false)
            .expect("shutdown");
    }

    #[test]
    fn probabilistic_versioned_collection_state_beats_stale_higher_entity_id() {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("data.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("open runtime");
        runtime
            .execute_query("CREATE FILTER ddl_filter CAPACITY 1000")
            .expect("create filter");
        runtime.checkpoint().expect("baseline checkpoint");

        // Persist a versioned replicated row (`prob_version >= 2`) alongside a
        // stale unversioned row with a much higher raw EntityId (`3 << 48 | 999_999`).
        let mut live_filter = crate::storage::primitives::cuckoo_filter::CuckooFilter::new(1000);
        assert!(live_filter.insert(b"evt-seed"));
        assert!(live_filter.insert(b"evt-sigkill"));
        runtime
            .persist_probabilistic_collection_state("filter", "ddl_filter", &live_filter.as_bytes())
            .expect("persist versioned filter");
        let empty_filter = crate::storage::primitives::cuckoo_filter::CuckooFilter::new(1000);
        let stale_high_id = super::EntityId::new((3u64 << 48) | 999_999);
        let stale_entity = super::UnifiedEntity::new(
            stale_high_id,
            super::EntityKind::TableRow {
                table: std::sync::Arc::from("ddl_filter"),
                row_id: 999_999,
            },
            super::EntityData::Row(crate::storage::RowData {
                columns: Vec::new(),
                named: Some(Box::new(
                    [
                        (
                            "key".to_string(),
                            super::Value::text("ddl_filter".to_string()),
                        ),
                        (
                            super::PROB_STATE_KIND_FIELD.to_string(),
                            super::Value::text("filter".to_string()),
                        ),
                        (
                            "value".to_string(),
                            super::Value::Blob(empty_filter.as_bytes()),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        runtime
            .inner
            .db
            .snapshot()
            .store()
            .insert_auto("ddl_filter", stale_entity)
            .expect("insert stale unversioned high-id row");
        drop(runtime);

        let reopened = RedDBRuntime::with_options(options).expect("reopen runtime");
        for elem in ["evt-seed", "evt-sigkill"] {
            let res = reopened
                .execute_query(&format!("FILTER CHECK ddl_filter '{elem}'"))
                .expect("filter check");
            assert_eq!(
                res.result.records[0]
                    .get("exists")
                    .expect("exists")
                    .display_string(),
                "true",
                "versioned replicated filter state must beat unversioned high EntityId row for {elem}"
            );
        }
        reopened.graceful_shutdown(false).expect("shutdown");
        drop(reopened);
    }
}

#[cfg(test)]
mod b148_tests {
    use crate::{RedDBOptions, RedDBRuntime};

    #[test]
    fn b148_oversized_create_statements_are_rejected_before_allocation() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        for (name, statement, bound) in [
            (
                "s",
                "CREATE SKETCH s WIDTH 1000000000000 DEPTH 8",
                "counters",
            ),
            (
                "s",
                "CREATE SKETCH s WIDTH 8 DEPTH 1000000000000",
                "counters",
            ),
            (
                "s",
                "CREATE SKETCH s WIDTH 9223372036854775807 DEPTH 9223372036854775807",
                "counters",
            ),
            ("s", "CREATE SKETCH s WIDTH 8388609 DEPTH 1", "counters"),
            ("f", "CREATE FILTER f CAPACITY 33554433", "CAPACITY"),
            ("f", "CREATE FILTER f CAPACITY 1000000000000", "CAPACITY"),
            (
                "f",
                "CREATE FILTER f CAPACITY 9223372036854775807",
                "CAPACITY",
            ),
            ("v", "CREATE VECTOR v DIM 65537 METRIC cosine", "DIM"),
            (
                "v",
                "CREATE VECTOR v DIM 1000000000000 METRIC cosine",
                "DIM",
            ),
            (
                "v",
                "CREATE VECTOR v DIM 9223372036854775807 METRIC cosine",
                "DIM",
            ),
            (
                "v",
                "CREATE COLLECTION v KIND vector.turbo DIM 9223372036854775807",
                "DIM",
            ),
        ] {
            let error = runtime
                .execute_query(statement)
                .expect_err(statement)
                .to_string();
            assert!(error.contains("must not exceed"), "{statement}: {error}");
            assert!(error.contains(bound), "{statement}: {error}");
            assert!(
                runtime.db().store().get_collection(name).is_none(),
                "{statement} must leave nothing behind"
            );
        }

        // The names stay free, and sizes within the bounds keep working.
        for statement in [
            "CREATE SKETCH s WIDTH 100000 DEPTH 8",
            "SKETCH ADD s 'a' 2",
            "CREATE FILTER f CAPACITY 500000",
            "FILTER ADD f 'a'",
            "CREATE VECTOR v DIM 4096 METRIC cosine",
            "CREATE VECTOR widest DIM 65536 METRIC cosine",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
    }
}
