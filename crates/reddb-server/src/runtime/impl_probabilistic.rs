//! Execution of probabilistic data structure commands (HLL, SKETCH, FILTER)

use super::*;
use crate::storage::primitives::{
    count_min_sketch::CountMinSketch, cuckoo_filter::CuckooFilter, hyperloglog::HyperLogLog,
};
use parking_lot::RwLock;

#[path = "vcs_probabilistic.rs"]
mod vcs;

const PROB_HLL_STATE_PREFIX: &str = "probabilistic.hll.";
const PROB_SKETCH_STATE_PREFIX: &str = "probabilistic.sketch.";
const PROB_FILTER_STATE_PREFIX: &str = "probabilistic.filter.";
const PROB_ENCODING_MARKER_KEY: &str = "probabilistic.state_encoding";
const PROB_ENCODING_RAW_V1: &str = "raw-v1";
const PROB_WAL_KIND_HLL: u8 = 1;
const PROB_WAL_KIND_SKETCH: u8 = 2;
const PROB_WAL_KIND_FILTER: u8 = 3;
const PROB_WAL_OP_ADD: u8 = 1;
const PROB_WAL_OP_DELETE: u8 = 2;
const PROB_WAL_OP_SNAPSHOT: u8 = 3;
const PROB_WAL_OP_DROP: u8 = 4;

fn probabilistic_select_result(
    raw_query: &str,
    statement: &'static str,
    fields: &[(&str, Value)],
) -> RuntimeQueryResult {
    let mut result = UnifiedResult::with_columns(fields.iter().map(|(k, _)| (*k).into()).collect());
    let mut record = UnifiedRecord::new();
    for (k, v) in fields {
        record.set(*k, v.clone());
    }
    result.push(record);
    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: QueryMode::Sql,
        statement,
        engine: "runtime-probabilistic",
        result,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }
}

fn merge_hlls(
    hlls: &HashMap<String, HyperLogLog>,
    operation: &str,
    names: &[String],
    empty_err: &str,
) -> RedDBResult<HyperLogLog> {
    let first_name = names
        .first()
        .ok_or_else(|| RedDBError::Query(empty_err.to_string()))?;
    let first = hlls
        .get(first_name)
        .ok_or_else(|| RedDBError::NotFound(format!("HLL '{first_name}' not found")))?;
    let expected_precision = first.precision();
    let mut merged =
        HyperLogLog::with_precision(expected_precision).expect("loaded HLL precision is valid");
    for name in names {
        let hll = hlls
            .get(name)
            .ok_or_else(|| RedDBError::NotFound(format!("HLL '{name}' not found")))?;
        if hll.precision() != expected_precision {
            return Err(hll_precision_mismatch_error(
                operation,
                first_name,
                expected_precision,
                name,
                hll.precision(),
            ));
        }
        merged.merge(hll);
    }
    Ok(merged)
}

fn probabilistic_collection_contract(
    name: &str,
    model: crate::catalog::CollectionModel,
) -> crate::physical::CollectionContract {
    let now = crate::utils::now_unix_millis() as u128;
    super::impl_ddl::base_collection_contract_at(
        name.to_string(),
        model,
        crate::catalog::SchemaMode::Dynamic,
        crate::physical::ContractOrigin::Explicit,
        now,
    )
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
    migrated_from_legacy_hex: bool,
}

impl RedDBRuntime {
    fn load_probabilistic_map<T>(
        &self,
        prefix: &str,
        kind: &str,
        reject_legacy_hex: bool,
        target: &RwLock<HashMap<String, T>>,
        decode: impl Fn(&[u8]) -> Option<T>,
    ) -> RedDBResult<bool> {
        let entries = self.latest_probabilistic_state_entries(prefix, kind, reject_legacy_hex)?;
        let mut map = target.write();
        let mut migrated = false;
        for entry in entries {
            let item = decode(&entry.bytes).ok_or_else(|| {
                RedDBError::Internal(format!(
                    "invalid persisted {kind} state for '{}'",
                    entry.name
                ))
            })?;
            if entry.migrated_from_legacy_hex {
                self.persist_probabilistic_blob(prefix, &entry.name, &entry.bytes)?;
                migrated = true;
            }
            map.insert(entry.name, item);
        }
        Ok(migrated)
    }

    pub(crate) fn load_probabilistic_state(&self) -> RedDBResult<()> {
        let reject_legacy_hex = self.probabilistic_raw_encoding_marker()?;
        let mut migrated = self.load_probabilistic_map(
            PROB_HLL_STATE_PREFIX,
            "HLL",
            reject_legacy_hex,
            &self.inner.probabilistic.hlls,
            |bytes| HyperLogLog::from_bytes(bytes.to_vec()),
        )?;
        migrated |= self.load_probabilistic_map(
            PROB_SKETCH_STATE_PREFIX,
            "SKETCH",
            reject_legacy_hex,
            &self.inner.probabilistic.sketches,
            CountMinSketch::from_bytes,
        )?;
        migrated |= self.load_probabilistic_map(
            PROB_FILTER_STATE_PREFIX,
            "FILTER",
            reject_legacy_hex,
            &self.inner.probabilistic.filters,
            CuckooFilter::from_bytes,
        )?;
        if migrated {
            self.persist_probabilistic_encoding_marker()?;
        }
        self.apply_replayed_probabilistic_deltas()?;
        Ok(())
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
            let Some(named) = &row.named else {
                return true;
            };
            let Some(Value::Text(key)) = named.get("key") else {
                return true;
            };
            let Some(encoded_name) = key.strip_prefix(prefix) else {
                return true;
            };
            let value = match named.get("value") {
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
                Value::Blob(bytes) => entries.push(ProbabilisticStateEntry {
                    name,
                    bytes,
                    migrated_from_legacy_hex: false,
                }),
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
                    entries.push(ProbabilisticStateEntry {
                        name,
                        bytes,
                        migrated_from_legacy_hex: true,
                    });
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
            let Some(named) = &row.named else {
                return true;
            };
            let Some(Value::Text(key)) = named.get("key") else {
                return true;
            };
            if key.as_ref() != PROB_ENCODING_MARKER_KEY {
                return true;
            }
            let is_raw = matches!(
                named.get("value"),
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
        let key = format!("{prefix}{}", hex::encode(name.as_bytes()));
        self.compact_config_key(&key)?;
        self.insert_config_value(&key, Value::Blob(bytes.to_vec()))?;
        self.persist_probabilistic_encoding_marker()?;
        Ok(())
    }

    fn delete_probabilistic_blob(&self, prefix: &str, name: &str) -> RedDBResult<()> {
        let key = format!("{prefix}{}", hex::encode(name.as_bytes()));
        self.compact_config_key(&key)?;
        self.insert_config_value(&key, Value::Null)?;
        Ok(())
    }

    pub(crate) fn persist_probabilistic_snapshots(&self) -> RedDBResult<()> {
        let replayed_names = self.inner.probabilistic.replayed_names.lock().clone();
        for (kind, name) in replayed_names {
            let (prefix, present) = match kind {
                PROB_WAL_KIND_HLL => (
                    PROB_HLL_STATE_PREFIX,
                    self.inner.probabilistic.hlls.read().contains_key(&name),
                ),
                PROB_WAL_KIND_SKETCH => (
                    PROB_SKETCH_STATE_PREFIX,
                    self.inner.probabilistic.sketches.read().contains_key(&name),
                ),
                PROB_WAL_KIND_FILTER => (
                    PROB_FILTER_STATE_PREFIX,
                    self.inner.probabilistic.filters.read().contains_key(&name),
                ),
                _ => {
                    return Err(RedDBError::Internal(
                        "unknown probabilistic WAL kind".into(),
                    ))
                }
            };
            if !present {
                self.append_probabilistic_drop_delta(kind, &name)?;
                self.delete_probabilistic_blob(prefix, &name)?;
            }
        }
        let hll_snapshots: Vec<(String, Vec<u8>)> = self
            .inner
            .probabilistic
            .hlls
            .read()
            .iter()
            .map(|(name, hll)| (name.clone(), hll.as_bytes().to_vec()))
            .collect();
        for (name, bytes) in hll_snapshots {
            self.append_probabilistic_snapshot_delta(PROB_WAL_KIND_HLL, &name, bytes.clone())?;
            #[cfg(test)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_PROBABILISTIC_SNAPSHOT_WAL").is_some() {
                std::process::exit(213);
            }
            self.persist_probabilistic_blob(PROB_HLL_STATE_PREFIX, &name, &bytes)?;
            #[cfg(test)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_PROBABILISTIC_SNAPSHOT_BLOB").is_some() {
                std::process::exit(214);
            }
        }
        let sketch_snapshots: Vec<(String, Vec<u8>)> = self
            .inner
            .probabilistic
            .sketches
            .read()
            .iter()
            .map(|(name, s)| (name.clone(), s.as_bytes()))
            .collect();
        for (name, bytes) in sketch_snapshots {
            self.append_probabilistic_snapshot_delta(PROB_WAL_KIND_SKETCH, &name, bytes.clone())?;
            self.persist_probabilistic_blob(PROB_SKETCH_STATE_PREFIX, &name, &bytes)?;
        }
        let filter_snapshots: Vec<(String, Vec<u8>)> = self
            .inner
            .probabilistic
            .filters
            .read()
            .iter()
            .map(|(name, f)| (name.clone(), f.as_bytes()))
            .collect();
        for (name, bytes) in filter_snapshots {
            self.append_probabilistic_snapshot_delta(PROB_WAL_KIND_FILTER, &name, bytes.clone())?;
            self.persist_probabilistic_blob(PROB_FILTER_STATE_PREFIX, &name, &bytes)?;
        }
        Ok(())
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
        self.inner
            .db
            .snapshot()
            .store()
            .append_probabilistic_delta_record(kind, operation, name, operands)
            .map_err(|err| RedDBError::Internal(format!("append probabilistic WAL delta: {err}")))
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
                return Err(RedDBError::Internal(format!(
                    "probabilistic WAL mutation has no base state for '{name}'"
                )));
            }
            if operation == PROB_WAL_OP_DROP && !operands.is_empty() {
                return Err(RedDBError::Internal(
                    "invalid probabilistic WAL drop".into(),
                ));
            }
            let filter_add = (kind == PROB_WAL_KIND_FILTER && operation == PROB_WAL_OP_ADD)
                .then(|| operands.first().cloned())
                .flatten();
            self.apply_replayed_probabilistic_delta(kind, operation, &name, operands)?;
            if let Some(element) = filter_add {
                if !self
                    .inner
                    .probabilistic
                    .filters
                    .read()
                    .get(&name)
                    .is_some_and(|filter| filter.contains(&element))
                {
                    return Err(RedDBError::Internal(
                        "probabilistic WAL filter insert failed".into(),
                    ));
                }
            }
            self.inner
                .probabilistic
                .replayed_names
                .lock()
                .insert((kind, name));
        }
        Ok(())
    }

    /// Materialize runtime-owned WAL state on an isolated offline recovery copy.
    pub(crate) fn persist_offline_probabilistic_recovery(
        &self,
        deltas: Vec<(u8, u8, String, Vec<Vec<u8>>)>,
    ) -> RedDBResult<()> {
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
            let (prefix, bytes) = match kind {
                PROB_WAL_KIND_HLL => (
                    PROB_HLL_STATE_PREFIX,
                    self.inner
                        .probabilistic
                        .hlls
                        .read()
                        .get(&name)
                        .map(|h| h.as_bytes().to_vec()),
                ),
                PROB_WAL_KIND_SKETCH => (
                    PROB_SKETCH_STATE_PREFIX,
                    self.inner
                        .probabilistic
                        .sketches
                        .read()
                        .get(&name)
                        .map(|s| s.as_bytes()),
                ),
                PROB_WAL_KIND_FILTER => (
                    PROB_FILTER_STATE_PREFIX,
                    self.inner
                        .probabilistic
                        .filters
                        .read()
                        .get(&name)
                        .map(|f| f.as_bytes()),
                ),
                _ => unreachable!("kind validated above"),
            };
            if let Some(bytes) = bytes {
                self.append_probabilistic_snapshot_delta(kind, &name, bytes.clone())?;
                self.persist_probabilistic_blob(prefix, &name, &bytes)?;
            } else {
                self.append_probabilistic_drop_delta(kind, &name)?;
                self.delete_probabilistic_blob(prefix, &name)?;
            }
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
        let p = &self.inner.probabilistic;
        match (kind, operation) {
            (PROB_WAL_KIND_HLL, PROB_WAL_OP_SNAPSHOT) => {
                let bytes = single_probabilistic_operand(operands, "HLL snapshot")?;
                let hll = HyperLogLog::from_bytes(bytes).ok_or_else(|| {
                    RedDBError::Internal(format!("invalid WAL HLL snapshot for '{name}'"))
                })?;
                p.hlls.write().insert(name.to_string(), hll);
            }
            (PROB_WAL_KIND_HLL, PROB_WAL_OP_ADD) => {
                if let Some(hll) = p.hlls.write().get_mut(name) {
                    for element in operands {
                        hll.add(&element);
                    }
                }
            }
            (PROB_WAL_KIND_HLL, PROB_WAL_OP_DROP) => {
                p.hlls.write().remove(name);
            }
            (PROB_WAL_KIND_SKETCH, PROB_WAL_OP_SNAPSHOT) => {
                let bytes = single_probabilistic_operand(operands, "SKETCH snapshot")?;
                let sketch = CountMinSketch::from_bytes(&bytes).ok_or_else(|| {
                    RedDBError::Internal(format!("invalid WAL SKETCH snapshot for '{name}'"))
                })?;
                p.sketches.write().insert(name.to_string(), sketch);
            }
            (PROB_WAL_KIND_SKETCH, PROB_WAL_OP_ADD) => {
                let (element, count) = sketch_add_operands(operands)?;
                if let Some(sketch) = p.sketches.write().get_mut(name) {
                    sketch.add(&element, count);
                }
            }
            (PROB_WAL_KIND_SKETCH, PROB_WAL_OP_DROP) => {
                p.sketches.write().remove(name);
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_SNAPSHOT) => {
                let bytes = single_probabilistic_operand(operands, "FILTER snapshot")?;
                let filter = CuckooFilter::from_bytes(&bytes).ok_or_else(|| {
                    RedDBError::Internal(format!("invalid WAL FILTER snapshot for '{name}'"))
                })?;
                p.filters.write().insert(name.to_string(), filter);
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_ADD) => {
                let element = single_probabilistic_operand(operands, "FILTER ADD")?;
                if let Some(filter) = p.filters.write().get_mut(name) {
                    let _ = filter.insert(&element);
                }
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_DELETE) => {
                let element = single_probabilistic_operand(operands, "FILTER DELETE")?;
                if let Some(filter) = p.filters.write().get_mut(name) {
                    let _ = filter.delete(&element);
                }
            }
            (PROB_WAL_KIND_FILTER, PROB_WAL_OP_DROP) => {
                p.filters.write().remove(name);
            }
            _ => {
                return Err(RedDBError::Internal(format!(
                    "unknown probabilistic WAL delta kind={kind} operation={operation}"
                )));
            }
        }
        Ok(())
    }

    fn persist_probabilistic_encoding_marker(&self) -> RedDBResult<()> {
        self.compact_config_key(PROB_ENCODING_MARKER_KEY)?;
        self.insert_config_value(
            PROB_ENCODING_MARKER_KEY,
            Value::text(PROB_ENCODING_RAW_V1.to_string()),
        )
    }

    fn compact_config_key(&self, key: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection("red.config") else {
            return Ok(());
        };
        let mut ids = Vec::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            if let EntityData::Row(row) = &entity.data {
                if matches!(row.named.as_ref().and_then(|named| named.get("key")), Some(Value::Text(candidate)) if candidate.as_ref() == key) {
                    ids.push(entity.id);
                }
            }
            true
        })?;
        for id in ids {
            store.delete("red.config", id)?;
        }
        Ok(())
    }

    fn insert_config_value(&self, key: &str, value: Value) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let _ = store.get_or_create_collection("red.config");
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: std::sync::Arc::from("red.config"),
                row_id: 0,
            },
            EntityData::Row(crate::storage::RowData {
                columns: Vec::new(),
                named: Some(Box::new(
                    [
                        ("key".to_string(), Value::text(key.to_string())),
                        ("value".to_string(), value),
                    ]
                    .into_iter()
                    .collect(),
                )),
                schema: None,
            }),
        );
        store
            .insert_auto("red.config", entity)
            .map_err(RedDBError::internal)?;
        Ok(())
    }

    fn create_probabilistic_catalog_entry(
        &self,
        name: &str,
        model: crate::catalog::CollectionModel,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        store
            .create_collection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.inner
            .db
            .snapshot()
            .save_collection_contract(probabilistic_collection_contract(name, model))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if let Some(tenant_id) = crate::runtime::impl_core::current_tenant() {
            store.set_config_tree(
                &format!("collection_tenants.{name}"),
                &crate::serde_json::Value::String(tenant_id),
            );
        }
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.invalidate_result_cache();
        Ok(())
    }

    fn drop_probabilistic_catalog_entry(&self, name: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if store.get_collection(name).is_some() {
            store.drop_collection(name).map_err(RedDBError::internal)?;
        }
        self.inner
            .db
            .snapshot()
            .remove_collection_contract(name)
            .map_err(RedDBError::internal)?;
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(RedDBError::internal)?;
        self.invalidate_result_cache();
        Ok(())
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

        let Some(actual_model) = self
            .inner
            .db
            .snapshot()
            .collection_contract(&query.table)
            .map(|contract| contract.declared_model)
        else {
            return if read_projections.is_empty() {
                Ok(None)
            } else {
                Err(RedDBError::NotFound(format!(
                    "probabilistic collection '{}' not found",
                    query.table
                )))
            };
        };

        let is_probabilistic_model = matches!(
            actual_model,
            crate::catalog::CollectionModel::Hll
                | crate::catalog::CollectionModel::Sketch
                | crate::catalog::CollectionModel::Filter
        );
        if read_projections.is_empty() {
            return if is_probabilistic_model {
                Err(query_error!("probabilistic collection '{}' supports SELECT CARDINALITY, FREQ(...), or CONTAINS(...) read forms",
                    query.table))
            } else {
                Ok(None)
            };
        }

        validate_probabilistic_read_model(&query.table, actual_model, &read_projections)?;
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
    ) -> CommandResult {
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

    #[allow(clippy::too_many_arguments)]
    fn drop_probabilistic_entry<T>(
        &self,
        raw_query: &str,
        label: &str,
        kind: u8,
        prefix: &str,
        map: &RwLock<HashMap<String, T>>,
        replayed: &parking_lot::Mutex<std::collections::BTreeSet<(u8, String)>>,
        name: &str,
        if_exists: bool,
        persist_legacy: bool,
    ) -> CommandResult {
        let mut guard = map.write();
        if guard.remove(name).is_none() {
            if if_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{label} '{name}' does not exist"),
                    "drop",
                ));
            }
            return Err(RedDBError::NotFound(format!("{label} '{name}' not found")));
        }
        replayed.lock().insert((kind, name.to_string()));
        if persist_legacy {
            self.drop_probabilistic_catalog_entry(name)?;
            self.append_probabilistic_drop_delta(kind, name)?;
            self.delete_probabilistic_blob(prefix, name)?;
        }
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("{label} '{name}' dropped"),
            "drop",
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn create_probabilistic_entry<T>(
        &self,
        raw_query: &str,
        label: &str,
        model: crate::catalog::CollectionModel,
        kind: u8,
        prefix: &str,
        map: &RwLock<HashMap<String, T>>,
        name: &str,
        if_not_exists: bool,
        persist_legacy: bool,
        build: impl FnOnce() -> RedDBResult<T>,
        to_bytes: impl FnOnce(&T) -> Vec<u8>,
        created_msg: String,
    ) -> CommandResult {
        let mut guard = map.write();
        if guard.contains_key(name) {
            return if if_not_exists {
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("{label} '{name}' already exists"),
                    "create",
                ))
            } else {
                Err(RedDBError::Query(format!(
                    "{label} '{name}' already exists"
                )))
            };
        }
        let item = build()?;
        if persist_legacy {
            self.create_probabilistic_catalog_entry(name, model)?;
            self.persist_probabilistic_snapshot(kind, prefix, name, to_bytes(&item))?;
        }
        guard.insert(name.to_string(), item);
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &created_msg,
            "create",
        ))
    }

    fn persist_probabilistic_snapshot(
        &self,
        kind: u8,
        prefix: &str,
        name: &str,
        bytes: Vec<u8>,
    ) -> RedDBResult<()> {
        self.append_probabilistic_snapshot_delta(kind, name, bytes.clone())?;
        self.persist_probabilistic_blob(prefix, name, &bytes)
    }

    fn execute_probabilistic_command_in_store(
        &self,
        raw_query: &str,
        cmd: &ProbabilisticCommand,
        state: &super::probabilistic_store::ProbabilisticStore,
        persist_legacy: bool,
    ) -> CommandResult {
        let not_found =
            |label: &str, name: &str| RedDBError::NotFound(format!("{label} '{name}' not found"));
        let ok_msg = |msg: &str, ty: &'static str| {
            Ok(RuntimeQueryResult::ok_message(
                raw_query.to_string(),
                msg,
                ty,
            ))
        };
        match cmd {
            // ── HyperLogLog ──────────────────────────────────────────
            ProbabilisticCommand::CreateHll {
                name,
                precision,
                if_not_exists,
            } => self.create_probabilistic_entry(
                raw_query,
                "HLL",
                crate::catalog::CollectionModel::Hll,
                PROB_WAL_KIND_HLL,
                PROB_HLL_STATE_PREFIX,
                &state.hlls,
                name,
                *if_not_exists,
                persist_legacy,
                || {
                    HyperLogLog::with_precision(*precision).ok_or_else(|| {
                        RedDBError::Query(format!(
                            "HLL precision must be between 4 and 18, got {precision}"
                        ))
                    })
                },
                |hll| hll.as_bytes().to_vec(),
                format!("HLL '{name}' created"),
            ),
            ProbabilisticCommand::HllAdd { name, elements } => {
                let mut hlls = state.hlls.write();
                let hll = hlls.get_mut(name).ok_or_else(|| not_found("HLL", name))?;
                for elem in elements {
                    hll.add(elem.as_bytes());
                }
                if persist_legacy {
                    self.append_probabilistic_add_delta(
                        PROB_WAL_KIND_HLL,
                        name,
                        elements.iter().map(|e| e.as_bytes().to_vec()).collect(),
                    )?;
                }
                ok_msg(
                    &format!("{} element(s) added to HLL '{name}'", elements.len()),
                    "insert",
                )
            }
            ProbabilisticCommand::HllCount { names } => {
                let hlls = state.hlls.read();
                let count = if names.len() == 1 {
                    hlls.get(&names[0])
                        .ok_or_else(|| not_found("HLL", &names[0]))?
                        .count()
                } else {
                    merge_hlls(
                        &hlls,
                        "COUNT",
                        names,
                        "HLL COUNT requires at least one HLL name",
                    )?
                    .count()
                };
                Ok(probabilistic_select_result(
                    raw_query,
                    "hll_count",
                    &[("count", Value::UnsignedInteger(count))],
                ))
            }
            ProbabilisticCommand::HllMerge { dest, sources } => {
                let mut hlls = state.hlls.write();
                let merged = merge_hlls(
                    &hlls,
                    "MERGE",
                    sources,
                    "HLL MERGE requires at least one source HLL",
                )?;
                if persist_legacy {
                    self.persist_probabilistic_snapshot(
                        PROB_WAL_KIND_HLL,
                        PROB_HLL_STATE_PREFIX,
                        dest,
                        merged.as_bytes().to_vec(),
                    )?;
                }
                hlls.insert(dest.clone(), merged);
                ok_msg(
                    &format!("HLL '{dest}' created from merge of {}", sources.join(", ")),
                    "create",
                )
            }
            ProbabilisticCommand::HllInfo { name } => {
                let hlls = state.hlls.read();
                let hll = hlls.get(name).ok_or_else(|| not_found("HLL", name))?;
                Ok(probabilistic_select_result(
                    raw_query,
                    "hll_info",
                    &[
                        ("name", Value::text(name.clone())),
                        ("precision", Value::UnsignedInteger(hll.precision() as u64)),
                        ("count", Value::UnsignedInteger(hll.count())),
                        (
                            "memory_bytes",
                            Value::UnsignedInteger(hll.memory_bytes() as u64),
                        ),
                    ],
                ))
            }
            ProbabilisticCommand::DropHll { name, if_exists } => self.drop_probabilistic_entry(
                raw_query,
                "HLL",
                PROB_WAL_KIND_HLL,
                PROB_HLL_STATE_PREFIX,
                &state.hlls,
                &state.replayed_names,
                name,
                *if_exists,
                persist_legacy,
            ),

            // ── Count-Min Sketch ───────────────────────────────────────
            ProbabilisticCommand::CreateSketch {
                name,
                width,
                depth,
                if_not_exists,
            } => self.create_probabilistic_entry(
                raw_query,
                "SKETCH",
                crate::catalog::CollectionModel::Sketch,
                PROB_WAL_KIND_SKETCH,
                PROB_SKETCH_STATE_PREFIX,
                &state.sketches,
                name,
                *if_not_exists,
                persist_legacy,
                || Ok(CountMinSketch::new(*width, *depth)),
                CountMinSketch::as_bytes,
                format!("SKETCH '{name}' created (width={width}, depth={depth})"),
            ),
            ProbabilisticCommand::SketchAdd {
                name,
                element,
                count,
            } => {
                let mut sketches = state.sketches.write();
                let sketch = sketches
                    .get_mut(name)
                    .ok_or_else(|| not_found("SKETCH", name))?;
                sketch.add(element.as_bytes(), *count);
                if persist_legacy {
                    self.append_probabilistic_add_delta(
                        PROB_WAL_KIND_SKETCH,
                        name,
                        vec![element.as_bytes().to_vec(), count.to_le_bytes().to_vec()],
                    )?;
                }
                ok_msg(&format!("added {count} to SKETCH '{name}'"), "insert")
            }
            ProbabilisticCommand::SketchCount { name, element } => {
                let sketches = state.sketches.read();
                let sketch = sketches
                    .get(name)
                    .ok_or_else(|| not_found("SKETCH", name))?;
                Ok(probabilistic_select_result(
                    raw_query,
                    "sketch_count",
                    &[(
                        "estimate",
                        Value::UnsignedInteger(sketch.estimate(element.as_bytes())),
                    )],
                ))
            }
            ProbabilisticCommand::SketchMerge { dest, sources } => {
                let mut sketches = state.sketches.write();
                let first_src = sketches
                    .get(&sources[0])
                    .ok_or_else(|| not_found("SKETCH", &sources[0]))?;
                let mut merged = CountMinSketch::new(first_src.width(), first_src.depth());
                for src in sources {
                    let sketch = sketches.get(src).ok_or_else(|| not_found("SKETCH", src))?;
                    if !merged.merge(sketch) {
                        return Err(RedDBError::Query(format!(
                            "SKETCH '{src}' has incompatible dimensions"
                        )));
                    }
                }
                if persist_legacy {
                    self.persist_probabilistic_snapshot(
                        PROB_WAL_KIND_SKETCH,
                        PROB_SKETCH_STATE_PREFIX,
                        dest,
                        merged.as_bytes(),
                    )?;
                }
                sketches.insert(dest.clone(), merged);
                ok_msg(
                    &format!(
                        "SKETCH '{dest}' created from merge of {}",
                        sources.join(", ")
                    ),
                    "create",
                )
            }
            ProbabilisticCommand::SketchInfo { name } => {
                let sketches = state.sketches.read();
                let sketch = sketches
                    .get(name)
                    .ok_or_else(|| not_found("SKETCH", name))?;
                Ok(probabilistic_select_result(
                    raw_query,
                    "sketch_info",
                    &[
                        ("name", Value::text(name.clone())),
                        ("width", Value::UnsignedInteger(sketch.width() as u64)),
                        ("depth", Value::UnsignedInteger(sketch.depth() as u64)),
                        ("total", Value::UnsignedInteger(sketch.total())),
                        (
                            "memory_bytes",
                            Value::UnsignedInteger(sketch.memory_bytes() as u64),
                        ),
                    ],
                ))
            }
            ProbabilisticCommand::DropSketch { name, if_exists } => self.drop_probabilistic_entry(
                raw_query,
                "SKETCH",
                PROB_WAL_KIND_SKETCH,
                PROB_SKETCH_STATE_PREFIX,
                &state.sketches,
                &state.replayed_names,
                name,
                *if_exists,
                persist_legacy,
            ),

            // ── Cuckoo Filter ─────────────────────────────────────────
            ProbabilisticCommand::CreateFilter {
                name,
                capacity,
                if_not_exists,
            } => self.create_probabilistic_entry(
                raw_query,
                "FILTER",
                crate::catalog::CollectionModel::Filter,
                PROB_WAL_KIND_FILTER,
                PROB_FILTER_STATE_PREFIX,
                &state.filters,
                name,
                *if_not_exists,
                persist_legacy,
                || Ok(CuckooFilter::new(*capacity)),
                CuckooFilter::as_bytes,
                format!("FILTER '{name}' created (capacity={capacity})"),
            ),
            ProbabilisticCommand::FilterAdd { name, element } => {
                let mut filters = state.filters.write();
                let filter = filters
                    .get_mut(name)
                    .ok_or_else(|| not_found("FILTER", name))?;
                if !filter.insert(element.as_bytes()) {
                    return Err(RedDBError::Query(format!("FILTER '{name}' is full")));
                }
                if persist_legacy {
                    self.append_probabilistic_add_delta(
                        PROB_WAL_KIND_FILTER,
                        name,
                        vec![element.as_bytes().to_vec()],
                    )?;
                }
                ok_msg(&format!("element added to FILTER '{name}'"), "insert")
            }
            ProbabilisticCommand::FilterCheck { name, element } => {
                let filters = state.filters.read();
                let filter = filters.get(name).ok_or_else(|| not_found("FILTER", name))?;
                Ok(probabilistic_select_result(
                    raw_query,
                    "filter_check",
                    &[(
                        "exists",
                        Value::Boolean(filter.contains(element.as_bytes())),
                    )],
                ))
            }
            ProbabilisticCommand::FilterDelete { name, element } => {
                let mut filters = state.filters.write();
                let filter = filters
                    .get_mut(name)
                    .ok_or_else(|| not_found("FILTER", name))?;
                let removed = filter.delete(element.as_bytes());
                if persist_legacy {
                    self.append_probabilistic_delete_delta(
                        PROB_WAL_KIND_FILTER,
                        name,
                        vec![element.as_bytes().to_vec()],
                    )?;
                }
                ok_msg(
                    &format!(
                        "element {} from FILTER '{name}'",
                        if removed { "deleted" } else { "not found in" }
                    ),
                    "delete",
                )
            }
            ProbabilisticCommand::FilterCount { name } => {
                let filters = state.filters.read();
                let filter = filters.get(name).ok_or_else(|| not_found("FILTER", name))?;
                Ok(probabilistic_select_result(
                    raw_query,
                    "filter_count",
                    &[("count", Value::UnsignedInteger(filter.count() as u64))],
                ))
            }
            ProbabilisticCommand::FilterInfo { name } => {
                let filters = state.filters.read();
                let filter = filters.get(name).ok_or_else(|| not_found("FILTER", name))?;
                Ok(probabilistic_select_result(
                    raw_query,
                    "filter_info",
                    &[
                        ("name", Value::text(name.clone())),
                        ("count", Value::UnsignedInteger(filter.count() as u64)),
                        ("load_factor", Value::Float(filter.load_factor())),
                        (
                            "memory_bytes",
                            Value::UnsignedInteger(filter.memory_bytes() as u64),
                        ),
                    ],
                ))
            }
            ProbabilisticCommand::DropFilter { name, if_exists } => self.drop_probabilistic_entry(
                raw_query,
                "FILTER",
                PROB_WAL_KIND_FILTER,
                PROB_FILTER_STATE_PREFIX,
                &state.filters,
                &state.replayed_names,
                name,
                *if_exists,
                persist_legacy,
            ),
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

fn validate_probabilistic_read_model(
    collection: &str,
    actual_model: crate::catalog::CollectionModel,
    projections: &[ProbabilisticReadProjection],
) -> RedDBResult<()> {
    for projection in projections {
        let expected_model = match projection {
            ProbabilisticReadProjection::Cardinality { .. } => crate::catalog::CollectionModel::Hll,
            ProbabilisticReadProjection::Freq { .. } => crate::catalog::CollectionModel::Sketch,
            ProbabilisticReadProjection::Contains { .. } => crate::catalog::CollectionModel::Filter,
        };
        reject_query_if!(
            actual_model != expected_model,
            "{} is only supported for {} collections; '{}' is {}",
            probabilistic_projection_form(projection),
            crate::runtime::ddl::polymorphic_resolver::model_name(expected_model),
            collection,
            crate::runtime::ddl::polymorphic_resolver::model_name(actual_model)
        );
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
                    let hlls = state.hlls.read();
                    let hll = hlls.get(collection).ok_or_else(|| {
                        RedDBError::NotFound(format!("HLL '{collection}' not found"))
                    })?;
                    columns.push(label.clone());
                    record.set(label, Value::UnsignedInteger(hll.count()));
                }
                ProbabilisticReadProjection::Freq { element, label } => {
                    let sketches = state.sketches.read();
                    let sketch = sketches.get(collection).ok_or_else(|| {
                        RedDBError::NotFound(format!("SKETCH '{collection}' not found"))
                    })?;
                    columns.push(label.clone());
                    record.set(
                        label,
                        Value::UnsignedInteger(sketch.estimate(element.as_bytes())),
                    );
                }
                ProbabilisticReadProjection::Contains { element, label } => {
                    let filters = state.filters.read();
                    let filter = filters.get(collection).ok_or_else(|| {
                        RedDBError::NotFound(format!("FILTER '{collection}' not found"))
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
    reject_query_if!(
        args.len() != 1,
        "{function}(...) expects exactly one string literal"
    );
    match &args[0] {
        Projection::Column(column) => column
            .strip_prefix("LIT:")
            .map(ToString::to_string)
            .ok_or_else(|| {
                RedDBError::Query(format!("{function}(...) expects a string literal argument"))
            }),
        _ => Err(query_error!(
            "{function}(...) expects a string literal argument"
        )),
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
}
