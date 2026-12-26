//! Shared helpers for the `red_schema` virtual-table family.
//!
//! Extracted from the `red_schema` dispatcher (issue #1640). Holds the
//! value-coercion helpers (`json_value`, `timestamp_ms_value`,
//! `value_as_ms`), the catalog name mappers (`ref_kind_name`,
//! `collection_model_name`, `schema_mode_name`, `distance_metric_name`),
//! the collection visibility/tenant/internal helpers shared by every
//! family submodule, and the case-insensitive SQL string utilities used
//! by the dispatcher's rewrite/detect logic.

use super::*;

pub(super) fn timestamp_ms_value(value: u128) -> Value {
    i64::try_from(value)
        .map(Value::TimestampMs)
        .unwrap_or(Value::Null)
}

pub(super) fn value_as_ms(value: &reddb_types::Value) -> Option<i64> {
    use reddb_types::Value;
    match value {
        Value::TimestampMs(v) => Some(*v),
        Value::Timestamp(v) => Some(v.saturating_mul(1_000)),
        Value::BigInt(v) => Some(*v),
        Value::UnsignedInteger(v) => i64::try_from(*v).ok(),
        Value::Integer(v) => Some(*v),
        _ => None,
    }
}

pub(super) fn json_value(value: crate::json::Value) -> Value {
    crate::json::to_vec(&value)
        .map(Value::Json)
        .unwrap_or(Value::Null)
}

pub(super) fn ref_kind_name(kind: crate::application::vcs::RefKind) -> &'static str {
    match kind {
        crate::application::vcs::RefKind::Branch => "branch",
        crate::application::vcs::RefKind::Tag => "tag",
        crate::application::vcs::RefKind::Head => "head",
    }
}

pub(super) fn collection_model_name(model: CollectionModel) -> &'static str {
    match model {
        CollectionModel::Table(_) => "table",
        CollectionModel::Document => "document",
        CollectionModel::Graph(_) => "graph",
        CollectionModel::Vector => "vector",
        CollectionModel::Kv(_) => "kv",
        CollectionModel::TimeSeries(_) => "time_series",
        CollectionModel::Queue => "queue",
        CollectionModel::Stream => "stream",
    }
}

pub(super) fn schema_mode_name(mode: SchemaMode) -> &'static str {
    match mode {
        SchemaMode::Strict => "strict",
        SchemaMode::SemiStructured => "semi_structured",
        SchemaMode::Dynamic => "dynamic",
    }
}

pub(super) fn distance_metric_name(
    metric: crate::storage::engine::distance::DistanceMetric,
) -> &'static str {
    match metric {
        crate::storage::engine::distance::DistanceMetric::L2 => "l2",
        crate::storage::engine::distance::DistanceMetric::Cosine => "cosine",
        crate::storage::engine::distance::DistanceMetric::InnerProduct => "inner_product",
    }
}

pub(super) fn collection_is_visible(
    collection: &str,
    visible_collections: Option<&HashSet<String>>,
) -> bool {
    visible_collections.is_none_or(|visible| visible.contains(collection))
}

pub(super) fn on_disk_bytes_value(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) -> Value {
    crate::storage::disk_accountant::bytes_on_disk_for(store, collection)
        .map(Value::UnsignedInteger)
        .unwrap_or(Value::Null)
}

pub(in crate::runtime) fn collection_tenant(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
) -> Option<String> {
    match store.get_config(&format!("collection_tenants.{collection}")) {
        Some(Value::Text(value)) => Some(value.to_string()),
        _ => None,
    }
}

/// No collection is called `red.`.
pub(in crate::runtime) const CREATOR_KEYS: &str = "collection_tenants.red.created.";

/// Which collection the owner of a name belongs to: the time in its contract,
/// which replicas have too, and the tenant.
pub(in crate::runtime) fn creator_key(collection: &str) -> String {
    format!("{CREATOR_KEYS}{collection}")
}

/// The tenant that created `collection`: `None` without a record, and
/// `Some(None)` when the record belongs to another collection with this name.
pub(in crate::runtime) fn collection_creator(
    db: &crate::storage::RedDB,
    collection: &str,
) -> Option<Option<String>> {
    let store = db.store();
    let created_at = match db.collection_contract(collection) {
        Some(contract) => contract.created_at_unix_ms,
        None => store.get_collection(collection).map(|_| 0)?,
    };
    match store.try_get_config(&creator_key(collection)) {
        Ok(Some(Value::Text(record))) => {
            return Some(creator_in(&record, created_at));
        }
        Ok(_) => {}
        Err(_) => return Some(None),
    }
    // Up to v1.62.24 there is only the name of the tenant.
    let entry = match store.try_get_config_entity(&format!("collection_tenants.{collection}")) {
        Ok(entry) => entry?,
        Err(_) => return Some(None),
    };
    let Some(Value::Text(tenant)) = entry.data.as_row()?.get_field("value") else {
        return None;
    };
    Some(recorded_with(entry.created_at, created_at).then(|| tenant.to_string()))
}

/// The tenant in a record of `set_collection_tenant`, if it belongs to the
/// collection of this time. `0` stands for an owner that isn't certain.
fn creator_in(record: &str, created_at: u128) -> Option<String> {
    let (time, tenant) = record.split_once(' ')?;
    (created_at != 0 && time.parse() == Ok(created_at)).then(|| tenant.to_string())
}

#[test]
fn a_record_counts_only_with_the_time_of_the_collection() {
    assert_eq!(creator_in("7 acme", 7).as_deref(), Some("acme"));
    for (record, created_at) in [("7 acme", 8), ("0 acme", 0), ("0 acme", 7), ("acme", 0)] {
        assert_eq!(
            creator_in(record, created_at),
            None,
            "{record} {created_at}"
        );
    }
}

/// `CREATE` stored the owner right after the collection. Two seconds before
/// allow for the clocks of a primary and a replica, a minute after it for a
/// slow disk. A collection without a time has no certain owner.
fn recorded_with(entry_unix_secs: u64, created_unix_ms: u128) -> bool {
    let (entry, created) = (u128::from(entry_unix_secs), created_unix_ms / 1_000);
    created > 0 && entry + 2 >= created && entry <= created + 60
}

#[test]
fn an_owner_of_another_time_does_not_count() {
    for (entry, created, counts) in [
        (1_000, 1_000_999, true),
        (1_000, 1_002_999, true),
        (1_000, 1_003_000, false),
        (1_060, 1_000_000, true),
        (1_061, 1_000_000, false),
        (0, 0, false),
        (1_000, 0, false),
    ] {
        assert_eq!(recorded_with(entry, created), counts, "{entry} {created}");
    }
}

/// Stores which tenant created `collection` at `created_at`. `None` takes away
/// an earlier owner, who may have dropped a collection with the same name.
pub(crate) fn set_collection_tenant(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    tenant: Option<String>,
    created_at: u128,
) -> crate::RedDBResult<()> {
    let record = tenant.as_ref().map(|name| format!("{created_at} {name}"));
    for (key, value) in [
        (creator_key(collection), record),
        (format!("collection_tenants.{collection}"), tenant),
    ] {
        let stored = !matches!(store.try_get_config(&key)?, None | Some(Value::Null));
        if value.is_some() || stored {
            store.try_set_config_tree(&key, &crate::json!(value))?;
        }
    }
    Ok(())
}

/// The tenant that a collection created now belongs to. None owns what the
/// server keeps for itself while it works for a tenant, or the KV collection
/// that every key without a collection goes to.
pub(crate) fn tenant_of_new_collection(collection: &str) -> Option<String> {
    let shared = crate::runtime::impl_ddl::is_system_schema_name(collection)
        || collection == crate::runtime::impl_kv::KV_DEFAULT_COLLECTION;
    crate::runtime::execution_context::current_tenant().filter(|_| !shared)
}

pub(super) fn row_text(
    row: &crate::storage::unified::entity::RowData,
    field: &str,
) -> Option<String> {
    match row.get_field(field)?.clone() {
        Value::Text(value) => Some(value.to_string()),
        Value::NodeRef(value) => Some(value),
        Value::EdgeRef(value) => Some(value),
        Value::TableRef(value) => Some(value),
        _ => None,
    }
}

/// The entities that `filter` accepts, also those that are only on disk.
pub(super) fn stored_entities(
    manager: &crate::storage::unified::manager::SegmentManager,
    filter: impl Fn(&UnifiedEntity) -> bool,
) -> RedDBResult<Vec<UnifiedEntity>> {
    let mut found = Vec::new();
    manager.rows(crate::storage::Versions::All).each(|entity| {
        if filter(entity) {
            found.push(entity.clone());
        }
        true
    })?;
    Ok(found)
}

fn discover_queue_dlqs(store: &UnifiedStore) -> RedDBResult<HashSet<String>> {
    const QUEUE_META_COLLECTION: &str = "red.queue.meta";

    let Some(manager) = store.get_collection(QUEUE_META_COLLECTION) else {
        return Ok(HashSet::new());
    };

    let mut dlqs = HashSet::new();
    manager.rows(crate::storage::Versions::All).each(|entity| {
        if let Some(row) = entity.data.as_row() {
            if row_text(row, "kind").as_deref() == Some("queue_config") {
                dlqs.extend(row_text(row, "dlq"));
            }
        }
        true
    })?;
    Ok(dlqs)
}

pub(super) struct InternalCollectionRegistry {
    dlqs: HashSet<String>,
}

impl InternalCollectionRegistry {
    pub(super) fn from_store(store: &UnifiedStore) -> RedDBResult<Self> {
        Ok(Self {
            dlqs: discover_queue_dlqs(store)?,
        })
    }

    pub(super) fn is_internal(&self, collection: &str) -> bool {
        collection.starts_with("red_")
            || collection.starts_with("red.")
            || collection == "audit_log"
            || collection == "__tenant_iso"
            || collection.starts_with("__tenant_")
            || collection.starts_with("__policy_")
            || self.dlqs.contains(collection)
    }
}

pub(super) fn contains_case_insensitive_outside_quotes(haystack: &str, needle: &str) -> bool {
    find_case_insensitive_outside_quotes(haystack, needle).is_some()
}

pub(super) fn matches_ignore_ascii_case(value: &str, candidates: &[&str]) -> bool {
    candidates
        .iter()
        .any(|candidate| value.eq_ignore_ascii_case(candidate))
}

pub(super) fn replace_case_insensitive_outside_quotes(
    haystack: &str,
    needle: &str,
    replacement: &str,
) -> Option<String> {
    let mut out = String::new();
    let mut rest = haystack;
    let mut changed = false;

    while let Some(idx) = find_identifier_case_insensitive_outside_quotes(rest, needle) {
        out.push_str(&rest[..idx]);
        out.push_str(replacement);
        rest = &rest[idx + needle.len()..];
        changed = true;
    }

    if changed {
        out.push_str(rest);
        Some(out)
    } else {
        None
    }
}

fn find_identifier_case_insensitive_outside_quotes(haystack: &str, needle: &str) -> Option<usize> {
    let mut offset = 0;
    while offset <= haystack.len() {
        let relative = find_case_insensitive_outside_quotes(&haystack[offset..], needle)?;
        let start = offset + relative;
        let end = start + needle.len();
        let bytes = haystack.as_bytes();
        let continues_identifier =
            |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'.';
        let bounded_before = start == 0 || !continues_identifier(bytes[start - 1]);
        let bounded_after = end == bytes.len() || !continues_identifier(bytes[end]);
        if bounded_before && bounded_after {
            return Some(start);
        }
        offset = end;
    }
    None
}

pub(super) fn find_case_insensitive_outside_quotes(haystack: &str, needle: &str) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    let bytes = haystack.as_bytes();
    let needle_bytes = needle.as_bytes();
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;

    while i < bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => {
                if in_single && bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = !in_single;
                i += 1;
                continue;
            }
            b'"' if !in_single => {
                in_double = !in_double;
                i += 1;
                continue;
            }
            _ => {}
        }

        if !in_single
            && !in_double
            && i + needle_bytes.len() <= bytes.len()
            && bytes[i..i + needle_bytes.len()].eq_ignore_ascii_case(needle_bytes)
        {
            return Some(i);
        }
        i += 1;
    }
    None
}
