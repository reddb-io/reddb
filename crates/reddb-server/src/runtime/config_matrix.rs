use crate::serde_json::Value as JsonValue;
use crate::storage::UnifiedStore;

#[inline]
fn num(v: f64) -> JsonValue {
    JsonValue::Number(v)
}

#[inline]
fn text(s: &str) -> JsonValue {
    JsonValue::String(s.to_string())
}

#[derive(Debug, Clone)]
pub struct ConfigDefault {
    pub key: &'static str,
    pub tier: Tier,
    pub default: fn() -> JsonValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    Critical,
    Optional,
}

const fn opt(key: &'static str, default: fn() -> JsonValue) -> ConfigDefault {
    ConfigDefault {
        key,
        tier: Tier::Optional,
        default,
    }
}
const fn crit(key: &'static str, default: fn() -> JsonValue) -> ConfigDefault {
    ConfigDefault {
        key,
        tier: Tier::Critical,
        default,
    }
}

pub const MATRIX: &[ConfigDefault] = &[
    opt("ask.max_prompt_tokens", || num(8192.0)),
    opt("ask.max_completion_tokens", || num(2048.0)),
    opt("ask.max_sources_bytes", || num(262_144.0)),
    opt("ask.timeout_ms", || num(30_000.0)),
    opt("ask.daily_cost_cap_usd", || text("")),
    opt("ask.audit.include_answer", || JsonValue::Bool(false)),
    opt("ask.audit.retention_days", || num(90.0)),
    opt("ask.cache.enabled", || JsonValue::Bool(false)),
    opt("ask.cache.default_ttl", || text("")),
    opt("ask.cache.max_entries", || num(1024.0)),
    opt("control_events.retention", || {
        text(crate::runtime::control_events_retention::DEFAULT_RETENTION)
    }),
    crit("cache.blob.l1_bytes_max", || {
        num(crate::storage::cache::DEFAULT_BLOB_L1_BYTES_MAX as f64)
    }),
    crit("cache.blob.l2_bytes_max", || {
        num(crate::storage::cache::DEFAULT_BLOB_L2_BYTES_MAX as f64)
    }),
    crit("cache.blob.namespace_bytes_max", || {
        num(crate::storage::cache::DEFAULT_BLOB_NAMESPACE_BYTES_MAX as f64)
    }),
    crit("cache.blob.max_namespaces", || {
        num(crate::storage::cache::DEFAULT_BLOB_MAX_NAMESPACES as f64)
    }),
    opt("routing.red.advertise_addr", || text("")),
    opt("routing.reds.advertise_addr", || text("")),
    opt("routing.grpc.advertise_addr", || text("")),
    opt("routing.grpcs.advertise_addr", || text("")),
    opt("routing.http.advertise_addr", || text("")),
    opt("routing.https.advertise_addr", || text("")),
    opt("routing.ws.advertise_addr", || text("")),
    opt("routing.wss.advertise_addr", || text("")),
    opt("storage.binary_document_body", || JsonValue::Bool(true)),
    crit("durability.mode", || text("sync")),
    crit("runtime.result_cache.enabled", || JsonValue::Bool(true)),
    opt("runtime.result_cache.ttl_seconds", || num(30.0)),
    opt("runtime.result_cache.capacity_entries", || num(1000.0)),
    crit("concurrency.locking.enabled", || JsonValue::Bool(true)),
    opt("concurrency.locking.deadlock_timeout_ms", || num(5000.0)),
    crit("storage.wal.max_interval_ms", || num(10.0)),
    opt("storage.wal.min_batch_size", || num(4.0)),
    crit("storage.deploy.profile", || text("embedded")),
    crit("storage.deploy.packaging", || text("single-file")),
    crit("storage.deploy.preset", || text("embedded")),
    crit("storage.deploy.replica_count", || num(0.0)),
    crit("storage.deploy.managed_backup", || JsonValue::Bool(false)),
    crit("storage.deploy.wal_retention", || JsonValue::Bool(false)),
    crit("storage.bgwriter.delay_ms", || num(200.0)),
    opt("storage.bgwriter.max_pages_per_round", || num(100.0)),
    opt("storage.bgwriter.lru_multiplier", || num(2.0)),
    opt("storage.bulk_insert.max_buffered_rows", || num(1000.0)),
    opt("storage.bulk_insert.max_buffered_bytes", || num(65536.0)),
    opt("storage.hot_update.max_chain_hops", || num(32.0)),
    opt("storage.time_series.max_series_per_collection", || {
        num(1_000_000.0)
    }),
    crit("storage.btree.lehman_yao", || JsonValue::Bool(true)),
    opt("ai.collection_descriptions.auto_enrich", || {
        JsonValue::Bool(false)
    }),
    opt("ai.ner.backend", || text("heuristic")),
    opt("ai.ner.endpoint", || text("")),
    opt("ai.ner.model", || text("")),
    opt("ai.ner.timeout_ms", || num(5000.0)),
    opt("ai.ner.fallback", || text("use_heuristic")),
    opt("runtime.ai.transport_pool_size", || num(16.0)),
    opt("runtime.ai.transport_timeout_ms", || num(30000.0)),
    opt("runtime.ai.transport_retry_max_attempts", || num(3.0)),
    opt("runtime.ai.transport_retry_base_ms", || num(500.0)),
    opt("cache.blob.policy.extended", || text("off")),
    opt("cache.blob.async_promotion", || text("off")),
];

pub fn default_for(key: &str) -> Option<JsonValue> {
    MATRIX
        .iter()
        .find(|entry| entry.key == key)
        .map(|entry| (entry.default)())
}

pub fn tier_for(key: &str) -> Option<Tier> {
    MATRIX
        .iter()
        .find(|entry| entry.key == key)
        .map(|entry| entry.tier)
}

pub fn heal_critical_keys(store: &UnifiedStore) {
    for entry in MATRIX {
        if entry.tier != Tier::Critical {
            continue;
        }
        if is_key_present(store, entry.key) {
            continue;
        }
        store.set_config_tree(entry.key, &(entry.default)());
    }
}

pub(crate) fn heal_critical_keys_with_snapshot(
    store: &UnifiedStore,
    snapshot: &crate::storage::unified::store::BootConfigSnapshot,
) {
    for entry in MATRIX {
        if entry.tier != Tier::Critical {
            continue;
        }
        if snapshot.get(entry.key).is_some() {
            continue;
        }
        store.set_config_tree(entry.key, &(entry.default)());
    }
}

fn is_key_present(store: &UnifiedStore, key: &str) -> bool {
    match store.try_get_config(key) {
        Ok(value) => value.is_some(),
        Err(error) => {
            tracing::warn!(key, %error, "cannot read persisted configuration; skipping seed");
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_matrix_entry_has_a_default_that_resolves() {
        for entry in MATRIX {
            let value = (entry.default)();
            assert!(!matches!(value, JsonValue::Null));
        }
    }
    #[test]
    fn critical_keys_cover_the_core_guarantees() {
        let required_critical = [
            "cache.blob.l1_bytes_max",
            "cache.blob.l2_bytes_max",
            "cache.blob.namespace_bytes_max",
            "cache.blob.max_namespaces",
            "durability.mode",
            "concurrency.locking.enabled",
            "storage.wal.max_interval_ms",
            "storage.deploy.profile",
            "storage.deploy.packaging",
            "storage.deploy.preset",
            "storage.deploy.replica_count",
            "storage.deploy.managed_backup",
            "storage.deploy.wal_retention",
            "storage.bgwriter.delay_ms",
            "storage.btree.lehman_yao",
        ];
        for key in required_critical {
            assert_eq!(tier_for(key), Some(Tier::Critical));
        }
    }
    #[test]
    fn optional_keys_are_not_self_healed() {
        let must_be_optional = [
            "concurrency.locking.deadlock_timeout_ms",
            "storage.wal.min_batch_size",
            "storage.bgwriter.max_pages_per_round",
            "storage.bgwriter.lru_multiplier",
            "storage.bulk_insert.max_buffered_rows",
            "storage.bulk_insert.max_buffered_bytes",
            "storage.hot_update.max_chain_hops",
            "storage.time_series.max_series_per_collection",
        ];
        for key in must_be_optional {
            assert_eq!(tier_for(key), Some(Tier::Optional));
        }
    }
    #[test]
    fn unknown_key_returns_none() {
        assert!(default_for("nonexistent.key").is_none());
        assert!(tier_for("nonexistent.key").is_none());
    }
}
