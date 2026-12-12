//! Performance / operational config matrix.
//!
//! Two tiers:
//!
//! - **Tier A (`Critical`)** — self-healing on boot. If the key is
//!   missing from `red.config`, the loader writes the default in.
//!   Operators always see these via `SHOW CONFIG` so they know what
//!   guarantees and tuning they have.
//! - **Tier B (`Optional`)** — in-memory default. Never self-populated.
//!   Appears in `SHOW CONFIG` only after an explicit `SET CONFIG`.
//!
//! The matrix is the single source of truth for perf / durability /
//! concurrency / storage keys introduced by the perf-parity push.
//! It intentionally does **not** cover the pre-existing `red.*`
//! trees (ai, server, storage, search, etc.) — those have their own
//! lifecycle in `impl_core`. Keys here live under the new
//! `cache.*`, `durability.*`, `concurrency.*`, `storage.*` namespaces.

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

/// Default value encoded as JSON so the loader can delegate to
/// `set_config_tree` which already handles every `Value` variant.
#[derive(Debug, Clone)]
pub struct ConfigDefault {
    pub key: &'static str,
    pub tier: Tier,
    /// Lazily produced JSON default. A closure because `bgwriter.delay_ms`
    /// etc. are unsigned and `serde_json::Value::from(u64)` is fine, but
    /// we want the option of composing richer defaults later.
    pub default: fn() -> JsonValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// Self-healing on boot. Always visible in `SHOW CONFIG`.
    Critical,
    /// In-memory default. Only visible in `SHOW CONFIG` after user writes.
    Optional,
}

const fn setting(key: &'static str, tier: Tier, default: fn() -> JsonValue) -> ConfigDefault {
    ConfigDefault { key, tier, default }
}

/// The full matrix. Keep sorted by namespace for readability.
pub const MATRIX: &[ConfigDefault] = &[
    // ask.*
    setting("ask.max_prompt_tokens", Tier::Optional, || num(8192.0)),
    setting("ask.max_completion_tokens", Tier::Optional, || num(1024.0)),
    setting("ask.max_sources_bytes", Tier::Optional, || num(262_144.0)),
    setting("ask.timeout_ms", Tier::Optional, || num(30_000.0)),
    setting("ask.daily_cost_cap_usd", Tier::Optional, || text("")),
    setting("ask.audit.include_answer", Tier::Optional, || {
        JsonValue::Bool(false)
    }),
    setting("ask.audit.retention_days", Tier::Optional, || num(90.0)),
    setting("ask.cache.enabled", Tier::Optional, || {
        JsonValue::Bool(false)
    }),
    setting("ask.cache.default_ttl", Tier::Optional, || text("")),
    setting("ask.cache.max_entries", Tier::Optional, || num(1024.0)),
    // control_events.* — issue #2900. Duration (`48h`, `7d`) or `off`.
    setting("control_events.retention", Tier::Optional, || {
        text(crate::runtime::control_events_retention::DEFAULT_RETENTION)
    }),
    // cache.blob.*
    setting("cache.blob.l1_bytes_max", Tier::Critical, || {
        num(crate::storage::cache::DEFAULT_BLOB_L1_BYTES_MAX as f64)
    }),
    setting("cache.blob.l2_bytes_max", Tier::Critical, || {
        num(crate::storage::cache::DEFAULT_BLOB_L2_BYTES_MAX as f64)
    }),
    setting("cache.blob.namespace_bytes_max", Tier::Critical, || {
        num(crate::storage::cache::DEFAULT_BLOB_NAMESPACE_BYTES_MAX as f64)
    }),
    setting("cache.blob.max_namespaces", Tier::Critical, || {
        num(crate::storage::cache::DEFAULT_BLOB_MAX_NAMESPACES as f64)
    }),
    // Protocol-specific public addresses. Environment overlays keep each
    // node's listeners separate from replicated application configuration.
    setting("routing.red.advertise_addr", Tier::Optional, || text("")),
    setting("routing.reds.advertise_addr", Tier::Optional, || text("")),
    setting("routing.grpc.advertise_addr", Tier::Optional, || text("")),
    setting("routing.grpcs.advertise_addr", Tier::Optional, || text("")),
    setting("routing.http.advertise_addr", Tier::Optional, || text("")),
    setting("routing.https.advertise_addr", Tier::Optional, || text("")),
    setting("routing.ws.advertise_addr", Tier::Optional, || text("")),
    setting("routing.wss.advertise_addr", Tier::Optional, || text("")),
    // storage.binary_document_body — DOCUMENT native binary body container
    // (PRD-1398, ADR-0063). Production cutover default: document writes store
    // the body as the native binary container; reads decode it back to JSON
    // transparently. (Keyed off `storage.*`, not `document.*`, because
    // `document` is a reserved RQL keyword and would break SET CONFIG.)
    setting("storage.binary_document_body", Tier::Optional, || {
        JsonValue::Bool(true)
    }),
    // durability.*
    setting("durability.mode", Tier::Critical, || text("sync")),
    // runtime.result_cache.*
    // Kill-switch (issue #802). Critical so it self-heals to `true` on
    // boot and is always visible in SHOW CONFIG — operators flip it to
    // `false` to disable result caching wholesale for debugging.
    setting("runtime.result_cache.enabled", Tier::Critical, || {
        JsonValue::Bool(true)
    }),
    // Per-entry freshness window in seconds (issue #802). Mirrors the
    // former `RESULT_CACHE_TTL_SECS` constant.
    setting("runtime.result_cache.ttl_seconds", Tier::Optional, || {
        num(30.0)
    }),
    // LRU capacity in entries (issue #802). Mirrors the former
    // `RESULT_CACHE_MAX_ENTRIES` constant.
    setting(
        "runtime.result_cache.capacity_entries",
        Tier::Optional,
        || num(1000.0),
    ),
    // concurrency.*
    setting("concurrency.locking.enabled", Tier::Critical, || {
        JsonValue::Bool(true)
    }),
    setting(
        "concurrency.locking.deadlock_timeout_ms",
        Tier::Optional,
        || num(5000.0),
    ),
    // storage.wal.*
    setting("storage.wal.max_interval_ms", Tier::Critical, || num(10.0)),
    setting("storage.wal.min_batch_size", Tier::Optional, || num(4.0)),
    // storage.deploy.* — official deploy/storage profile selection.
    setting("storage.deploy.profile", Tier::Critical, || {
        text("embedded")
    }),
    setting("storage.deploy.packaging", Tier::Critical, || {
        text("single-file")
    }),
    setting("storage.deploy.preset", Tier::Critical, || text("embedded")),
    setting("storage.deploy.replica_count", Tier::Critical, || num(0.0)),
    setting("storage.deploy.managed_backup", Tier::Critical, || {
        JsonValue::Bool(false)
    }),
    setting("storage.deploy.wal_retention", Tier::Critical, || {
        JsonValue::Bool(false)
    }),
    // storage.bgwriter.*
    setting("storage.bgwriter.delay_ms", Tier::Critical, || num(200.0)),
    setting(
        "storage.bgwriter.max_pages_per_round",
        Tier::Optional,
        || num(100.0),
    ),
    setting("storage.bgwriter.lru_multiplier", Tier::Optional, || {
        num(2.0)
    }),
    // storage.bulk_insert.*
    setting(
        "storage.bulk_insert.max_buffered_rows",
        Tier::Optional,
        || num(1000.0),
    ),
    setting(
        "storage.bulk_insert.max_buffered_bytes",
        Tier::Optional,
        || num(65536.0),
    ),
    // storage.hot_update.*
    setting("storage.hot_update.max_chain_hops", Tier::Optional, || {
        num(32.0)
    }),
    // storage.time_series.*
    setting(
        "storage.time_series.max_series_per_collection",
        Tier::Optional,
        || num(1_000_000.0),
    ),
    // storage.btree.*
    setting("storage.btree.lehman_yao", Tier::Critical, || {
        JsonValue::Bool(true)
    }),
    // ai.ner.* — opt-in LLM backend for AskPipeline Stage 1 (issue #189).
    setting(
        "ai.collection_descriptions.auto_enrich",
        Tier::Optional,
        || JsonValue::Bool(false),
    ),
    // Default backend stays heuristic so existing deployments keep
    // their current behaviour without operator action.
    setting("ai.ner.backend", Tier::Optional, || text("heuristic")),
    setting("ai.ner.endpoint", Tier::Optional, || text("")),
    setting("ai.ner.model", Tier::Optional, || text("")),
    setting("ai.ner.timeout_ms", Tier::Optional, || num(5000.0)),
    setting("ai.ner.fallback", Tier::Optional, || text("use_heuristic")),
    // runtime.ai.transport.* — shared outbound AI HTTP client foundation
    // (issue #274). Provider rewiring can opt into these defaults
    // incrementally.
    setting("runtime.ai.transport_pool_size", Tier::Optional, || {
        num(16.0)
    }),
    setting("runtime.ai.transport_timeout_ms", Tier::Optional, || {
        num(30000.0)
    }),
    setting(
        "runtime.ai.transport_retry_max_attempts",
        Tier::Optional,
        || num(3.0),
    ),
    setting("runtime.ai.transport_retry_base_ms", Tier::Optional, || {
        num(500.0)
    }),
    // cache.blob.policy.* — extended TTL hot-path opt-in (issue #189).
    setting("cache.blob.policy.extended", Tier::Optional, || text("off")),
    // cache.blob.async_promotion — async L2->L1 promotion pool opt-in
    // (issue #193). When "on", L2 hits return bytes to the caller
    // immediately and the L1 install runs on a background worker.
    // Default "off" for safe rollout — legacy synchronous promotion path.
    setting("cache.blob.async_promotion", Tier::Optional, || text("off")),
];

/// Fetch the JSON default for a matrix key. Returns `None` when the
/// key is not in the matrix (callers should treat that as a
/// programming error — unknown key, unknown tier, unknown semantics).
pub fn default_for(key: &str) -> Option<JsonValue> {
    MATRIX
        .iter()
        .find(|entry| entry.key == key)
        .map(|entry| (entry.default)())
}

/// Tier lookup — useful for tests and for introspection commands
/// that want to report whether a key is expected to self-heal.
pub fn tier_for(key: &str) -> Option<Tier> {
    MATRIX
        .iter()
        .find(|entry| entry.key == key)
        .map(|entry| entry.tier)
}

/// Boot-time self-healing pass: for every `Tier::Critical` key, if
/// `red.config` does not already contain the key, write the default
/// in. Idempotent — re-running produces no writes.
///
/// `Tier::Optional` keys are never touched here; they stay
/// transparent-default until a user `SET CONFIG` elevates them.
pub fn heal_critical_keys(store: &UnifiedStore) {
    // `set_config_tree` dot-splits the key and stores one row per
    // leaf, so we handle each matrix entry individually.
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

/// Lightweight presence probe. Avoids loading the whole red.config
/// collection; scans until the first hit.
fn is_key_present(store: &UnifiedStore, key: &str) -> bool {
    match store.try_get_config(key) {
        Ok(value) => value.is_some(),
        Err(error) => {
            // A failed physical read is not a missing operator setting. Never
            // overwrite it with a default or a mounted-file value.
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
            assert!(
                !matches!(value, JsonValue::Null),
                "matrix key {} has a null default, defeats self-heal",
                entry.key
            );
        }
    }

    #[test]
    fn critical_keys_cover_the_core_guarantees() {
        // This list is a tripwire — if someone drops one of these
        // from Tier A without updating callers, the test catches it.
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
            assert_eq!(
                tier_for(key),
                Some(Tier::Critical),
                "{key} must be a Tier A (Critical) key",
            );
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
            assert_eq!(tier_for(key), Some(Tier::Optional), "{key} tier mismatch");
        }
    }

    #[test]
    fn unknown_key_returns_none() {
        assert!(default_for("nonexistent.key").is_none());
        assert!(tier_for("nonexistent.key").is_none());
    }
}
