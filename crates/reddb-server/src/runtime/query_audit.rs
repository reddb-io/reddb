use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::crypto::uuid::Uuid;
use crate::storage::unified::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use crate::storage::UnifiedStore;
use crate::utils::now_unix_millis;
use reddb_types::types::Value;

pub const QUERY_AUDIT_COLLECTION: &str = "red.query_audit";

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryAuditRule {
    pub actor: Option<String>,
    pub tenant: Option<String>,
    pub collection: Option<String>,
    pub action: Option<String>,
}

impl QueryAuditRule {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn actor(mut self, actor: impl Into<String>) -> Self {
        self.actor = Some(actor.into());
        self
    }

    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn collection(mut self, collection: impl Into<String>) -> Self {
        self.collection = Some(collection.into());
        self
    }

    pub fn action(mut self, action: impl Into<String>) -> Self {
        self.action = Some(action.into());
        self
    }

    fn matches(&self, event: &QueryAuditEvent) -> bool {
        self.actor
            .as_deref()
            .is_none_or(|actor| event.actor.as_deref() == Some(actor))
            && self
                .tenant
                .as_deref()
                .is_none_or(|tenant| event.tenant.as_deref() == Some(tenant))
            && self
                .action
                .as_deref()
                .is_none_or(|action| event.statement_kind.eq_ignore_ascii_case(action))
            && self.collection.as_deref().is_none_or(|collection| {
                event
                    .touched_collections
                    .iter()
                    .any(|touched| touched == collection)
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryAuditConfig {
    pub enabled: bool,
    pub rules: Vec<QueryAuditRule>,
}

impl QueryAuditConfig {
    pub fn enabled_with_rules(rules: Vec<QueryAuditRule>) -> Self {
        Self {
            enabled: true,
            rules,
        }
    }

    pub fn regulated() -> Self {
        Self {
            enabled: true,
            rules: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueryAuditEvent {
    pub actor: Option<String>,
    /// The account of `actor`. `tenant` is the one the statement worked for.
    pub login: Option<String>,
    pub tenant: Option<String>,
    pub statement_kind: &'static str,
    pub touched_collections: Vec<String>,
    pub duration_ms: u64,
    pub row_count: u64,
    pub request_id: Option<String>,
    pub query_hash: Option<String>,
}

#[repr(align(128))]
struct PaddedAtomicBool(AtomicBool);

impl PaddedAtomicBool {
    const fn new(value: bool) -> Self {
        Self(AtomicBool::new(value))
    }
}

pub struct QueryAuditStream {
    store: parking_lot::RwLock<Option<Arc<UnifiedStore>>>,
    config: parking_lot::RwLock<QueryAuditConfig>,
    /// Lock-free cache-line-isolated mirrors of `config.enabled` and
    /// `config.enabled && !config.rules.is_empty()` (`B-105`), eliminating
    /// global `RwLock::read()` contention on every point-read fast path.
    enabled: PaddedAtomicBool,
    has_active_rules: PaddedAtomicBool,
}

impl QueryAuditStream {
    pub fn new(store: Arc<UnifiedStore>, config: QueryAuditConfig) -> Self {
        let enabled = config.enabled;
        let has_active_rules = enabled && !config.rules.is_empty();
        if enabled {
            let _ = store.get_or_create_collection(QUERY_AUDIT_COLLECTION);
        }
        Self {
            store: parking_lot::RwLock::new(Some(store)),
            config: parking_lot::RwLock::new(config),
            enabled: PaddedAtomicBool::new(enabled),
            has_active_rules: PaddedAtomicBool::new(has_active_rules),
        }
    }

    /// Release the pinned store reference before a Windows database-file swap.
    pub fn detach_store(&self) {
        *self.store.write() = None;
    }

    /// Rebind to a freshly swapped [`UnifiedStore`] after online rebootstrap.
    pub fn rebind_store(&self, store: Arc<UnifiedStore>) {
        if self.enabled.0.load(Ordering::Acquire) {
            let _ = store.get_or_create_collection(QUERY_AUDIT_COLLECTION);
        }
        *self.store.write() = Some(store);
    }

    pub fn enable_infrastructure(&self) {
        {
            let mut cfg = self.config.write();
            cfg.enabled = true;
            self.enabled.0.store(true, Ordering::Release);
            self.has_active_rules
                .0
                .store(!cfg.rules.is_empty(), Ordering::Release);
        }
        if let Some(store) = self.store.read().clone() {
            let _ = store.get_or_create_collection(QUERY_AUDIT_COLLECTION);
        }
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.0.load(Ordering::Acquire)
    }

    #[inline]
    pub fn has_rules(&self) -> bool {
        self.has_active_rules.0.load(Ordering::Acquire)
    }

    pub fn rules(&self) -> Vec<QueryAuditRule> {
        self.config.read().rules.clone()
    }

    pub fn add_rule(&self, rule: QueryAuditRule) {
        {
            let mut cfg = self.config.write();
            cfg.enabled = true;
            cfg.rules.push(rule);
            self.enabled.0.store(true, Ordering::Release);
            self.has_active_rules.0.store(true, Ordering::Release);
        }
        if let Some(store) = self.store.read().clone() {
            let _ = store.get_or_create_collection(QUERY_AUDIT_COLLECTION);
        }
    }

    pub fn emit(&self, event: QueryAuditEvent) {
        if !self.has_rules() {
            return;
        }
        let cfg = self.config.read();
        if !cfg.enabled || !cfg.rules.iter().any(|rule| rule.matches(&event)) {
            return;
        }
        drop(cfg);

        let Some(store) = self.store.read().clone() else {
            return;
        };
        let _ = store.get_or_create_collection(QUERY_AUDIT_COLLECTION);
        let ts_ms = now_unix_millis();
        let ts_ns = (ts_ms as i128)
            .saturating_mul(1_000_000)
            .min(i64::MAX as i128) as i64;
        let id = Uuid::new_v7().to_string();

        let mut named = HashMap::with_capacity(12);
        named.insert("id".into(), Value::text(id));
        named.insert("ts".into(), Value::Integer(ts_ns));
        named.insert(
            "actor".into(),
            event.actor.map(Value::text).unwrap_or(Value::Null),
        );
        named.insert(
            "login".into(),
            event.login.map(Value::text).unwrap_or(Value::Null),
        );
        named.insert(
            "tenant".into(),
            event.tenant.map(Value::text).unwrap_or(Value::Null),
        );
        named.insert(
            "statement_kind".into(),
            Value::text(event.statement_kind.to_string()),
        );
        named.insert(
            "touched_collections".into(),
            Value::text(event.touched_collections.join(",")),
        );
        named.insert(
            "duration_ms".into(),
            Value::UnsignedInteger(event.duration_ms),
        );
        named.insert("row_count".into(), Value::UnsignedInteger(event.row_count));
        named.insert(
            "request_id".into(),
            event.request_id.map(Value::text).unwrap_or(Value::Null),
        );
        named.insert(
            "query_hash".into(),
            event.query_hash.map(Value::text).unwrap_or(Value::Null),
        );

        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::from(QUERY_AUDIT_COLLECTION),
                row_id: 0,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(named)),
                schema: None,
            }),
        );
        let _ = store.insert_auto(QUERY_AUDIT_COLLECTION, entity);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn b105_query_audit_lockfree_has_rules_reflects_mutations_across_threads() {
        let store = Arc::new(UnifiedStore::new());
        let stream = Arc::new(QueryAuditStream::new(
            Arc::clone(&store),
            QueryAuditConfig::default(),
        ));
        assert!(!stream.is_enabled());
        assert!(!stream.has_rules());

        // Enabling infrastructure without rules flips `is_enabled` but keeps `has_rules == false`.
        stream.enable_infrastructure();
        assert!(stream.is_enabled());
        assert!(!stream.has_rules());

        // 8 concurrent readers observe `has_rules() == false` until `add_rule` flips it atomically.
        let saw_rule = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::with_capacity(8);
        for _ in 0..8 {
            let s = Arc::clone(&stream);
            let saw = Arc::clone(&saw_rule);
            let st = Arc::clone(&stop);
            readers.push(std::thread::spawn(move || {
                while !st.load(Ordering::Acquire) {
                    if s.has_rules() {
                        saw.store(true, Ordering::Release);
                        break;
                    }
                    std::hint::spin_loop();
                }
                assert!(s.has_rules(), "reader must observe active rule immediately");
                assert!(s.is_enabled());
            }));
        }

        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(
            !saw_rule.load(Ordering::Acquire),
            "no reader may observe has_rules=true before add_rule"
        );
        stream.add_rule(QueryAuditRule::new().collection("orders"));
        assert!(stream.has_rules());
        stop.store(true, Ordering::Release);
        for r in readers {
            r.join().expect("reader thread");
        }

        // Pre-configured rules start with both lock-free flags set.
        let pre = QueryAuditStream::new(
            store,
            QueryAuditConfig::enabled_with_rules(vec![QueryAuditRule::new().action("select")]),
        );
        assert!(pre.is_enabled());
        assert!(pre.has_rules());
    }
}
