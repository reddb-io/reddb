use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::authz::policy_columns::runtime_iam_context;
use crate::api::{RedDBError, RedDBResult};
use crate::storage::RedDB;
use reddb_types::Value;

thread_local! {
    static VISITOR_INSERT: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
    static BYPASS_RESULT_CACHE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

    static CURRENT_CONN_ID: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };

    static CURRENT_AUTH_IDENTITY: std::cell::RefCell<Option<(String, crate::auth::Role)>> =
        const { std::cell::RefCell::new(None) };

    static CURRENT_AUTH_PRINCIPAL: std::cell::RefCell<Option<crate::auth::UserId>> =
        const { std::cell::RefCell::new(None) };

    static CURRENT_SNAPSHOT: std::cell::RefCell<Option<SnapshotContext>> =
        const { std::cell::RefCell::new(None) };

    static HAS_SNAPSHOT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

    static CURRENT_TENANT_ID: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };

    static CURRENT_CONFIG_RESOLVER: std::cell::RefCell<Option<ConfigResolver>> =
        const { std::cell::RefCell::new(None) };

    static CURRENT_SECRET_RESOLVER: std::cell::RefCell<Option<SecretResolver>> =
        const { std::cell::RefCell::new(None) };

    static CURRENT_KV_RESOLVER: std::cell::RefCell<Option<KvResolver>> =
        const { std::cell::RefCell::new(None) };

    static SESSION_READ_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

    static SQL_INSERT: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

pub(crate) struct SqlInsertScope {
    previous: Option<String>,
}

impl SqlInsertScope {
    pub(crate) fn enter(collection: &str) -> Self {
        Self {
            previous: SQL_INSERT.replace(Some(collection.to_owned())),
        }
    }

    pub(crate) fn covers(collection: &str) -> bool {
        SQL_INSERT.with_borrow(|table| table.as_deref() == Some(collection))
    }
}

impl Drop for SqlInsertScope {
    fn drop(&mut self) {
        SQL_INSERT.set(self.previous.take());
    }
}

pub(crate) const VISITOR_GROUP: &str = "__rest_visitor__";

pub(crate) struct VisitorInsert {
    previous_target: Option<String>,
    previous_connection: u64,
}

impl VisitorInsert {
    pub(crate) fn enter(collection: &str, connection: u64) -> Self {
        Self {
            previous_target: VISITOR_INSERT.replace(Some(collection.to_owned())),
            previous_connection: CURRENT_CONN_ID.replace(connection),
        }
    }

    pub(crate) fn active() -> bool {
        VISITOR_INSERT.with_borrow(Option::is_some)
    }

    pub(crate) fn permits(collection: &str) -> bool {
        VISITOR_INSERT.with_borrow(|target| target.as_deref() == Some(collection))
    }
}

impl Drop for VisitorInsert {
    fn drop(&mut self) {
        CURRENT_CONN_ID.set(self.previous_connection);
        VISITOR_INSERT.set(self.previous_target.take());
    }
}

pub use reddb_engine::transaction::read::SnapshotContext;
use reddb_engine::transaction::read::{record_serializable_read, visibility_check};

pub fn set_current_connection_id(id: u64) {
    CURRENT_CONN_ID.with(|c| c.set(id));
}

pub fn clear_current_connection_id() {
    CURRENT_CONN_ID.with(|c| c.set(0));
}

pub fn current_connection_id() -> u64 {
    CURRENT_CONN_ID.with(|c| c.get())
}

#[inline]
pub fn session_read_only_active() -> bool {
    SESSION_READ_ONLY.with(std::cell::Cell::get)
}

#[inline]
pub fn set_session_read_only(read_only: bool) -> bool {
    SESSION_READ_ONLY.with(|cell| cell.replace(read_only))
}

pub struct SessionReadOnlyGuard {
    previous: bool,
}

impl SessionReadOnlyGuard {
    #[inline]
    pub fn install(read_only: bool) -> Self {
        Self {
            previous: set_session_read_only(read_only),
        }
    }
}

impl Drop for SessionReadOnlyGuard {
    fn drop(&mut self) {
        set_session_read_only(self.previous);
    }
}

pub(crate) struct UncachedResults(bool);

impl UncachedResults {
    pub(crate) fn enter() -> Self {
        Self(BYPASS_RESULT_CACHE.replace(true))
    }

    pub(super) fn active() -> bool {
        BYPASS_RESULT_CACHE.get()
    }
}

impl Drop for UncachedResults {
    fn drop(&mut self) {
        BYPASS_RESULT_CACHE.set(self.0);
    }
}

pub fn set_current_auth_identity(username: String, role: crate::auth::Role) {
    set_current_auth_principal(crate::auth::UserId::platform(username), role);
}

pub fn set_current_auth_principal(principal: crate::auth::UserId, role: crate::auth::Role) {
    CURRENT_AUTH_IDENTITY.with(|cell| {
        *cell.borrow_mut() = Some((principal.username.clone(), role));
    });
    CURRENT_AUTH_PRINCIPAL.with(|cell| *cell.borrow_mut() = Some(principal));
}

pub(crate) fn set_current_auth_projection(username: String, role: crate::auth::Role) {
    CURRENT_AUTH_IDENTITY.with(|cell| *cell.borrow_mut() = Some((username, role)));
}

pub fn clear_current_auth_identity() {
    CURRENT_AUTH_IDENTITY.with(|cell| *cell.borrow_mut() = None);
    CURRENT_AUTH_PRINCIPAL.with(|cell| *cell.borrow_mut() = None);
}

thread_local! {
    static ANONYMOUS_REQUEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

    static REQUEST_PEER: std::cell::Cell<RequestPeer> =
        const { std::cell::Cell::new(RequestPeer::Inherit) };
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RequestPeer {
    #[default]
    Inherit,
    Unknown,
    Known(std::net::IpAddr),
}

impl From<Option<std::net::IpAddr>> for RequestPeer {
    fn from(peer: Option<std::net::IpAddr>) -> Self {
        peer.map_or(Self::Unknown, Self::Known)
    }
}

pub(crate) fn current_peer_ip() -> Option<std::net::IpAddr> {
    match REQUEST_PEER.with(std::cell::Cell::get) {
        RequestPeer::Known(ip) => Some(ip),
        RequestPeer::Unknown => None,
        #[cfg(not(target_family = "wasm"))]
        RequestPeer::Inherit => crate::wire::admission::connection_peer(),
        #[cfg(target_family = "wasm")]
        RequestPeer::Inherit => None,
    }
}

pub(crate) struct RequestPeerGuard {
    previous: RequestPeer,
}

impl RequestPeerGuard {
    pub(crate) fn install(peer: impl Into<RequestPeer>) -> Self {
        let previous = REQUEST_PEER.with(std::cell::Cell::get);
        match peer.into() {
            RequestPeer::Inherit => {}
            peer => REQUEST_PEER.with(|cell| cell.set(peer)),
        }
        Self { previous }
    }
}

impl Drop for RequestPeerGuard {
    fn drop(&mut self) {
        REQUEST_PEER.with(|cell| cell.set(self.previous));
    }
}

pub(crate) fn set_anonymous_request(active: bool) -> bool {
    ANONYMOUS_REQUEST.with(|cell| cell.replace(active))
}

pub(crate) fn anonymous_request_active() -> bool {
    ANONYMOUS_REQUEST.with(std::cell::Cell::get)
}

pub(crate) fn row_policies_limit_caller() -> bool {
    anonymous_request_active() || current_auth_identity().is_some()
}

pub(crate) fn current_caller_is_privileged() -> bool {
    match current_auth_identity() {
        Some((_, role)) => role.can_admin(),
        None => !anonymous_request_active(),
    }
}

pub(crate) fn current_auth_identity() -> Option<(String, crate::auth::Role)> {
    CURRENT_AUTH_IDENTITY.with(|cell| cell.borrow().clone())
}

pub(crate) fn current_auth_principal() -> Option<crate::auth::UserId> {
    CURRENT_AUTH_PRINCIPAL.with(|cell| cell.borrow().clone())
}

pub(crate) fn caller_account(name: &str) -> crate::auth::UserId {
    current_auth_principal().unwrap_or_else(|| crate::auth::UserId::platform(name))
}

pub(in crate::runtime) type StatementCaller =
    (crate::auth::UserId, crate::auth::Role, Option<String>);

fn statement_caller() -> Option<StatementCaller> {
    let (name, role) = current_auth_identity()?;
    Some((caller_account(&name), role, current_tenant()))
}

pub fn current_auth_identity_for_audit() -> Option<(String, crate::auth::Role)> {
    current_auth_identity()
}

pub fn set_current_tenant(tenant_id: String) {
    CURRENT_TENANT_ID.with(|cell| *cell.borrow_mut() = Some(tenant_id));
}

pub fn clear_current_tenant() {
    CURRENT_TENANT_ID.with(|cell| *cell.borrow_mut() = None);
}

pub(crate) struct SessionTenantGuard {
    outer: Option<String>,
}

impl SessionTenantGuard {
    pub(crate) fn install(tenant: Option<String>) -> Self {
        Self {
            outer: CURRENT_TENANT_ID.replace(tenant),
        }
    }
}

impl Drop for SessionTenantGuard {
    fn drop(&mut self) {
        CURRENT_TENANT_ID.replace(self.outer.take());
    }
}

pub fn current_tenant() -> Option<String> {
    let inherited = CURRENT_TENANT_ID.with(|cell| cell.borrow().clone());
    if let Some(over) = current_scope_override() {
        if over.tenant.is_active() {
            return over.tenant.resolve(inherited);
        }
    }
    if let Some(tx_local) = current_tx_local_tenant() {
        return tx_local;
    }
    inherited
}

thread_local! {
    static TX_LOCAL_TENANT: std::cell::RefCell<Option<Option<String>>> =
        const { std::cell::RefCell::new(None) };
}

fn current_tx_local_tenant() -> Option<Option<String>> {
    TX_LOCAL_TENANT.with(|cell| cell.borrow().clone())
}

pub(crate) fn parse_set_local_tenant(query: &str) -> RedDBResult<Option<Option<String>>> {
    let mut tokens = query.split_ascii_whitespace();
    let Some(w1) = tokens.next() else {
        return Ok(None);
    };
    if !w1.eq_ignore_ascii_case("SET") {
        return Ok(None);
    }
    let Some(w2) = tokens.next() else {
        return Ok(None);
    };
    if !w2.eq_ignore_ascii_case("LOCAL") {
        return Ok(None);
    }
    let Some(w3) = tokens.next() else {
        return Ok(None);
    };
    if !w3.eq_ignore_ascii_case("TENANT") {
        return Ok(None);
    }
    let rest: String = tokens.collect::<Vec<_>>().join(" ");
    let rest = rest.trim().trim_end_matches(';').trim();
    let value_str = rest.strip_prefix('=').map(|s| s.trim()).unwrap_or(rest);
    if value_str.is_empty() {
        return Err(RedDBError::Query(
            "SET LOCAL TENANT expects a string literal or NULL".to_string(),
        ));
    }
    if value_str.eq_ignore_ascii_case("NULL") {
        return Ok(Some(None));
    }
    if value_str.starts_with('\'') && value_str.ends_with('\'') && value_str.len() >= 2 {
        let inner = &value_str[1..value_str.len() - 1];
        return Ok(Some(Some(inner.to_string())));
    }
    Err(RedDBError::Query(format!(
        "SET LOCAL TENANT expects a string literal or NULL, got `{value_str}`"
    )))
}

pub(crate) struct TxLocalTenantGuard {
    outer: Option<Option<String>>,
}

impl TxLocalTenantGuard {
    pub fn install(value: Option<Option<String>>) -> Self {
        Self {
            outer: TX_LOCAL_TENANT.with(|cell| cell.replace(value)),
        }
    }
}

impl Drop for TxLocalTenantGuard {
    fn drop(&mut self) {
        TX_LOCAL_TENANT.with(|cell| cell.replace(self.outer.take()));
    }
}

thread_local! {
    static SCOPE_OVERRIDES: std::cell::RefCell<Vec<crate::runtime::within_clause::ScopeOverride>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

pub(crate) fn push_scope_override(over: crate::runtime::within_clause::ScopeOverride) {
    SCOPE_OVERRIDES.with(|cell| cell.borrow_mut().push(over));
}

pub(crate) fn pop_scope_override() {
    SCOPE_OVERRIDES.with(|cell| {
        cell.borrow_mut().pop();
    });
}

pub(crate) fn current_scope_override() -> Option<crate::runtime::within_clause::ScopeOverride> {
    SCOPE_OVERRIDES.with(|cell| cell.borrow().last().cloned())
}

pub(crate) fn has_scope_override_active() -> bool {
    SCOPE_OVERRIDES.with(|cell| !cell.borrow().is_empty())
}

pub(crate) struct ScopeOverrideGuard;

impl ScopeOverrideGuard {
    pub fn install(over: crate::runtime::within_clause::ScopeOverride) -> Self {
        push_scope_override(over);
        Self
    }
}

impl Drop for ScopeOverrideGuard {
    fn drop(&mut self) {
        pop_scope_override();
    }
}

pub(crate) struct ForTenantGuard {
    _scope: ScopeOverrideGuard,
    _session: SessionTenantGuard,
}

impl ForTenantGuard {
    pub(crate) fn install(tenant: &str) -> Self {
        let scope = crate::runtime::within_clause::ScopeOverride {
            tenant: crate::runtime::within_clause::FieldOverride::Set(tenant.to_owned()),
            ..current_scope_override().unwrap_or_default()
        };
        Self {
            _scope: ScopeOverrideGuard::install(scope),
            _session: SessionTenantGuard::install(Some(tenant.to_owned())),
        }
    }
}

pub(crate) struct RunAsGuard {
    identity: Option<(String, crate::auth::Role)>,
    principal: Option<crate::auth::UserId>,
}

impl RunAsGuard {
    pub(crate) fn install(user: crate::auth::UserId, role: crate::auth::Role) -> Self {
        let caller = Self {
            identity: current_auth_identity(),
            principal: current_auth_principal(),
        };
        set_current_auth_principal(user, role);
        caller
    }
}

impl Drop for RunAsGuard {
    fn drop(&mut self) {
        CURRENT_AUTH_IDENTITY.replace(self.identity.take());
        CURRENT_AUTH_PRINCIPAL.replace(self.principal.take());
    }
}

pub(crate) fn current_user_projected() -> Option<String> {
    if VisitorInsert::active() {
        return None;
    }
    let inherited = current_auth_identity().map(|(u, _)| u);
    if let Some(over) = current_scope_override() {
        if over.user.is_active() {
            return over.user.resolve(inherited);
        }
    }
    inherited
}

pub(crate) fn current_role_projected() -> Option<String> {
    if VisitorInsert::active() {
        return Some("visitor".into());
    }
    let inherited = current_auth_identity().map(|(_, r)| format!("{r:?}").to_lowercase());
    if let Some(over) = current_scope_override() {
        if over.role.is_active() {
            return over.role.resolve(inherited);
        }
    }
    inherited
}

pub(crate) fn current_secret_value(path: &str) -> Option<Value> {
    try_current_secret_value(path).ok().flatten()
}

pub(crate) fn try_current_secret_value(path: &str) -> RedDBResult<Option<Value>> {
    let key = path.to_ascii_lowercase();
    let runtime = CURRENT_SECRET_RESOLVER.with(|cell| {
        let resolver = cell.borrow();
        let resolver = resolver.as_ref()?;
        Some(match resolver.values.secrets.get(&key) {
            Some(value) => Ok(value.clone()),
            None => Err(resolver.runtime.clone()),
        })
    });
    let runtime = match runtime {
        None => return Ok(None),
        Some(Ok(value)) => return Ok(value),
        Some(Err(runtime)) => runtime,
    };
    let value = runtime.query_secret_value(&key)?;
    CURRENT_SECRET_RESOLVER.with(|cell| {
        if let Some(resolver) = cell.borrow_mut().as_mut() {
            resolver.values.secrets.insert(key, value.clone());
        }
    });
    Ok(value)
}

pub(super) fn keep_embedding(text: Value, provider: Option<Value>, embedding: Value) {
    if kept_embedding(&text, provider.as_ref()).is_some() {
        return;
    }
    CURRENT_SECRET_RESOLVER.with(|cell| {
        if let Some(resolver) = cell.borrow_mut().as_mut() {
            resolver.values.embeddings.push((text, provider, embedding));
        }
    });
}

pub(super) fn kept_embedding(text: &Value, provider: Option<&Value>) -> Option<Value> {
    CURRENT_SECRET_RESOLVER.with(|cell| {
        cell.borrow()
            .as_ref()?
            .values
            .embeddings
            .iter()
            .find(|(known, by, _)| known == text && by.as_ref() == provider)
            .map(|(_, _, embedding)| embedding.clone())
    })
}

pub(crate) fn secret_query_input(value: Value) -> Option<Value> {
    if !matches!(value, Value::Secret(_)) {
        return Some(value);
    }
    CURRENT_SECRET_RESOLVER.with(|cell| {
        let resolver = cell.borrow();
        resolver.as_ref()?.runtime.secret_query_input(value)
    })
}

pub(crate) fn try_secret_query_input(
    value: Value,
) -> Result<Option<Value>, super::impl_dml_crypto::SecretInputReadLimit> {
    if !matches!(value, Value::Secret(_)) {
        return Ok(Some(value));
    }
    CURRENT_SECRET_RESOLVER.with(|cell| {
        let resolver = cell.borrow();
        match resolver.as_ref() {
            Some(resolver) => {
                resolver.read_secret.set(true);
                resolver.runtime.try_secret_query_input(value)
            }
            None => Ok(None),
        }
    })
}

pub(super) fn statement_read_a_secret() -> bool {
    CURRENT_SECRET_RESOLVER.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|resolver| resolver.read_secret.get())
    })
}

pub(crate) fn secret_query_output(value: Value) -> crate::RedDBResult<Value> {
    if value.is_null() || matches!(value, Value::Secret(_)) {
        return Ok(value);
    }
    CURRENT_SECRET_RESOLVER.with(|cell| {
        let resolver = cell.borrow();
        let resolver = resolver.as_ref().ok_or_else(|| {
            RedDBError::Query("secret expression requires an active statement".into())
        })?;
        resolver.runtime.secret_query_output(value)
    })
}

#[cfg(test)]
fn secret_value_from_snapshot(values: &HashMap<String, String>, key: &str) -> Option<String> {
    if key.starts_with("red.secret.") {
        return None;
    }
    values.get(key).cloned()
}

#[derive(Default)]
struct StatementValues {
    secrets: HashMap<String, Option<Value>>,
    embeddings: Vec<(Value, Option<Value>, Value)>,
}

struct SecretResolver {
    runtime: super::RedDBRuntime,
    values: StatementValues,
    caller: Option<StatementCaller>,
    read_secret: std::cell::Cell<bool>,
}

pub(crate) struct SecretStoreGuard {
    previous: Option<Box<SecretResolver>>,
    lent: bool,
}

impl SecretStoreGuard {
    pub(super) fn install(runtime: &super::RedDBRuntime) -> Self {
        let caller = statement_caller();
        let mut previous = CURRENT_SECRET_RESOLVER.with(|cell| cell.take());
        let whole = previous.as_mut().filter(|whole| whole.caller == caller);
        let lent = whole.is_some();
        let values = whole.map(|whole| std::mem::take(&mut whole.values));
        CURRENT_SECRET_RESOLVER.with(|cell| {
            cell.replace(Some(SecretResolver {
                runtime: runtime.clone(),
                values: values.unwrap_or_default(),
                caller,
                read_secret: std::cell::Cell::new(false),
            }))
        });
        Self {
            previous: previous.map(Box::new),
            lent,
        }
    }
}

impl Drop for SecretStoreGuard {
    fn drop(&mut self) {
        let previous = self.previous.take().map(|boxed| *boxed);
        CURRENT_SECRET_RESOLVER.with(|cell| {
            let nested = cell.replace(previous);
            if let (Some(nested), Some(outer)) = (nested, cell.borrow_mut().as_mut()) {
                if nested.read_secret.get() {
                    outer.read_secret.set(true);
                }
                if self.lent {
                    outer.values = nested.values;
                }
            }
        });
    }
}

pub(crate) fn current_kv_value(path: &str) -> Option<String> {
    let key = path.to_ascii_lowercase();
    CURRENT_KV_RESOLVER.with(|cell| {
        let mut resolver = cell.borrow_mut();
        let resolver = resolver.as_mut()?;
        if resolver.values.is_none() {
            resolver.values = resolver
                .store
                .as_ref()
                .map(|store| store.plain_kv_snapshot());
        }
        let values = resolver.values.as_ref()?;
        let found = values
            .get(&key)
            .map(|value| (key.as_str(), value))
            .or_else(|| {
                key.strip_prefix("red.kv/")
                    .and_then(|rest| values.get(rest).map(|value| (rest, value)))
            })?;
        if !resolver.can_read(found.0) {
            return None;
        }
        Some(found.1.clone())
    })
}

struct KvResolver {
    store: Option<Arc<crate::auth::store::AuthStore>>,
    values: Option<HashMap<String, String>>,
    identity: Option<StatementCaller>,
}

impl KvResolver {
    fn can_read(&self, key: &str) -> bool {
        let Some(store) = &self.store else {
            return true;
        };
        let Some((principal, role, tenant)) = &self.identity else {
            return true;
        };
        let mut resource =
            crate::auth::policies::ResourceRef::new("kv".to_string(), key.to_string());
        if let Some(tenant) = tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        let ctx = runtime_iam_context(*role, principal, tenant.as_deref());
        store.check_policy_authz_with_role(principal, "kv:read", &resource, &ctx, *role)
    }
}

pub(crate) struct KvStoreGuard {
    previous: Option<Box<KvResolver>>,
}

impl KvStoreGuard {
    pub(super) fn install(store: Option<Arc<crate::auth::store::AuthStore>>) -> Self {
        let previous = CURRENT_KV_RESOLVER.with(|cell| {
            cell.replace(Some(KvResolver {
                store,
                values: None,
                identity: statement_caller(),
            }))
        });
        Self {
            previous: previous.map(Box::new),
        }
    }
}

impl Drop for KvStoreGuard {
    fn drop(&mut self) {
        let previous = self.previous.take().map(|b| *b);
        CURRENT_KV_RESOLVER.with(|cell| {
            cell.replace(previous);
        });
    }
}

pub(crate) fn update_current_kv_value(path: &str, value: Option<String>) {
    let key = path.to_ascii_lowercase();
    CURRENT_KV_RESOLVER.with(|cell| {
        if let Some(resolver) = cell.borrow_mut().as_mut() {
            let Some(values) = resolver.values.as_mut() else {
                return;
            };
            match value {
                Some(value) => {
                    values.insert(key, value);
                }
                None => {
                    values.remove(&key);
                }
            }
        }
    });
}

pub(crate) fn current_config_value(path: &str) -> Option<Value> {
    try_current_config_value(path).ok().flatten()
}

pub(crate) fn try_current_config_value(path: &str) -> RedDBResult<Option<Value>> {
    let key = path.to_ascii_lowercase();
    CURRENT_CONFIG_RESOLVER.with(|cell| {
        let mut resolver = cell.borrow_mut();
        let Some(resolver) = resolver.as_mut() else {
            return Ok(None);
        };
        if !resolver.can_read(&key) {
            return Ok(None);
        }
        if resolver.values.is_none() {
            resolver.values = Some(latest_config_snapshot(&resolver.db)?);
        }
        let found = {
            let values = resolver
                .values
                .as_ref()
                .expect("invariant: successful snapshot is installed");
            values
                .get(&key)
                .map(|value| (key.clone(), value.clone()))
                .or_else(|| {
                    key.strip_prefix("red.config/").and_then(|rest| {
                        values
                            .get(rest)
                            .map(|value| (rest.to_string(), value.clone()))
                    })
                })
        };
        let Some(found) = found else { return Ok(None) };
        if !resolver.can_read(&found.0) {
            return Ok(None);
        }
        Ok(Some(found.1))
    })
}

pub(crate) fn update_current_config_value(path: &str, value: Value) {
    let key = path.to_ascii_lowercase();
    CURRENT_CONFIG_RESOLVER.with(|cell| {
        if let Some(resolver) = cell.borrow_mut().as_mut() {
            if let Some(values) = resolver.values.as_mut() {
                values.insert(key, value);
            }
        }
    });
}

pub(crate) fn forget_current_secrets() {
    CURRENT_SECRET_RESOLVER.with(|cell| {
        if let Some(resolver) = cell.borrow_mut().as_mut() {
            resolver.values.secrets.clear();
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_thread_local_stays_private_to_the_statement_frame() {
        let src = include_str!("execution_context.rs");

        for name in ["CURRENT_SNAPSHOT", "HAS_SNAPSHOT"] {
            assert!(
                !src.contains(&format!("pub static {name}"))
                    && !src.contains(&format!("pub(crate) static {name}")),
                "{name} must stay private to execution_context; expose an explicit \
                 Option<SnapshotContext> via capture_current_snapshot instead"
            );
        }

        assert!(
            src.contains("the only sanctioned ambient read"),
            "capture_current_snapshot must keep documenting that it is the single \
             sanctioned ambient read of the snapshot thread-local"
        );
    }

    #[test]
    fn secret_snapshot_hard_blocks_system_keys() {
        let values = HashMap::from([
            ("red.secret.aes_key".into(), "internal".into()),
            ("acme.key".into(), "user-value".into()),
        ]);
        assert_eq!(
            secret_value_from_snapshot(&values, "red.secret.aes_key"),
            None
        );
        assert_eq!(
            secret_value_from_snapshot(&values, "acme.key").as_deref(),
            Some("user-value")
        );
    }

    #[test]
    fn config_snapshot_does_not_copy_superseded_values() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;

        let observe = |payload_bytes| {
            let values: Vec<_> = (1..=64)
                .rev()
                .map(|id| (id, Value::Blob(vec![id as u8; payload_bytes])))
                .collect();
            let (latest, allocations) = measure_allocations(|| {
                let mut latest = HashMap::new();
                for (id, value) in &values {
                    let mut shared = None;
                    insert_latest_config_value(
                        &mut latest,
                        "fixture.copy".into(),
                        *id,
                        value,
                        &mut shared,
                    );
                    insert_latest_config_value(
                        &mut latest,
                        "red.config/fixture.copy".into(),
                        *id,
                        value,
                        &mut shared,
                    );
                }
                latest
            });
            assert_eq!(latest["fixture.copy"].0, 64);
            assert_eq!(
                *latest["fixture.copy"].1,
                Value::Blob(vec![64; payload_bytes])
            );
            assert!(Arc::ptr_eq(
                &latest["fixture.copy"].1,
                &latest["red.config/fixture.copy"].1
            ));
            allocations
        };
        let empty = observe(0);
        let large = observe(64 * 1024);
        assert!(
            large.allocated_bytes <= empty.allocated_bytes + 2 * 64 * 1024,
            "superseded config payload copies: {empty:?} -> {large:?}"
        );
    }

    #[test]
    fn config_snapshot_keeps_bare_and_namespaced_aliases_for_canonical_keys() {
        use crate::storage::{EntityData, EntityId, RowData, UnifiedEntity};
        let runtime = super::super::RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        let manager = store.get_or_create_collection("red.config");
        for (id, key, value, tombstone) in [
            (1, "theme", "dark", false),
            (2, "theme", "light", false),
            (3, "other", "hidden", true),
        ] {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(2_000_000 + id), "red.config", id, vec![]);
            entity.data = EntityData::Row(RowData {
                columns: vec![],
                schema: None,
                named: Some(Box::new(HashMap::from([
                    ("key".into(), Value::text(key)),
                    ("value".into(), Value::text(value)),
                    ("tombstone".into(), Value::Boolean(tombstone)),
                ]))),
            });
            manager.insert(entity).expect("config row");
        }
        let values = latest_config_snapshot(runtime.db().as_ref()).expect("snapshot");
        assert_eq!(values.get("theme"), Some(&Value::text("light")));
        assert_eq!(values.get("red.config/theme"), Some(&Value::text("light")));
        assert!(!values.contains_key("red.config.theme"));
        assert_eq!(values.get("other"), Some(&Value::text("hidden")));
        assert!(!values.contains_key("red.config/other"));
    }

    fn with_kv_values<T>(values: HashMap<String, String>, f: impl FnOnce() -> T) -> T {
        CURRENT_KV_RESOLVER.with(|cell| {
            cell.replace(Some(KvResolver {
                store: None,
                values: Some(values),
                identity: None,
            }));
        });
        let result = f();
        CURRENT_KV_RESOLVER.with(|cell| {
            cell.replace(None);
        });
        result
    }

    #[test]
    fn current_kv_value_resolves_namespaced_and_bare_keys() {
        let values = HashMap::from([("acme.key".to_string(), "plain-value".to_string())]);

        with_kv_values(values, || {
            assert_eq!(
                current_kv_value("red.kv/acme.key").as_deref(),
                Some("plain-value")
            );
            assert_eq!(current_kv_value("acme.key").as_deref(), Some("plain-value"));
            assert_eq!(current_kv_value("red.kv/missing.key"), None);
        });
    }

    #[test]
    fn config_key_read_allowed_hard_blocks_reserved_namespace() {
        assert!(!config_key_read_allowed(
            None,
            None,
            false,
            "red.config/red.config.aes_key"
        ));
        assert!(!config_key_read_allowed(
            None,
            None,
            false,
            "red.config.aes_key"
        ));
        assert!(config_key_read_allowed(
            None,
            None,
            false,
            "red.config/ai.openrouter.default.key"
        ));
        assert!(config_key_read_allowed(
            None,
            None,
            false,
            "acme.flags.beta"
        ));
    }

    #[test]
    fn anonymous_request_is_never_privileged() {
        clear_current_auth_identity();
        let previous = set_anonymous_request(false);
        assert!(current_caller_is_privileged());
        assert!(!system_collections_hidden_from_current_caller());
        set_anonymous_request(true);
        assert!(!current_caller_is_privileged());
        assert!(system_collections_hidden_from_current_caller());
        assert!(!config_key_read_allowed(
            Some(&Arc::new(crate::auth::store::AuthStore::new(
                crate::auth::AuthConfig::default()
            ))),
            None,
            true,
            "secret.api_key"
        ));
        set_current_auth_identity("boss".to_string(), crate::auth::Role::Admin);
        assert!(current_caller_is_privileged());
        set_current_auth_identity("writer".to_string(), crate::auth::Role::Write);
        assert!(!current_caller_is_privileged());
        clear_current_auth_identity();
        set_anonymous_request(previous);
    }

    #[test]
    fn is_config_collection_matches_system_config_stores() {
        assert!(is_config_collection("red.config"));
        assert!(is_config_collection("RED.CONFIG"));
        assert!(!is_config_collection("red_config"));
        assert!(!kv_read_permitted("red_config", "theme"));
        assert!(!kv_read_permitted("RED_CONFIG", "theme"));
        assert!(!is_config_collection("users"));
        assert!(!is_config_collection("red_kv"));
    }

    #[test]
    fn update_current_kv_value_reflects_in_resolver() {
        with_kv_values(HashMap::new(), || {
            assert_eq!(current_kv_value("red.kv/feature.flag"), None);
            update_current_kv_value("feature.flag", Some("on".to_string()));
            assert_eq!(
                current_kv_value("red.kv/feature.flag").as_deref(),
                Some("on")
            );
            update_current_kv_value("feature.flag", None);
            assert_eq!(current_kv_value("red.kv/feature.flag"), None);
        });
    }
}

fn latest_config_snapshot(db: &RedDB) -> RedDBResult<HashMap<String, Value>> {
    let mut latest: HashMap<String, (u64, Arc<Value>)> = HashMap::new();

    if let Some(manager) = db.store().get_collection("red.config") {
        super::function_budget::try_scan(
            |visit| manager.try_for_each_entity(usize::MAX, visit),
            |entity| {
                let Some(row) = entity.data.as_row() else {
                    return true;
                };
                let Some(Value::Text(key)) = row.get_field("key") else {
                    return true;
                };
                let value = row.get_field("value").unwrap_or(&Value::Null);
                let id = entity.id.raw();
                let key = key.to_ascii_lowercase();
                let mut shared = None;
                insert_latest_config_value(&mut latest, key.clone(), id, value, &mut shared);
                if !matches!(row.get_field("tombstone"), Some(Value::Boolean(true))) {
                    insert_latest_config_value(
                        &mut latest,
                        format!("red.config/{key}"),
                        id,
                        value,
                        &mut shared,
                    );
                }
                true
            },
        )?;
    }

    Ok(latest
        .into_iter()
        .map(|(key, (_, value))| {
            (
                key,
                Arc::try_unwrap(value).unwrap_or_else(|shared| (*shared).clone()),
            )
        })
        .collect())
}

fn insert_latest_config_value(
    latest: &mut HashMap<String, (u64, Arc<Value>)>,
    key: String,
    id: u64,
    value: &Value,
    shared: &mut Option<Arc<Value>>,
) {
    match latest.get(&key) {
        Some((prev_id, _)) if *prev_id > id => {}
        _ => {
            let shared = shared.get_or_insert_with(|| Arc::new(value.clone()));
            latest.insert(key, (id, Arc::clone(shared)));
        }
    }
}

struct ConfigResolver {
    db: Arc<RedDB>,
    store: Option<Arc<crate::auth::store::AuthStore>>,
    identity: Option<StatementCaller>,
    anonymous: bool,
    values: Option<HashMap<String, Value>>,
}

impl ConfigResolver {
    fn can_read(&self, key: &str) -> bool {
        if !config_key_read_allowed(
            self.store.as_ref(),
            self.identity.as_ref(),
            self.anonymous,
            key,
        ) {
            return false;
        }
        let platform_admin = match &self.identity {
            Some((account, role, _)) => role.can_admin() && account.tenant.is_none(),
            None => !self.anonymous,
        };
        if self.store.is_none() || platform_admin {
            return true;
        }
        let bare = key.strip_prefix("red.config/").unwrap_or(key);
        let stored = match &self.values {
            Some(values) => values.get(bare).cloned(),
            None => (self.db.store().try_get_config(bare)).unwrap_or(Some(Value::Null)),
        };
        !engine_config_hidden(false, key, stored.as_ref())
    }

    fn can_read_keyed(&self, collection: &str, key: &str) -> bool {
        let (Some(store), Some(identity)) = (self.store.as_ref(), self.identity.as_ref()) else {
            return true;
        };
        let is_config = self
            .db
            .collection_contract_arc(collection)
            .is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::CONFIG
            });
        super::authz::privilege::keyed_read_permitted(store, identity, collection, key, is_config)
    }
}

fn is_reserved_config_key(key: &str) -> bool {
    let key = key.strip_prefix("red.config/").unwrap_or(key);
    key.starts_with("red.config.")
        || key == "red.config"
        || key == super::function_catalog::REGISTRY_KEY
}

fn is_config_collection(collection: &str) -> bool {
    collection.trim().eq_ignore_ascii_case("red.config")
}

fn config_resource_target(key: &str) -> String {
    let bare = key.strip_prefix("red.config/").unwrap_or(key);
    format!("red.config/{bare}")
}

fn config_key_read_allowed(
    store: Option<&Arc<crate::auth::store::AuthStore>>,
    identity: Option<&StatementCaller>,
    anonymous: bool,
    key: &str,
) -> bool {
    if is_reserved_config_key(key) {
        return false;
    }
    let Some(store) = store else {
        return true;
    };
    let privileged = match identity {
        Some((_, role, _)) => role.can_admin(),
        None => !anonymous,
    };
    if sensitive_config_hidden(privileged, key) {
        return false;
    }
    if !store.iam_authorization_enabled() {
        return true;
    }
    let Some((principal, role, tenant)) = identity else {
        return !anonymous;
    };
    let mut resource =
        crate::auth::policies::ResourceRef::new("config".to_string(), config_resource_target(key));
    if let Some(tenant) = tenant {
        resource = resource.with_tenant(tenant.clone());
    }
    let ctx = runtime_iam_context(*role, principal, tenant.as_deref());
    store.check_policy_authz_with_role(principal, "config:read", &resource, &ctx, *role)
}

fn sensitive_config_hidden(privileged: bool, key: &str) -> bool {
    let bare = key.strip_prefix("red.config/").unwrap_or(key);
    !privileged && super::impl_login_protection::is_sensitive_config_key(bare)
}

fn engine_config_hidden(platform_admin: bool, key: &str, stored: Option<&Value>) -> bool {
    let bare = key.strip_prefix("red.config/").unwrap_or(key);
    !platform_admin && super::engine_config_keys::names_engine_objects(bare, stored)
}

pub(crate) fn system_collections_hidden_from_current_caller() -> bool {
    !super::authz::privilege::caller_is_platform_admin()
}

pub(crate) fn config_read_permitted(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    CURRENT_CONFIG_RESOLVER.with(|cell| match cell.borrow().as_ref() {
        Some(resolver) => resolver.can_read(&key),
        None => {
            !is_reserved_config_key(&key)
                && !sensitive_config_hidden(current_caller_is_privileged(), &key)
                && !engine_config_hidden(
                    super::authz::privilege::caller_is_platform_admin(),
                    &key,
                    Some(&Value::Null),
                )
        }
    })
}

pub(crate) fn kv_read_permitted(collection: &str, key: &str) -> bool {
    if crate::runtime::impl_kv::is_retired_config_alias(collection) {
        false
    } else if is_config_collection(collection) {
        config_read_permitted(key)
    } else {
        CURRENT_CONFIG_RESOLVER.with(|cell| match cell.borrow().as_ref() {
            Some(resolver) => resolver.can_read_keyed(collection, key),
            None => current_auth_identity().is_none() && !anonymous_request_active(),
        })
    }
}

struct UniversalSourceContext {
    runtime: super::RedDBRuntime,
    scanned: bool,
    noted: std::collections::HashSet<String>,
}

thread_local! {
    static UNIVERSAL_SOURCE: std::cell::RefCell<Option<UniversalSourceContext>> =
        const { std::cell::RefCell::new(None) };
}

pub(crate) struct UniversalSourceGuard {
    previous: Option<Box<UniversalSourceContext>>,
}

impl UniversalSourceGuard {
    pub(super) fn install(runtime: &super::RedDBRuntime) -> Self {
        let previous = UNIVERSAL_SOURCE.with(|cell| {
            cell.replace(Some(UniversalSourceContext {
                runtime: runtime.clone(),
                scanned: false,
                noted: Default::default(),
            }))
        });
        Self {
            previous: previous.map(Box::new),
        }
    }
}

impl Drop for UniversalSourceGuard {
    fn drop(&mut self) {
        let mut previous = self.previous.take().map(|boxed| *boxed);
        let finished = UNIVERSAL_SOURCE.with(|cell| {
            let finished = cell.take();
            if let (Some(outer), Some(inner)) = (previous.as_mut(), finished.as_ref()) {
                outer.scanned |= inner.scanned;
            }
            cell.replace(previous);
            finished
        });
        drop(finished);
    }
}

pub(crate) fn begin_universal_source_read() -> Option<super::RedDBRuntime> {
    UNIVERSAL_SOURCE.with(|cell| {
        cell.borrow_mut().as_mut().map(|context| {
            context.scanned = true;
            context.runtime.clone()
        })
    })
}

pub(crate) fn statement_runtime() -> Option<super::RedDBRuntime> {
    UNIVERSAL_SOURCE.with(|cell| {
        cell.borrow()
            .as_ref()
            .map(|context| context.runtime.clone())
    })
}

pub(crate) fn first_in_statement(note: String) -> bool {
    UNIVERSAL_SOURCE.with(|cell| {
        cell.borrow_mut()
            .as_mut()
            .is_none_or(|context| context.noted.insert(note))
    })
}

pub(crate) fn universal_source_was_read() -> bool {
    UNIVERSAL_SOURCE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|context| context.scanned)
    })
}

pub(crate) struct ConfigSnapshotGuard {
    previous: Option<Box<ConfigResolver>>,
}

impl ConfigSnapshotGuard {
    pub(super) fn install(
        db: Arc<RedDB>,
        store: Option<Arc<crate::auth::store::AuthStore>>,
    ) -> Self {
        let identity = statement_caller();
        let previous = CURRENT_CONFIG_RESOLVER.with(|cell| {
            cell.replace(Some(ConfigResolver {
                db,
                store,
                identity,
                anonymous: anonymous_request_active(),
                values: None,
            }))
        });
        Self {
            previous: previous.map(Box::new),
        }
    }
}

impl Drop for ConfigSnapshotGuard {
    fn drop(&mut self) {
        let previous = self.previous.take().map(|boxed| *boxed);
        CURRENT_CONFIG_RESOLVER.with(|cell| {
            cell.replace(previous);
        });
    }
}

pub fn set_current_snapshot(ctx: SnapshotContext) {
    CURRENT_SNAPSHOT.with(|cell| *cell.borrow_mut() = Some(ctx));
    HAS_SNAPSHOT.with(|c| c.set(true));
}

pub fn clear_current_snapshot() {
    CURRENT_SNAPSHOT.with(|cell| *cell.borrow_mut() = None);
    HAS_SNAPSHOT.with(|c| c.set(false));
}

pub(crate) struct CurrentSnapshotGuard {
    previous: Option<Box<SnapshotContext>>,
}

impl CurrentSnapshotGuard {
    pub(crate) fn install(ctx: SnapshotContext) -> Self {
        let previous = CURRENT_SNAPSHOT.with(|cell| cell.borrow_mut().replace(ctx));
        HAS_SNAPSHOT.with(|c| c.set(true));
        Self {
            previous: previous.map(Box::new),
        }
    }
}

impl Drop for CurrentSnapshotGuard {
    fn drop(&mut self) {
        let prev = self.previous.take().map(|boxed| *boxed);
        let has = prev.is_some();
        CURRENT_SNAPSHOT.with(|cell| *cell.borrow_mut() = prev);
        HAS_SNAPSHOT.with(|c| c.set(has));
    }
}

#[inline]
pub fn entity_visible_under_current_snapshot(
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> bool {
    if crate::runtime::ai::moderation::entity_moderation_hidden(entity) {
        return false;
    }
    if !HAS_SNAPSHOT.with(|c| c.get()) {
        return entity.xmax == 0;
    }
    CURRENT_SNAPSHOT.with(|cell| {
        let guard = cell.borrow();
        let Some(ctx) = guard.as_ref() else {
            return true;
        };
        let visible = reddb_engine::transaction::read::entity_visibility_check(ctx, entity);
        if visible {
            record_serializable_read(ctx, entity);
        }
        visible
    })
}

#[inline]
pub(crate) fn xids_visible_under_current_snapshot(xmin: u64, xmax: u64) -> bool {
    if !HAS_SNAPSHOT.with(|c| c.get()) {
        return true;
    }
    CURRENT_SNAPSHOT.with(|cell| {
        let guard = cell.borrow();
        let Some(ctx) = guard.as_ref() else {
            return true;
        };
        visibility_check(ctx, xmin, xmax)
    })
}

pub fn capture_current_snapshot() -> Option<SnapshotContext> {
    CURRENT_SNAPSHOT.with(|cell| cell.borrow().clone())
}

pub(crate) fn fresh_current_snapshot() -> Option<SnapshotContext> {
    let mut context = capture_current_snapshot()?;
    context.snapshot = context.manager.fresh_read_snapshot();
    if let Some(view) = context.branch.as_mut() {
        let view = std::sync::Arc::make_mut(view);
        view.epochs
            .insert(view.writer_epoch, context.snapshot.clone());
    }
    Some(context)
}

pub(crate) fn current_snapshot_requires_index_fallback() -> bool {
    if !HAS_SNAPSHOT.with(|c| c.get()) {
        return false;
    }
    CURRENT_SNAPSHOT.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|ctx| ctx.requires_index_fallback)
    })
}

#[derive(Clone, Default)]
pub struct SnapshotBundle {
    pub snapshot: Option<SnapshotContext>,
    pub auth: Option<(String, crate::auth::Role)>,
    pub auth_principal: Option<crate::auth::UserId>,
    pub tenant: Option<String>,
    pub anonymous: bool,
    pub peer: RequestPeer,
}

pub fn snapshot_bundle() -> SnapshotBundle {
    SnapshotBundle {
        snapshot: capture_current_snapshot(),
        auth: current_auth_identity(),
        auth_principal: current_auth_principal(),
        tenant: CURRENT_TENANT_ID.with(|cell| cell.borrow().clone()),
        anonymous: anonymous_request_active(),
        peer: current_peer_ip().into(),
    }
}

pub fn with_snapshot_bundle<R>(bundle: &SnapshotBundle, f: impl FnOnce() -> R) -> R {
    struct Guard {
        prev_snapshot: Option<SnapshotContext>,
        prev_auth: Option<(String, crate::auth::Role)>,
        prev_auth_principal: Option<crate::auth::UserId>,
        prev_tenant: Option<String>,
        prev_anonymous: bool,
        _peer: RequestPeerGuard,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            set_anonymous_request(self.prev_anonymous);
            let snap = self.prev_snapshot.take();
            let has = snap.is_some();
            CURRENT_SNAPSHOT.with(|cell| *cell.borrow_mut() = snap);
            HAS_SNAPSHOT.with(|c| c.set(has));
            CURRENT_AUTH_IDENTITY.with(|cell| *cell.borrow_mut() = self.prev_auth.take());
            CURRENT_AUTH_PRINCIPAL
                .with(|cell| *cell.borrow_mut() = self.prev_auth_principal.take());
            CURRENT_TENANT_ID.with(|cell| *cell.borrow_mut() = self.prev_tenant.take());
        }
    }

    let _guard = {
        let prev_snapshot = CURRENT_SNAPSHOT.with(|cell| cell.borrow().clone());
        let prev_auth = CURRENT_AUTH_IDENTITY.with(|cell| cell.borrow().clone());
        let prev_auth_principal = CURRENT_AUTH_PRINCIPAL.with(|cell| cell.borrow().clone());
        let prev_tenant = CURRENT_TENANT_ID.with(|cell| cell.borrow().clone());

        match bundle.snapshot.clone() {
            Some(ctx) => set_current_snapshot(ctx),
            None => clear_current_snapshot(),
        }
        CURRENT_AUTH_IDENTITY.with(|cell| *cell.borrow_mut() = bundle.auth.clone());
        CURRENT_AUTH_PRINCIPAL.with(|cell| *cell.borrow_mut() = bundle.auth_principal.clone());
        CURRENT_TENANT_ID.with(|cell| *cell.borrow_mut() = bundle.tenant.clone());
        let prev_anonymous = set_anonymous_request(bundle.anonymous);
        let peer = RequestPeerGuard::install(bundle.peer);

        Guard {
            prev_snapshot,
            prev_auth,
            prev_auth_principal,
            prev_tenant,
            prev_anonymous,
            _peer: peer,
        }
    };
    f()
}

#[inline]
pub fn entity_visible_with_context(
    ctx: Option<&SnapshotContext>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> bool {
    reddb_engine::storage::visibility::entity_visible_with_context(ctx, entity)
}
