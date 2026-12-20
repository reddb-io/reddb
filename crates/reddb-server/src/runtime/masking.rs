//! Dynamic PII column masking (`MASKED WITH`) enforced at read time.
//!
//! Masking policies are declared per column in `CollectionContract` (`DeclaredColumnContract::masking`)
//! and mirrored into an O(1)-checked runtime registry (`masked_tables` / `masked_tables_count`).
//!
//! Zero-overhead invariant:
//! - When no table has masked columns (`masked_tables_count == 0`), hot read/write/cache paths pay a
//!   single relaxed atomic load (~0.5 ns) and zero locks or allocations.
//! - When masked tables exist, `StatementExecutionFrame::install` resolves the current caller's
//!   `Action::Unmask` grants ONCE per statement and installs an immutable thread-local
//!   `ActiveMaskingScope` containing only the columns that remain masked for this caller.
//! - `Role::Admin` and trusted local embedded callers (`!anonymous_request_active()`) bypass masking,
//!   mirroring the runtime's privilege & RLS convention (`current_caller_is_privileged()`).
//! - Unauthenticated anonymous network requests and authenticated non-admin callers see masked
//!   values unless explicitly granted `UNMASK` (table-, column-, schema-, or database-scoped).

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use reddb_engine::catalog::CollectionContract;
use reddb_rql::ast::Filter;
use reddb_types::catalog::ColumnMaskingFunction;

use super::execution_context::{
    current_auth_identity, current_auth_principal, current_caller_is_privileged, current_tenant,
};
use super::RedDBRuntime;
use crate::auth::UserId;
use crate::storage::query::unified::UnifiedRecord;
use crate::storage::{EntityData, UnifiedEntity};

/// Canonical table key for masking lookups (case-insensitive, strips default `public.` prefix).
fn canonical_masking_table_key(table: &str) -> String {
    let trimmed = reddb_engine::storage::system_collection_names::canonical_or_self(table.trim());
    let bare = trimmed
        .strip_prefix("public.")
        .or_else(|| trimmed.strip_prefix("PUBLIC."))
        .unwrap_or(trimmed);
    bare.to_ascii_lowercase()
}

/// Masking rules declared on a single table (or filtered to the subset active for one caller).
#[derive(Debug, Clone)]
pub(crate) struct TableMaskingPlan {
    /// `(lowercase_column_name, masking_function)` entries.
    columns: Vec<(String, ColumnMaskingFunction)>,
}

impl TableMaskingPlan {
    fn from_contract(contract: &CollectionContract) -> Option<Self> {
        let mut columns = Vec::new();
        for col in &contract.declared_columns {
            if let Some(func) = &col.masking {
                columns.push((col.name.to_ascii_lowercase(), func.clone()));
            }
        }
        if columns.is_empty() {
            None
        } else {
            Some(Self { columns })
        }
    }

    #[inline]
    pub(crate) fn function_for(&self, column: &str) -> Option<&ColumnMaskingFunction> {
        self.columns
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(column))
            .map(|(_, func)| func)
    }

    pub(crate) fn mask_entity_in_place(
        &self,
        entity: &mut UnifiedEntity,
        fallback_schema: Option<&[String]>,
    ) {
        let EntityData::Row(row) = &mut entity.data else {
            return;
        };
        if let Some(named) = row.named.as_mut() {
            for (name, val) in named.iter_mut() {
                if let Some(func) = self.function_for(name) {
                    *val = func.mask_value(val);
                }
            }
        }
        let schema_slice: Option<&[String]> =
            row.schema.as_deref().map(Vec::as_slice).or(fallback_schema);
        if let Some(schema) = schema_slice {
            for (idx, col_name) in schema.iter().enumerate() {
                if idx < row.columns.len() {
                    if let Some(func) = self.function_for(col_name) {
                        row.columns[idx] = func.mask_value(&row.columns[idx]);
                    }
                }
            }
        }
    }

    pub(crate) fn mask_record(&self, record: &mut UnifiedRecord) {
        let updates: Vec<(String, reddb_types::Value)> = record
            .iter_fields()
            .filter_map(|(name, value)| {
                self.function_for(name.as_ref())
                    .map(|func| (name.to_string(), func.mask_value(value)))
            })
            .collect();
        for (name, masked) in updates {
            record.set(&name, masked);
        }
    }
}

/// Per-statement caller-specific masking map (already filtered by `GRANT UNMASK`).
#[derive(Debug, Clone)]
struct ActiveMaskingScope {
    tables: HashMap<String, Arc<TableMaskingPlan>>,
}

impl ActiveMaskingScope {
    #[inline]
    fn plan_for(&self, table: &str) -> Option<&Arc<TableMaskingPlan>> {
        self.tables.get(&canonical_masking_table_key(table))
    }
}

thread_local! {
    static ACTIVE_MASKING_PRESENT: Cell<bool> = const { Cell::new(false) };
    static ACTIVE_MASKING_SCOPE: RefCell<Option<Arc<ActiveMaskingScope>>> = const { RefCell::new(None) };
}

/// RAII guard installing/restoring the thread-local active masking scope for one statement.
pub(crate) struct ActiveMaskingGuard {
    installed: bool,
    previous_present: bool,
    previous_scope: Option<Arc<ActiveMaskingScope>>,
}

impl ActiveMaskingGuard {
    pub(crate) fn enter(runtime: &RedDBRuntime) -> Self {
        if !runtime.has_masked_tables() {
            // Fast path: zero masked tables in this runtime — avoid touching thread-locals
            // unless an outer guard somehow existed.
            if !ACTIVE_MASKING_PRESENT.with(Cell::get) {
                return Self {
                    installed: false,
                    previous_present: false,
                    previous_scope: None,
                };
            }
        }
        let next_scope = runtime.build_caller_masking_scope();
        let next_present = next_scope.is_some();
        let previous_present = ACTIVE_MASKING_PRESENT.with(|cell| cell.replace(next_present));
        let previous_scope = ACTIVE_MASKING_SCOPE
            .with(|cell| std::mem::replace(&mut *cell.borrow_mut(), next_scope));
        Self {
            installed: true,
            previous_present,
            previous_scope,
        }
    }
}

impl Drop for ActiveMaskingGuard {
    fn drop(&mut self) {
        if self.installed {
            ACTIVE_MASKING_PRESENT.with(|cell| cell.set(self.previous_present));
            ACTIVE_MASKING_SCOPE.with(|cell| {
                *cell.borrow_mut() = self.previous_scope.take();
            });
        }
    }
}

/// O(1) TLS check — true when the current statement has at least one active masked table.
#[inline]
pub(crate) fn any_active_masking() -> bool {
    ACTIVE_MASKING_PRESENT.with(Cell::get)
}

/// Active masking plan for `table` in the current statement, if any columns remain masked.
#[inline]
pub(crate) fn active_plan_for_table(table: &str) -> Option<Arc<TableMaskingPlan>> {
    if !any_active_masking() {
        return None;
    }
    ACTIVE_MASKING_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|scope| scope.plan_for(table))
            .cloned()
    })
}

/// True when `table` has at least one masked column for the current statement's caller.
#[inline]
pub(crate) fn active_table_has_masking(table: &str) -> bool {
    if !any_active_masking() {
        return false;
    }
    ACTIVE_MASKING_SCOPE.with(|cell| {
        cell.borrow()
            .as_ref()
            .is_some_and(|scope| scope.plan_for(table).is_some())
    })
}

/// True when `filter` references any column of `table` that is actively masked for the
/// current caller. Used to disable raw index/zone-map/bloom-filter pruning so predicates on
/// masked columns evaluate strictly on masked values (preventing side-channel / oracle leaks),
/// while unmasked PK / secondary indexes stay fast.
pub(crate) fn filter_references_masked_column(
    table: &str,
    table_alias: Option<&str>,
    filter: &Filter,
) -> bool {
    let Some(plan) = active_plan_for_table(table) else {
        return false;
    };
    let mut columns = BTreeSet::new();
    super::authz::policy_columns::collect_filter_columns(filter, table, table_alias, &mut columns);
    columns.iter().any(|col| plan.function_for(col).is_some())
}

/// Return a masked `Cow` of `entity` if `table` has active masking for the current caller,
/// or a zero-copy `Cow::Borrowed(entity)` otherwise.
#[inline]
pub(crate) fn mask_entity_ref<'a>(
    table: &str,
    entity: &'a UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> Cow<'a, UnifiedEntity> {
    if !any_active_masking() {
        return Cow::Borrowed(entity);
    }
    let Some(plan) = active_plan_for_table(table) else {
        return Cow::Borrowed(entity);
    };
    let mut cloned = entity.clone();
    plan.mask_entity_in_place(&mut cloned, fallback_schema);
    Cow::Owned(cloned)
}

/// Mask an already-`Cow` entity in place (zero-copy when unmasked).
#[inline]
pub(crate) fn mask_entity_cow<'a>(
    table: &str,
    entity: Cow<'a, UnifiedEntity>,
    fallback_schema: Option<&[String]>,
) -> Cow<'a, UnifiedEntity> {
    if !any_active_masking() {
        return entity;
    }
    let Some(plan) = active_plan_for_table(table) else {
        return entity;
    };
    let mut owned = entity.into_owned();
    plan.mask_entity_in_place(&mut owned, fallback_schema);
    Cow::Owned(owned)
}

/// Mask an owned `UnifiedEntity` in place when active masking applies to `table`.
#[inline]
pub(crate) fn mask_entity_owned(
    table: &str,
    mut entity: UnifiedEntity,
    fallback_schema: Option<&[String]>,
) -> UnifiedEntity {
    if let Some(plan) = active_plan_for_table(table) {
        plan.mask_entity_in_place(&mut entity, fallback_schema);
    }
    entity
}

/// Mask a materialized `UnifiedRecord` in place when active masking applies to `table`.
#[inline]
pub(crate) fn mask_record_in_place(table: &str, record: &mut UnifiedRecord) {
    if let Some(plan) = active_plan_for_table(table) {
        plan.mask_record(record);
    }
}

/// Mask a slice of materialized `UnifiedRecord`s (used by DML `RETURNING` projections).
#[inline]
pub(crate) fn mask_records_for_table(table: &str, records: &mut [UnifiedRecord]) {
    if records.is_empty() {
        return;
    }
    if let Some(plan) = active_plan_for_table(table) {
        for record in records {
            plan.mask_record(record);
        }
    }
}

impl RedDBRuntime {
    /// Lock-free O(1) check whether any collection in this runtime declares masked columns.
    #[inline]
    pub(crate) fn has_masked_tables(&self) -> bool {
        self.inner.masked_tables_count.load(Ordering::Relaxed) > 0
    }

    /// Synchronize the runtime masking registry from a persisted `CollectionContract`.
    pub(crate) fn sync_table_masking_from_contract(&self, contract: &CollectionContract) {
        let key = canonical_masking_table_key(&contract.name);
        let plan = TableMaskingPlan::from_contract(contract).map(Arc::new);
        let mut guard = self.inner.masked_tables.write();
        match plan {
            Some(plan) => {
                guard.insert(key, plan);
            }
            None => {
                guard.remove(&key);
            }
        }
        self.inner
            .masked_tables_count
            .store(guard.len(), Ordering::Release);
    }

    /// Remove any masking policy entry for a dropped collection.
    pub(crate) fn remove_table_masking(&self, table: &str) {
        if !self.has_masked_tables() {
            return;
        }
        let key = canonical_masking_table_key(table);
        let mut guard = self.inner.masked_tables.write();
        if guard.remove(&key).is_some() {
            self.inner
                .masked_tables_count
                .store(guard.len(), Ordering::Release);
        }
    }

    /// Rehydrate the runtime masking registry from persisted collection contracts on boot/reopen.
    pub(crate) fn hydrate_table_masking_from_contracts(&self) {
        let contracts = self.inner.db.snapshot().collection_contracts();
        let mut guard = self.inner.masked_tables.write();
        guard.clear();
        for contract in contracts {
            if let Some(plan) = TableMaskingPlan::from_contract(&contract) {
                guard.insert(canonical_masking_table_key(&contract.name), Arc::new(plan));
            }
        }
        self.inner
            .masked_tables_count
            .store(guard.len(), Ordering::Release);
    }

    /// True if `table` has any actively masked column for the current caller.
    #[inline]
    pub(crate) fn has_active_masking_for(&self, table: &str) -> bool {
        if !self.has_masked_tables() || current_caller_is_privileged() {
            return false;
        }
        let key = canonical_masking_table_key(table);
        let plan = {
            let guard = self.inner.masked_tables.read();
            guard.get(&key).cloned()
        };
        let Some(plan) = plan else {
            return false;
        };
        self.filter_plan_for_current_caller(table, &plan).is_some()
    }

    fn build_caller_masking_scope(&self) -> Option<Arc<ActiveMaskingScope>> {
        if !self.has_masked_tables() || current_caller_is_privileged() {
            return None;
        }
        let snapshot: Vec<(String, Arc<TableMaskingPlan>)> = {
            let guard = self.inner.masked_tables.read();
            if guard.is_empty() {
                return None;
            }
            guard
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };
        let mut active_tables = HashMap::new();
        for (table_key, plan) in snapshot {
            if let Some(filtered) = self.filter_plan_for_current_caller(&table_key, &plan) {
                active_tables.insert(table_key, Arc::new(filtered));
            }
        }
        if active_tables.is_empty() {
            None
        } else {
            Some(Arc::new(ActiveMaskingScope {
                tables: active_tables,
            }))
        }
    }

    fn filter_plan_for_current_caller(
        &self,
        table: &str,
        plan: &TableMaskingPlan,
    ) -> Option<TableMaskingPlan> {
        let Some((username, role)) = current_auth_identity() else {
            // Anonymous network caller (current_caller_is_privileged() was false):
            // never unmasked.
            return Some(plan.clone());
        };
        if role.can_admin() {
            return None;
        }
        let auth_store = self.inner.auth_store.read().clone();
        let Some(auth_store) = auth_store else {
            return Some(plan.clone());
        };
        let principal = current_auth_principal()
            .unwrap_or_else(|| UserId::from_parts(current_tenant().as_deref(), &username));
        let remaining: Vec<(String, ColumnMaskingFunction)> = plan
            .columns
            .iter()
            .filter(|(col, _)| !auth_store.can_unmask_column(&principal, role, table, col))
            .cloned()
            .collect();
        if remaining.is_empty() {
            None
        } else {
            Some(TableMaskingPlan { columns: remaining })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::api::RedDBOptions;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, set_anonymous_request, set_current_auth_principal,
    };
    use crate::runtime::RedDBRuntime;
    use reddb_types::Value;

    struct AuthGuard;
    impl Drop for AuthGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            set_anonymous_request(false);
        }
    }

    fn as_user<F, R>(username: &str, role: Role, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = AuthGuard;
        set_anonymous_request(false);
        set_current_auth_principal(UserId::platform(username), role);
        f()
    }

    fn as_anonymous<F, R>(f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = AuthGuard;
        clear_current_auth_identity();
        set_anonymous_request(true);
        f()
    }

    fn setup_auth_runtime() -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("bootstrap");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("create analyst");
        auth.create_user("writer", "writer-pw", Role::Write)
            .expect("create writer");
        runtime.set_auth_store(Arc::clone(&auth));
        (runtime, auth)
    }

    fn single_str(res: &crate::runtime::RuntimeQueryResult, col: &str) -> String {
        res.result.records[0]
            .get(col)
            .and_then(|v| match v {
                Value::Text(s) => Some(s.as_ref()),
                _ => None,
            })
            .unwrap_or("")
            .to_string()
    }

    #[test]
    fn dynamic_pii_masking_all_functions_roles_and_null_preservation() {
        let (runtime, _auth) = setup_auth_runtime();
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query(
                    "CREATE TABLE customers (\
                        id INT PRIMARY KEY, \
                        name TEXT, \
                        email TEXT MASKED WITH (FUNCTION = 'email()'), \
                        phone TEXT MASKED WITH PHONE, \
                        ssn TEXT MASKED WITH (FUNCTION = 'partial(0, \"***-**-\", 4)'), \
                        card TEXT MASKED WITH LAST(4), \
                        token TEXT MASKED WITH HASH, \
                        salary INT MASKED WITH DEFAULT, \
                        note TEXT MASKED WITH NULL, \
                        secret_code TEXT MASKED WITH REDACT\
                    )",
                )
                .expect("create masked table");
            runtime
                .execute_query(
                    "INSERT INTO customers (id, name, email, phone, ssn, card, token, salary, note, secret_code) VALUES \
                     (1, 'Alice', 'alice@example.com', '+1 (415) 555-1234', '123-45-6789', '4111-1111-1111-4242', 'tok_live_abc', 180000, 'vip', 'op-secret'), \
                     (2, 'Bob', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
                )
                .expect("insert customers");
        });

        // Admin sees unmasked raw values.
        as_user("admin", Role::Admin, || {
            let res = runtime
                .execute_query("SELECT * FROM customers WHERE id = 1")
                .expect("admin select");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(single_str(&res, "email"), "alice@example.com");
            assert_eq!(single_str(&res, "ssn"), "123-45-6789");
            assert_eq!(
                res.result.records[0].get("salary"),
                Some(&Value::Integer(180000))
            );
        });

        // Embedded local caller (no auth identity, not anonymous) sees unmasked raw values.
        clear_current_auth_identity();
        set_anonymous_request(false);
        let embedded = runtime
            .execute_query("SELECT email, ssn FROM customers WHERE id = 1")
            .expect("embedded select");
        assert_eq!(single_str(&embedded, "email"), "alice@example.com");
        assert_eq!(single_str(&embedded, "ssn"), "123-45-6789");

        // Authenticated Role::Read sees all 8 masking functions applied, with NULL preserved.
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT * FROM customers WHERE id = 1")
                .expect("analyst select");
            assert_eq!(res.result.records.len(), 1);
            let row = &res.result.records[0];
            assert_eq!(row.get("name"), Some(&Value::text("Alice")));
            assert_eq!(row.get("email"), Some(&Value::text("a***@example.com")));
            assert_eq!(row.get("phone"), Some(&Value::text("+* (***) ***-1234")));
            assert_eq!(row.get("ssn"), Some(&Value::text("***-**-6789")));
            assert_eq!(row.get("card"), Some(&Value::text("***************4242")));
            let hashed: &str = match row.get("token") {
                Some(Value::Text(s)) => s.as_ref(),
                other => panic!("expected masked hash text, got {other:?}"),
            };
            assert!(
                hashed.starts_with("sha256:"),
                "unexpected hash value: {hashed}"
            );
            assert_ne!(hashed, "tok_live_abc");
            assert_eq!(row.get("salary"), Some(&Value::Integer(0)));
            assert_eq!(row.get("note"), Some(&Value::Null));
            assert_eq!(row.get("secret_code"), Some(&Value::text("REDACTED")));

            // NULL values remain NULL (never replaced by a non-null mask).
            let null_row = runtime
                .execute_query(
                    "SELECT email, phone, ssn, salary, secret_code FROM customers WHERE id = 2",
                )
                .expect("analyst null row");
            assert_eq!(null_row.result.records.len(), 1);
            for col in ["email", "phone", "ssn", "salary", "secret_code"] {
                assert_eq!(
                    null_row.result.records[0].get(col),
                    Some(&Value::Null),
                    "NULL must be preserved for {col}"
                );
            }
        });

        // Anonymous network caller also sees masked values.
        as_anonymous(|| {
            let res = runtime
                .execute_query("SELECT email, ssn FROM customers WHERE id = 1")
                .expect("anonymous select");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });
    }

    #[test]
    fn dynamic_pii_masking_grant_revoke_unmask_table_and_column_scoping() {
        let (runtime, auth) = setup_auth_runtime();
        // Exercise GRANT/REVOKE UNMASK under strict PolicyOnly mode as well, ensuring
        // REVOKE UNMASK never strips a companion `GRANT ALL` synthetic IAM policy.
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query(
                    "CREATE TABLE users (\
                        id INT PRIMARY KEY, \
                        email TEXT MASKED WITH EMAIL, \
                        ssn TEXT MASKED WITH PARTIAL(0, '***-**-', 4)\
                    )",
                )
                .expect("create users");
            runtime
                .execute_query(
                    "INSERT INTO users (id, email, ssn) VALUES (1, 'alice@example.com', '123-45-6789')",
                )
                .expect("insert user");
            // GRANT ALL must NOT imply UNMASK!
            runtime
                .execute_query("GRANT ALL ON TABLE users TO analyst")
                .expect("grant all");
        });

        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after grant all");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });

        // Column-level GRANT UNMASK (email) unmasks ONLY email, leaving ssn masked.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("GRANT UNMASK (email) ON TABLE users TO analyst")
                .expect("grant unmask email");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after column unmask");
            assert_eq!(single_str(&res, "email"), "alice@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });

        // Column-level REVOKE UNMASK (email) re-masks email immediately.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("REVOKE UNMASK (email) ON TABLE users FROM analyst")
                .expect("revoke unmask email");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after revoke column unmask");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });

        // Table-level GRANT UNMASK unmasks every masked column on the table.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("GRANT UNMASK ON TABLE users TO analyst")
                .expect("grant table unmask");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after table unmask");
            assert_eq!(single_str(&res, "email"), "alice@example.com");
            assert_eq!(single_str(&res, "ssn"), "123-45-6789");
        });

        // Table-level REVOKE UNMASK re-masks all columns while keeping GRANT ALL SELECT intact.
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("REVOKE UNMASK ON TABLE users FROM analyst")
                .expect("revoke table unmask");
        });
        as_user("analyst", Role::Read, || {
            let res = runtime
                .execute_query("SELECT email, ssn FROM users WHERE id = 1")
                .expect("analyst after revoke table unmask");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");
        });
    }

    #[test]
    fn dynamic_pii_masking_anti_leak_where_index_expr_group_join_cte_cache_and_dml() {
        let (runtime, _auth) = setup_auth_runtime();
        as_user("admin", Role::Admin, || {
            runtime
                .execute_query("SET CONFIG runtime.result_cache.enabled = true")
                .expect("enable result cache");
            runtime
                .execute_query(
                    "CREATE TABLE accounts (\
                        id INT PRIMARY KEY, \
                        name TEXT, \
                        email TEXT MASKED WITH EMAIL, \
                        ssn TEXT MASKED WITH PARTIAL(0, '***-**-', 4)\
                    )",
                )
                .expect("create accounts");
            runtime
                .execute_query("CREATE INDEX idx_accounts_email ON accounts (email)")
                .expect("create email index");
            runtime
                .execute_query("CREATE INDEX idx_accounts_ssn ON accounts (ssn)")
                .expect("create ssn index");
            runtime
                .execute_query(
                    "CREATE TABLE orders (id INT PRIMARY KEY, account_id INT, total INT)",
                )
                .expect("create orders");
            runtime
                .execute_query(
                    "INSERT INTO accounts (id, name, email, ssn) VALUES \
                     (1, 'Alice', 'alice@example.com', '123-45-6789'), \
                     (2, 'Aaron', 'aaron@example.com', '987-65-6789')",
                )
                .expect("insert accounts");
            runtime
                .execute_query("INSERT INTO orders (id, account_id, total) VALUES (10, 1, 500)")
                .expect("insert order");
        });

        // Prime result cache as Admin first — analyst MUST NOT receive cached raw rows.
        as_user("admin", Role::Admin, || {
            let res = runtime
                .execute_query("SELECT id, email, ssn FROM accounts WHERE id = 1")
                .expect("admin prime");
            assert_eq!(single_str(&res, "email"), "alice@example.com");
        });

        as_user("analyst", Role::Read, || {
            // 1. Result cache isolation + PK index still works.
            let res = runtime
                .execute_query("SELECT id, email, ssn FROM accounts WHERE id = 1")
                .expect("analyst same query");
            assert_eq!(single_str(&res, "email"), "a***@example.com");
            assert_eq!(single_str(&res, "ssn"), "***-**-6789");

            // 2. Alias & expression cannot bypass masking.
            let expr = runtime
                .execute_query(
                    "SELECT email AS contact, UPPER(email) AS up_email FROM accounts WHERE id = 1",
                )
                .expect("analyst expr");
            assert_eq!(single_str(&expr, "contact"), "a***@example.com");
            assert_eq!(single_str(&expr, "up_email"), "A***@EXAMPLE.COM");

            // 3. Anti-oracle WHERE on indexed masked column: raw value returns 0 rows!
            let raw_probe = runtime
                .execute_query("SELECT id FROM accounts WHERE ssn = '123-45-6789'")
                .expect("raw ssn probe");
            assert_eq!(raw_probe.result.records.len(), 0);
            let raw_email_probe = runtime
                .execute_query("SELECT id FROM accounts WHERE email = 'alice@example.com'")
                .expect("raw email probe");
            assert_eq!(raw_email_probe.result.records.len(), 0);
            let raw_count_probe = runtime
                .execute_query("SELECT COUNT(*) AS cnt FROM accounts WHERE ssn = '123-45-6789'")
                .expect("raw count probe");
            assert_eq!(
                raw_count_probe.result.records[0].get("cnt"),
                Some(&Value::Integer(0))
            );

            // Filtering by the masked value matches both rows sharing the masked representation.
            let masked_probe = runtime
                .execute_query("SELECT id FROM accounts WHERE ssn = '***-**-6789'")
                .expect("masked ssn probe");
            assert_eq!(masked_probe.result.records.len(), 2);

            // 4. GROUP BY on masked column merges rows into masked buckets (no raw leakage).
            let grouped = runtime
                .execute_query("SELECT email, COUNT(*) AS cnt FROM accounts GROUP BY email")
                .expect("group by masked email");
            assert_eq!(grouped.result.records.len(), 1);
            assert_eq!(single_str(&grouped, "email"), "a***@example.com");
            assert_eq!(
                grouped.result.records[0].get("cnt"),
                Some(&Value::Integer(2))
            );

            // 5. JOIN masks columns from the masked table (both qualified and aliased).
            let joined = runtime
                .execute_query(
                    "SELECT o.id, a.email AS email, a.ssn AS ssn FROM orders o JOIN accounts a ON o.account_id = a.id",
                )
                .expect("join masked table");
            assert_eq!(joined.result.records.len(), 1);
            assert_eq!(single_str(&joined, "email"), "a***@example.com");
            assert_eq!(single_str(&joined, "ssn"), "***-**-6789");

            // 6. CTE masks columns inside the CTE query.
            let cte = runtime
                .execute_query(
                    "WITH c AS (SELECT id, email, ssn FROM accounts WHERE id = 1) SELECT email, ssn FROM c",
                )
                .expect("cte masked table");
            assert_eq!(cte.result.records.len(), 1);
            assert_eq!(single_str(&cte, "email"), "a***@example.com");
            assert_eq!(single_str(&cte, "ssn"), "***-**-6789");
        });

        // 7. Non-admin UPDATE preserves raw PII in storage AND masks RETURNING *.
        as_user("writer", Role::Write, || {
            let updated = runtime
                .execute_query(
                    "UPDATE accounts SET name = 'Alicia' WHERE id = 1 RETURNING name, email, ssn",
                )
                .expect("writer update returning");
            assert_eq!(updated.result.records.len(), 1);
            assert_eq!(single_str(&updated, "name"), "Alicia");
            assert_eq!(single_str(&updated, "email"), "a***@example.com");
            assert_eq!(single_str(&updated, "ssn"), "***-**-6789");
        });
        // Verify raw PII in storage was NOT overwritten with masked strings!
        as_user("admin", Role::Admin, || {
            let check = runtime
                .execute_query("SELECT name, email, ssn FROM accounts WHERE id = 1")
                .expect("admin verify raw after update");
            assert_eq!(single_str(&check, "name"), "Alicia");
            assert_eq!(single_str(&check, "email"), "alice@example.com");
            assert_eq!(single_str(&check, "ssn"), "123-45-6789");
        });
    }

    #[test]
    fn dynamic_pii_masking_alter_table_and_persistent_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("masking_persist.rdb");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("bootstrap");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("create analyst");

        {
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("open");
            runtime.set_auth_store(Arc::clone(&auth));
            as_user("admin", Role::Admin, || {
                runtime
                    .execute_query(
                        "CREATE TABLE profiles (id INT PRIMARY KEY, email TEXT, phone TEXT)",
                    )
                    .expect("create profiles");
                runtime
                    .execute_query(
                        "INSERT INTO profiles (id, email, phone) VALUES (1, 'bob@acme.io', '555-867-5309')",
                    )
                    .expect("insert profile");
                runtime
                    .execute_query(
                        "ALTER TABLE profiles \
                         ALTER COLUMN email ADD MASKED WITH (FUNCTION = 'email()'), \
                         ALTER COLUMN phone SET MASKED WITH LAST(4)",
                    )
                    .expect("alter add masking");
                runtime
                    .execute_query("ALTER TABLE profiles ADD COLUMN backup TEXT MASKED WITH REDACT")
                    .expect("alter add masked column");
                runtime
                    .execute_query("UPDATE profiles SET backup = 'top-secret' WHERE id = 1")
                    .expect("set backup");
            });

            as_user("analyst", Role::Read, || {
                let res = runtime
                    .execute_query("SELECT email, phone, backup FROM profiles WHERE id = 1")
                    .expect("analyst before reopen");
                assert_eq!(single_str(&res, "email"), "b***@acme.io");
                assert_eq!(single_str(&res, "phone"), "********5309");
                assert_eq!(single_str(&res, "backup"), "REDACTED");
            });
        }

        // Full close & reopen: masking rules MUST rehydrate automatically from persisted contracts.
        {
            let reopened =
                RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).expect("reopen");
            reopened.set_auth_store(Arc::clone(&auth));
            assert!(reopened.has_masked_tables());

            as_user("analyst", Role::Read, || {
                let res = reopened
                    .execute_query("SELECT email, phone, backup FROM profiles WHERE id = 1")
                    .expect("analyst after reopen");
                assert_eq!(single_str(&res, "email"), "b***@acme.io");
                assert_eq!(single_str(&res, "phone"), "********5309");
                assert_eq!(single_str(&res, "backup"), "REDACTED");
            });

            // DROP MASKED removes masking immediately and survives DROP TABLE cleanly.
            as_user("admin", Role::Admin, || {
                reopened
                    .execute_query("ALTER TABLE profiles ALTER COLUMN email DROP MASKED")
                    .expect("drop masking on email");
            });
            as_user("analyst", Role::Read, || {
                let res = reopened
                    .execute_query("SELECT email, phone FROM profiles WHERE id = 1")
                    .expect("analyst after drop mask");
                assert_eq!(single_str(&res, "email"), "bob@acme.io");
                assert_eq!(single_str(&res, "phone"), "********5309");
            });

            as_user("admin", Role::Admin, || {
                reopened
                    .execute_query("DROP TABLE profiles")
                    .expect("drop table");
            });
            assert!(!reopened.has_masked_tables());
        }
    }
}
