//! Native migration execution: CREATE / APPLY / ROLLBACK / EXPLAIN MIGRATION

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use super::execution_context::{
    current_auth_identity, current_auth_principal, current_scope_override, current_tenant,
    RunAsGuard, ScopeOverrideGuard, SessionTenantGuard,
};
use super::*;
use crate::application::migration_collections as mc;
use crate::application::migration_graph;
use crate::application::migration_inference;
use crate::application::vcs::{Author, CreateCommitInput};
use crate::auth::{Role, UserId};
use crate::runtime::within_clause::{FieldOverride, ScopeOverride};
use crate::storage::unified::entity::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_rql::ast::{
    ApplyMigrationQuery, ApplyMigrationTarget, CreateMigrationQuery, ExplainMigrationQuery,
    RollbackMigrationQuery,
};
use reddb_rql::lexer::{Lexer, Token};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// The statements of a migration body. A `;` inside a text, a quoted name or a
/// comment ends none (B-649).
fn split_statements(body: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    let mut start = 0;
    let mut has_token = false;
    let mut lexer = Lexer::new(body);
    loop {
        match lexer.next_token() {
            Ok(token) if matches!(token.token, Token::Semi | Token::Eof) => {
                let end = token.start.offset as usize;
                if has_token {
                    statements.push(body[start..end].trim());
                }
                if token.token == Token::Eof {
                    break;
                }
                start = token.end.offset as usize;
                has_token = false;
            }
            Ok(_) => has_token = true,
            // Bodies stored before B-649 can have lost the quote in a text.
            Err(_) => {
                let rest = body[start..].split(';').map(str::trim);
                statements.extend(rest.filter(|statement| !statement.is_empty()));
                break;
            }
        }
    }
    statements
}

fn val_text(v: &Value) -> Option<&str> {
    if let Value::Text(s) = v {
        Some(s.as_ref())
    } else {
        None
    }
}

fn val_bool(v: &Value) -> Option<bool> {
    if let Value::Boolean(b) = v {
        Some(*b)
    } else {
        None
    }
}

fn migration_author(rt: &RedDBRuntime) -> Author {
    let store = rt.inner.db.snapshot().store();
    let name = store
        .get_config("vcs.author.name")
        .and_then(|v| {
            if let Value::Text(s) = v {
                Some(s.to_string())
            } else {
                None
            }
        })
        .unwrap_or_else(|| "reddb".to_string());
    let email = store
        .get_config("vcs.author.email")
        .and_then(|v| {
            if let Value::Text(s) = v {
                Some(s.to_string())
            } else {
                None
            }
        })
        .unwrap_or_else(|| "reddb@localhost".to_string());
    Author { name, email }
}

/// The field of a migration that names its [`Creator`].
const CREATED_BY: &str = "created_by";

/// The user who stored a migration. It runs with the rights of that user, not
/// with those of the administrator who applies it.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct Creator {
    tenant: Option<String>,
    user: String,
    /// A login, such as an API key, can have a lower role than its user.
    role: Role,
    /// When the account was made: a later one can have the same name. `None`:
    /// the login came from another service and has no account here.
    account: Option<u64>,
}

/// With whose rights a stored migration runs.
#[derive(Debug)]
enum Rights {
    Creator(UserId, Role),
    /// Those of the caller: the login is off, or the caller is the server.
    Caller,
    /// Nobody knows who stored it. An administrator has to name it.
    CallerIfNamed,
}

impl Creator {
    /// The user of the running statement. `None`: a call without a login.
    fn current(rt: &RedDBRuntime) -> Option<Self> {
        let (_, role) = current_auth_identity()?;
        let id = current_auth_principal()?;
        Some(Self {
            account: Self::account(rt, &id),
            tenant: id.tenant,
            user: id.username,
            role,
        })
    }

    /// When the account of `id` was made, if there is one.
    fn account(rt: &RedDBRuntime, id: &UserId) -> Option<u64> {
        let user = rt
            .auth_store()?
            .get_user(id.tenant.as_deref(), &id.username)?;
        // An account always has a number, so that it is never taken for a login
        // of another service.
        Some(u64::try_from(user.created_at).unwrap_or(u64::MAX))
    }

    fn id(&self) -> UserId {
        UserId::from_parts(self.tenant.as_deref(), &self.user)
    }

    /// The role that the creator had and still has.
    fn rights(&self, rt: &RedDBRuntime, name: &str) -> RedDBResult<Rights> {
        let id = self.id();
        // A server that doesn't save its users makes the account of the caller
        // again at every start.
        let caller =
            current_auth_identity().filter(|_| current_auth_principal() == Some(id.clone()));
        if let Some((_, role)) = caller {
            return Ok(Rights::Creator(id, role.min(self.role)));
        }
        let role = match self.account {
            None => self.role,
            Some(account) => rt
                .auth_store()
                .and_then(|users| users.active_user_role(&id))
                .filter(|_| Self::account(rt, &id) == Some(account))
                .map(|role| role.min(self.role))
                .ok_or_else(|| {
                    RedDBError::Query(format!(
                        "migration '{name}' was not run: the user `{id}`, who stored it, has no \
                         active account any more. To run it with your own rights, read it with \
                         EXPLAIN MIGRATION {name} and store it again under a new name"
                    ))
                })?,
        };
        Ok(Rights::Creator(id, role))
    }
}

/// With whose rights the migration with these fields runs.
fn rights_of(rt: &RedDBRuntime, name: &str, fields: &Fields) -> RedDBResult<Rights> {
    if !rt.auth_store().is_some_and(|users| users.is_enabled()) {
        return Ok(Rights::Caller);
    }
    match fields.get(CREATED_BY) {
        Some(Value::Json(creator)) => ::serde_json::from_slice::<Creator>(creator)
            .map_err(|error| {
                RedDBError::Internal(format!(
                    "migration '{name}' was not run: nobody can tell who stored it: {error}"
                ))
            })?
            .rights(rt, name),
        // Up to v1.62.26 no migration named its creator.
        _ if current_auth_identity().is_some() => Ok(Rights::CallerIfNamed),
        _ => Ok(Rights::Caller),
    }
}

/// Everything that makes the statements of a migration run as its creator.
struct CreatorScope {
    _session: SessionTenantGuard,
    _scope: ScopeOverrideGuard,
    _user: RunAsGuard,
}

impl CreatorScope {
    /// The tenant is the one that the administrator chose, if the creator may
    /// choose it too, or else the creator's own.
    fn enter(rt: &RedDBRuntime, creator: UserId, role: Role) -> RedDBResult<Self> {
        let chosen = current_tenant();
        let own = creator.tenant.clone();
        let user = RunAsGuard::install(creator, role);
        if chosen.is_some() {
            rt.check_set_tenant_privilege(chosen.as_deref())?;
        }
        // The name and the role in a `WITHIN` are those of the administrator.
        let scope = ScopeOverride {
            tenant: match &own {
                Some(tenant) => FieldOverride::Set(tenant.clone()),
                None => current_scope_override().unwrap_or_default().tenant,
            },
            ..ScopeOverride::default()
        };
        Ok(Self {
            _session: SessionTenantGuard::install(chosen.or(own)),
            _scope: ScopeOverrideGuard::install(scope),
            _user: user,
        })
    }
}

fn insert_meta_row(
    store: &UnifiedStore,
    collection: &str,
    fields: HashMap<String, Value>,
) -> RedDBResult<EntityId> {
    let _ = store.get_or_create_collection(collection);
    store
        .insert_auto(
            collection,
            UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::TableRow {
                    table: Arc::from(collection),
                    row_id: 0,
                },
                EntityData::Row(RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(fields)),
                    schema: None,
                }),
            ),
        )
        .map_err(|e| RedDBError::Internal(e.to_string()))
}

type Fields = HashMap<String, Value>;

fn field_text<'a>(fields: &'a Fields, name: &str) -> Option<&'a str> {
    fields.get(name).and_then(val_text)
}

fn is_applied(fields: &Fields) -> bool {
    field_text(fields, "status") == Some("applied")
}

/// Current rows of a migration collection, oldest first. A checkpoint moves
/// rows to disk, so the ones in memory are not enough.
fn meta_rows(store: &UnifiedStore, collection: &str) -> RedDBResult<Vec<(UnifiedEntity, Fields)>> {
    let Some(manager) = store.get_collection(collection) else {
        return Ok(Vec::new());
    };
    let mut rows = Vec::new();
    RedDBRuntime::visit_search_rows(store, &manager, None, |entity| {
        if let EntityData::Row(row) = &entity.data {
            let fields = row
                .iter_fields()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect();
            rows.push((entity, fields));
        }
        true
    })?;
    rows.sort_by_key(|(entity, _)| entity.id.raw());
    Ok(rows)
}

/// Find a migration row by name. Returns the entity and its named fields.
///
/// v1.61.0 to v1.62.23 didn't see rows on disk, so they could store the same
/// name twice. The applied one counts: applying it again could change data.
fn find_migration(
    store: &UnifiedStore,
    name: &str,
) -> RedDBResult<Option<(UnifiedEntity, Fields)>> {
    Ok(meta_rows(store, mc::MIGRATIONS)?
        .into_iter()
        .filter(|(_, fields)| field_text(fields, "name") == Some(name))
        .max_by_key(|(_, fields)| is_applied(fields)))
}

/// Set fields of an existing migration row (by name).
fn update_migration<const N: usize>(
    store: &UnifiedStore,
    name: &str,
    changes: [(&str, Value); N],
) -> RedDBResult<()> {
    let manager = store.get_collection(mc::MIGRATIONS).ok_or_else(|| {
        RedDBError::Internal("red.migration.definitions collection not found".to_string())
    })?;
    let (mut entity, mut fields) = find_migration(store, name)?
        .ok_or_else(|| RedDBError::NotFound(format!("migration '{name}' not found")))?;
    for (key, value) in changes {
        fields.insert(key.to_string(), value);
    }
    entity.data = EntityData::Row(RowData {
        columns: Vec::new(),
        named: Some(Box::new(fields)),
        schema: None,
    });
    // The log has to know too, or a crash brings back the old row.
    let _publication = store.vault_publication_lock.lock();
    manager
        .update(entity.clone())
        .map_err(|e| RedDBError::Internal(e.to_string()))?;
    store
        .persist_entities_to_pager(mc::MIGRATIONS, &[entity])
        .map_err(|e| RedDBError::Internal(e.to_string()))
}

/// Record that a migration was applied or rolled back.
///
/// The changes reach the disk before the record, so a crash can't leave a
/// migration marked as applied without them. The record is on disk before the
/// answer, so a crash can't make an applied migration run twice. A server with
/// delayed durability needs both syncs: it answers before its log is on disk,
/// and rows and migration records can be in different log files.
fn record_outcome<const N: usize>(
    store: &UnifiedStore,
    name: &str,
    changes: [(&str, Value); N],
) -> RedDBResult<()> {
    let sync = || {
        store
            .sync_control_metadata()
            .map_err(|e| RedDBError::Internal(e.to_string()))
    };
    sync()?;
    update_migration(store, name, changes)?;
    sync()
}

/// Load all dependency edges from red.migration.dependencies.
fn load_all_edges(store: &UnifiedStore) -> RedDBResult<Vec<(String, String)>> {
    Ok(meta_rows(store, mc::MIGRATION_DEPS)?
        .iter()
        .filter_map(|(_, fields)| {
            Some((
                field_text(fields, "migration_id")?.to_string(),
                field_text(fields, "depends_on_id")?.to_string(),
            ))
        })
        .collect())
}

impl RedDBRuntime {
    /// CREATE MIGRATION — register a migration definition with status=pending.
    pub fn execute_create_migration(
        &self,
        raw_query: &str,
        q: &CreateMigrationQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let _write = self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let store_arc = self.inner.db.snapshot().store();
        let store: &UnifiedStore = &store_arc;

        if find_migration(store, &q.name)?.is_some() {
            return Err(RedDBError::Query(format!(
                "migration '{}' already exists",
                q.name
            )));
        }

        for dep in &q.depends_on {
            if find_migration(store, dep)?.is_none() {
                return Err(RedDBError::Query(format!(
                    "migration '{dep}' referenced in DEPENDS ON does not exist"
                )));
            }
        }

        // Cycle detection: check that adding name → dep edges wouldn't create a cycle.
        let existing_edges = load_all_edges(store)?;
        for dep in &q.depends_on {
            if migration_graph::would_create_cycle(&existing_edges, q.name.as_str(), dep) {
                return Err(RedDBError::Query(format!(
                    "adding DEPENDS ON '{dep}' to migration '{}' would create a dependency cycle",
                    q.name
                )));
            }
        }

        let mut fields: HashMap<String, Value> = HashMap::new();
        fields.insert("name".to_string(), Value::text(q.name.as_str()));
        fields.insert("status".to_string(), Value::text("pending"));
        fields.insert(
            "kind".to_string(),
            Value::text(if q.batch_size.is_some() {
                "data"
            } else {
                "schema"
            }),
        );
        fields.insert("body".to_string(), Value::text(q.body.as_str()));
        let creator = Creator::current(self);
        let author = match &creator {
            Some(creator) => creator.id().to_string(),
            None => migration_author(self).name,
        };
        fields.insert("author".to_string(), Value::text(author.as_str()));
        if let Some(creator) = creator {
            let creator = ::serde_json::to_vec(&creator)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            fields.insert(CREATED_BY.to_string(), Value::Json(creator));
        }
        fields.insert("created_at".to_string(), Value::TimestampMs(now_ms()));
        fields.insert("applied_at".to_string(), Value::Null);
        fields.insert("rows_total".to_string(), Value::Null);
        fields.insert("rows_processed".to_string(), Value::UnsignedInteger(0));
        fields.insert("vcs_commit_hash".to_string(), Value::Null);
        fields.insert("no_rollback".to_string(), Value::Boolean(q.no_rollback));
        fields.insert(
            "batch_size".to_string(),
            q.batch_size
                .map(Value::UnsignedInteger)
                .unwrap_or(Value::Null),
        );
        insert_meta_row(store, mc::MIGRATIONS, fields)?;

        for dep in &q.depends_on {
            let mut dep_fields: HashMap<String, Value> = HashMap::new();
            dep_fields.insert("migration_id".to_string(), Value::text(q.name.as_str()));
            dep_fields.insert("depends_on_id".to_string(), Value::text(dep.as_str()));
            dep_fields.insert("inferred".to_string(), Value::Boolean(false));
            insert_meta_row(store, mc::MIGRATION_DEPS, dep_fields)?;
        }

        // Auto-infer additional dependency edges from static analysis of the body.
        let existing_migrations: Vec<(String, String)> = meta_rows(store, mc::MIGRATIONS)?
            .iter()
            .filter_map(|(_, fields)| {
                Some((
                    field_text(fields, "name")?.to_string(),
                    field_text(fields, "body")?.to_string(),
                ))
            })
            .collect();
        let explicit_deps: std::collections::HashSet<String> =
            q.depends_on.iter().cloned().collect();
        let inferred_edges = migration_inference::infer_dependencies(
            q.name.as_str(),
            q.body.as_str(),
            &existing_migrations,
        );
        for (_, dep) in inferred_edges {
            if explicit_deps.contains(&dep) {
                continue; // already stored as explicit
            }
            // Only store if it wouldn't create a cycle (re-check with updated edge set).
            let current_edges = load_all_edges(store)?;
            if !migration_graph::would_create_cycle(&current_edges, q.name.as_str(), &dep) {
                let mut dep_fields: HashMap<String, Value> = HashMap::new();
                dep_fields.insert("migration_id".to_string(), Value::text(q.name.as_str()));
                dep_fields.insert("depends_on_id".to_string(), Value::text(dep.as_str()));
                dep_fields.insert("inferred".to_string(), Value::Boolean(true));
                let _ = insert_meta_row(store, mc::MIGRATION_DEPS, dep_fields);
            }
        }

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("migration '{}' registered (pending)", q.name),
            "create_migration",
        ))
    }

    /// APPLY MIGRATION name [FOR TENANT id] | APPLY MIGRATION * [FOR TENANT id]
    pub fn execute_apply_migration(
        &self,
        raw_query: &str,
        q: &ApplyMigrationQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        // FOR TENANT * fans out to every known tenant.
        if q.for_tenant.as_deref() == Some("*") {
            return self.apply_migration_all_tenants(raw_query, q);
        }
        // FOR TENANT <specific_id>: set tenant context for this apply.
        let _tenant = q
            .for_tenant
            .as_deref()
            .map(super::execution_context::ForTenantGuard::install);

        match &q.target {
            ApplyMigrationTarget::Named(name) => self.apply_single_migration(raw_query, name),
            ApplyMigrationTarget::All => self.apply_all_pending(raw_query),
        }
    }

    fn apply_all_pending(&self, raw_query: &str) -> RedDBResult<RuntimeQueryResult> {
        let store_arc = self.inner.db.snapshot().store();
        let store: &UnifiedStore = &store_arc;
        let pending = self.collect_pending_migrations(store)?;
        if pending.is_empty() {
            return Ok(RuntimeQueryResult::ok_message(
                raw_query.to_string(),
                "no pending migrations",
                "apply_migration",
            ));
        }
        let mut applied = 0u32;
        let mut messages: Vec<String> = Vec::new();
        for name in pending {
            let (_, fields) = find_migration(store, &name)?
                .ok_or_else(|| RedDBError::NotFound(format!("migration '{name}' not found")))?;
            let left_out = match rights_of(self, &name, &fields) {
                Ok(Rights::CallerIfNamed) => format!(
                    "nobody knows who stored it. It would run with your rights: read it with \
                     EXPLAIN MIGRATION {name}, then run APPLY MIGRATION {name}"
                ),
                Err(error) => error.to_string(),
                Ok(_) => String::new(),
            };
            if !left_out.is_empty() {
                messages.push(format!("not run: {name} — {left_out}"));
                continue;
            }
            match self.apply_single_migration(raw_query, &name) {
                Ok(_) => {
                    applied += 1;
                    messages.push(format!("applied: {name}"));
                }
                Err(e) => {
                    messages.push(format!("failed: {name} — {e}"));
                    break;
                }
            }
        }
        let summary = messages.join("; ");
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("applied {applied} migration(s): {summary}"),
            "apply_migration",
        ))
    }

    /// Fan out APPLY MIGRATION * to every known tenant in the auth store.
    fn apply_migration_all_tenants(
        &self,
        raw_query: &str,
        q: &ApplyMigrationQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let tenant_ids = self.list_known_tenants();
        if tenant_ids.is_empty() {
            return Ok(RuntimeQueryResult::ok_message(
                raw_query.to_string(),
                "no tenants found — nothing applied",
                "apply_migration",
            ));
        }
        let mut results: Vec<String> = Vec::new();
        for tenant in &tenant_ids {
            let _tenant = super::execution_context::ForTenantGuard::install(tenant);
            let inner_q = ApplyMigrationQuery {
                target: q.target.clone(),
                for_tenant: None,
            };
            match self.execute_apply_migration(raw_query, &inner_q) {
                Ok(r) => results.push(format!(
                    "tenant={tenant}: {}",
                    r.result
                        .records
                        .first()
                        .and_then(|rec| rec.get("message"))
                        .and_then(|v| val_text(v))
                        .unwrap_or("ok")
                )),
                Err(e) => results.push(format!("tenant={tenant}: error — {e}")),
            }
        }
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &results.join("; "),
            "apply_migration",
        ))
    }

    /// Collect distinct tenant IDs from the auth store.
    fn list_known_tenants(&self) -> Vec<String> {
        let auth_store = match self.inner.auth_store.read().clone() {
            Some(s) => s,
            None => return Vec::new(),
        };
        let users = auth_store.list_users_scoped(None);
        let mut tenants: std::collections::HashSet<String> = std::collections::HashSet::new();
        for u in users {
            if let Some(ref t) = u.tenant_id {
                tenants.insert(t.clone());
            }
        }
        let mut out: Vec<String> = tenants.into_iter().collect();
        out.sort();
        out
    }

    fn collect_pending_migrations(&self, store: &UnifiedStore) -> RedDBResult<Vec<String>> {
        let rows = meta_rows(store, mc::MIGRATIONS)?;
        let mut seen: std::collections::HashSet<&str> = rows
            .iter()
            .filter(|(_, fields)| is_applied(fields))
            .filter_map(|(_, fields)| field_text(fields, "name"))
            .collect();
        let pending: Vec<String> = rows
            .iter()
            .filter(|(_, fields)| field_text(fields, "status") == Some("pending"))
            .filter_map(|(_, fields)| field_text(fields, "name"))
            .filter(|&name| seen.insert(name))
            .map(str::to_string)
            .collect();

        // Sort topologically using the full edge set (includes applied migrations
        // as anchors — only pending nodes end up in the output).
        let all_edges = load_all_edges(store)?;
        // Filter edges to only those between pending migrations.
        let pending_set: std::collections::HashSet<&str> =
            pending.iter().map(|s| s.as_str()).collect();
        let relevant_edges: Vec<(String, String)> = all_edges
            .into_iter()
            .filter(|(m, d)| pending_set.contains(m.as_str()) && pending_set.contains(d.as_str()))
            .collect();

        // A cycle shouldn't happen (guarded at CREATE time); fall back.
        Ok(migration_graph::topological_sort(&pending, &relevant_edges).unwrap_or(pending))
    }

    fn apply_single_migration(
        &self,
        raw_query: &str,
        name: &str,
    ) -> RedDBResult<RuntimeQueryResult> {
        let store_arc = self.inner.db.snapshot().store();
        let store: &UnifiedStore = &store_arc;

        let (_, fields) = find_migration(store, name)?
            .ok_or_else(|| RedDBError::NotFound(format!("migration '{name}' not found")))?;

        let status = fields.get("status").and_then(|v| val_text(v)).unwrap_or("");

        if status == "applied" {
            return Ok(RuntimeQueryResult::ok_message(
                raw_query.to_string(),
                &format!("migration '{name}' is already applied"),
                "apply_migration",
            ));
        }

        // Verify all dependencies are applied.
        let edges = load_all_edges(store)?;
        for (_, dep) in edges.iter().filter(|(migration, _)| migration == name) {
            match find_migration(store, dep)? {
                Some((_, dep_fields)) => {
                    let dep_status = dep_fields
                        .get("status")
                        .and_then(|v| val_text(v))
                        .unwrap_or("");
                    if dep_status != "applied" {
                        return Err(RedDBError::Query(format!(
                            "migration '{name}' depends on '{dep}' which is not yet applied"
                        )));
                    }
                }
                None => {
                    return Err(RedDBError::Query(format!(
                        "migration '{name}' depends on '{dep}' which does not exist"
                    )));
                }
            }
        }

        let body = fields
            .get("body")
            .and_then(|v| val_text(v))
            .unwrap_or("")
            .to_string();
        let batch_size = match fields.get("batch_size") {
            Some(Value::UnsignedInteger(n)) => Some(*n),
            _ => None,
        };
        let no_rollback = fields
            .get("no_rollback")
            .and_then(val_bool)
            .unwrap_or(false);
        let rows_processed_start = match fields.get("rows_processed") {
            Some(Value::UnsignedInteger(n)) => *n,
            _ => 0,
        };

        // A refusal here has run nothing, so the migration stays as it is.
        let scope = match rights_of(self, name, &fields)? {
            Rights::Creator(creator, role) => Some(CreatorScope::enter(self, creator, role)?),
            Rights::Caller | Rights::CallerIfNamed => None,
        };
        let apply_result = if let Some(batch) = batch_size {
            self.apply_batched(store, name, &body, batch, rows_processed_start)
        } else {
            self.apply_statements(name, &body)
        };
        // The commit and the record of the outcome are the server's own work.
        drop(scope);

        match apply_result {
            Err(e) => {
                let err_msg = e.to_string();
                let _ = update_migration(
                    store,
                    name,
                    [
                        ("status", Value::text("failed")),
                        ("error", Value::text(err_msg.as_str())),
                    ],
                );
                Err(RedDBError::Query(format!(
                    "migration '{name}' failed: {err_msg}"
                )))
            }
            Ok(rows_processed) => {
                let author = migration_author(self);
                let commit_hash = match self.vcs_commit(CreateCommitInput {
                    connection_id: 0,
                    message: format!("migration: apply {name}"),
                    author,
                    committer: None,
                    amend: false,
                    allow_empty: true,
                }) {
                    Ok(commit) => commit.hash,
                    Err(e) => {
                        let err_msg = format!("VCS commit failed: {e}");
                        let _ = update_migration(
                            store,
                            name,
                            [
                                ("status", Value::text("failed")),
                                ("error", Value::text(err_msg.as_str())),
                            ],
                        );
                        return Err(RedDBError::Query(format!(
                            "migration '{name}' applied but {err_msg}"
                        )));
                    }
                };

                // Without this record, the next `APPLY MIGRATION *` runs it again.
                record_outcome(
                    store,
                    name,
                    [
                        ("status", Value::text("applied")),
                        ("applied_at", Value::TimestampMs(now_ms())),
                        ("vcs_commit_hash", Value::text(commit_hash.as_str())),
                    ],
                )
                .map_err(|e| {
                    RedDBError::Internal(format!(
                        "migration '{name}' ran, but could not be marked as applied: {e}"
                    ))
                })?;
                let msg = if no_rollback {
                    format!(
                        "migration '{name}' applied — {rows_processed} rows (no rollback, commit: {commit_hash})"
                    )
                } else {
                    format!("migration '{name}' applied (commit: {commit_hash})")
                };
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &msg,
                    "apply_migration",
                ))
            }
        }
    }

    /// Execute a DDL body, one statement after the other.
    /// Returns Ok(0) — row count not tracked for DDL.
    fn apply_statements(&self, name: &str, body: &str) -> RedDBResult<u64> {
        for stmt in split_statements(body) {
            self.execute_query(stmt).map_err(|e| {
                RedDBError::Query(format!("statement in migration '{name}' failed: {e}"))
            })?;
        }
        Ok(0)
    }

    /// Execute a data migration body in batches of `batch_size` rows,
    /// persisting a checkpoint (`rows_processed`) after each batch.
    /// Appends `LIMIT {batch_size}` to the body on each iteration;
    /// stops when the engine reports fewer rows affected than the batch size.
    fn apply_batched(
        &self,
        store: &UnifiedStore,
        name: &str,
        body: &str,
        batch_size: u64,
        initial_processed: u64,
    ) -> RedDBResult<u64> {
        let mut total = initial_processed;
        loop {
            let batch_body = format!("{body} LIMIT {batch_size}");
            let result = self.execute_query(&batch_body).map_err(|e| {
                RedDBError::Query(format!("batch in migration '{name}' failed: {e}"))
            })?;
            let affected = result.affected_rows;
            total += affected;
            // Persist checkpoint so a crash can resume from here.
            let _ = update_migration(
                store,
                name,
                [("rows_processed", Value::UnsignedInteger(total))],
            );
            if affected < batch_size {
                break;
            }
        }
        Ok(total)
    }

    /// ROLLBACK MIGRATION name
    ///
    /// Always refused. The migration's commit also holds every other change
    /// made to versioned tables since the commit before it, so reverting it
    /// removed rows that others wrote (B-347).
    pub fn execute_rollback_migration(
        &self,
        _raw_query: &str,
        q: &RollbackMigrationQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        Err(RedDBError::Query(format!(
            "migration '{}' was not rolled back and nothing changed: ROLLBACK MIGRATION is \
             turned off, because it could also remove rows that others wrote. To undo the \
             migration, write a new one that reverses the change",
            q.name
        )))
    }

    /// EXPLAIN MIGRATION name
    pub fn execute_explain_migration(
        &self,
        raw_query: &str,
        q: &ExplainMigrationQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let store_arc = self.inner.db.snapshot().store();
        let store: &UnifiedStore = &store_arc;

        let columns = vec![
            "migration".to_string(),
            "status".to_string(),
            "kind".to_string(),
            "body".to_string(),
            "estimated_rows".to_string(),
            "lock_duration_ms".to_string(),
        ];

        if q.name == "*" {
            let mut rows = Vec::new();
            for name in self.collect_pending_migrations(store)? {
                let Some((_, fields)) = find_migration(store, &name)? else {
                    continue;
                };
                rows.push(explain_migration_row(&name, &fields));
            }
            return Ok(RuntimeQueryResult::ok_records(
                raw_query.to_string(),
                columns,
                rows,
                "explain_migration",
            ));
        }

        let (_, fields) = find_migration(store, &q.name)?
            .ok_or_else(|| RedDBError::NotFound(format!("migration '{}' not found", q.name)))?;

        Ok(RuntimeQueryResult::ok_records(
            raw_query.to_string(),
            columns,
            vec![explain_migration_row(&q.name, &fields)],
            "explain_migration",
        ))
    }
}

fn explain_migration_row(name: &str, fields: &HashMap<String, Value>) -> Vec<(String, Value)> {
    let status = fields
        .get("status")
        .and_then(|v| val_text(v))
        .unwrap_or("unknown");
    let body = fields.get("body").and_then(|v| val_text(v)).unwrap_or("");
    let kind = fields
        .get("kind")
        .and_then(|v| val_text(v))
        .unwrap_or("schema");

    vec![
        ("migration".to_string(), Value::text(name)),
        ("status".to_string(), Value::text(status)),
        ("kind".to_string(), Value::text(kind)),
        ("body".to_string(), Value::text(body)),
        ("estimated_rows".to_string(), Value::Null),
        ("lock_duration_ms".to_string(), Value::UnsignedInteger(0)),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::DurabilityMode;
    use crate::RedDBOptions;

    fn open(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_durability_mode(DurabilityMode::Strict),
        )
        .expect("runtime")
    }

    #[test]
    fn a_semicolon_ends_a_statement_only_between_tokens() {
        assert_eq!(
            split_statements(
                "INSERT INTO t (a) VALUES ('a;b'); -- one; two'\n UPDATE t SET \"x;y\" = 'it''s';;"
            ),
            [
                "INSERT INTO t (a) VALUES ('a;b')",
                "-- one; two'\n UPDATE t SET \"x;y\" = 'it''s'"
            ]
        );
        assert_eq!(split_statements("a; 'open; b"), ["a", "'open", "b"]);
        assert!(split_statements(" ; -- nothing").is_empty());
    }

    /// Texts with `;` or a quote broke the statement, and `2.0` became `2`
    /// (B-649).
    #[test]
    fn a_migration_keeps_its_text() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let run = |sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .result
                .records
        };
        run("CREATE TABLE notes (id INT, note TEXT, half FLOAT)");
        run(
            "CREATE MIGRATION seed AS INSERT INTO notes (id, note) VALUES (5, 'a;b'), \
             (6, 'it''s'); UPDATE notes SET half = id / 2.0",
        );
        run("APPLY MIGRATION seed");
        let rows = run("SELECT note, half FROM notes ORDER BY id");
        assert_eq!(rows[0].get("note"), Some(&Value::text("a;b")));
        assert_eq!(rows[0].get("half"), Some(&Value::Float(2.5)));
        assert_eq!(rows[1].get("note"), Some(&Value::text("it's")));
    }

    /// The message of a statement, or its error.
    fn message(runtime: &RedDBRuntime, sql: &str) -> String {
        match runtime.execute_query(sql) {
            Ok(done) => done
                .result
                .records
                .first()
                .and_then(|record| record.get("message"))
                .and_then(val_text)
                .unwrap_or_default()
                .to_string(),
            Err(error) => error.to_string(),
        }
    }

    fn expect(runtime: &RedDBRuntime, sql: &str, expected: &str) {
        let message = message(runtime, sql);
        assert!(message.contains(expected), "{sql}: {message}");
    }

    fn status(runtime: &RedDBRuntime, name: &str) -> String {
        let answer = runtime
            .execute_query(&format!("EXPLAIN MIGRATION {name}"))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let status = answer.result.records[0].get("status");
        status.and_then(val_text).expect("status").to_string()
    }

    fn balance(runtime: &RedDBRuntime) -> i64 {
        let answer = runtime
            .execute_query("SELECT n FROM accounts WHERE id = 1")
            .expect("balance");
        let balance = answer.result.records[0].get("n");
        balance.and_then(Value::as_integer).expect("n")
    }

    const PREPARE: [&str; 4] = [
        "CREATE TABLE accounts (id INTEGER, n INTEGER)",
        "INSERT INTO accounts (id, n) VALUES (1, 100)",
        "CREATE MIGRATION add_ten AS UPDATE accounts SET n = n + 10 WHERE id = 1",
        "APPLY MIGRATION add_ten",
    ];

    fn prepare(runtime: &RedDBRuntime) {
        for sql in PREPARE {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
    }

    /// The commands read migrations from memory only. After a checkpoint they
    /// didn't find them, so the same migration could be created and run again.
    #[test]
    fn b322_migrations_on_disk_are_found() {
        for restart in [false, true] {
            let directory = tempfile::tempdir().expect("fixture");
            let path = directory.path().join("migrations.rdb");
            let mut runtime = open(&path);
            prepare(&runtime);
            expect(
                &runtime,
                "CREATE MIGRATION second DEPENDS ON add_ten AS CREATE TABLE second (id INTEGER)",
                "registered",
            );
            runtime.checkpoint().expect("checkpoint");
            let store = runtime.db().store();
            for collection in [mc::MIGRATIONS, mc::MIGRATION_DEPS] {
                let manager = store.get_collection(collection).expect(collection);
                assert!(
                    manager.query_all(|_| true).is_empty(),
                    "the checkpoint must move the rows to disk for this test"
                );
            }
            drop(store);
            if restart {
                drop(runtime);
                runtime = open(&path);
            }

            assert_eq!(status(&runtime, "add_ten"), "applied");
            assert_eq!(status(&runtime, "second"), "pending");
            expect(
                &runtime,
                "CREATE MIGRATION add_ten AS UPDATE accounts SET n = n + 10 WHERE id = 1",
                "already exists",
            );
            expect(&runtime, "APPLY MIGRATION add_ten", "already applied");
            expect(
                &runtime,
                "CREATE MIGRATION third DEPENDS ON second AS CREATE TABLE third (id INTEGER)",
                "registered",
            );
            expect(&runtime, "APPLY MIGRATION third", "not yet applied");
            // `second` is on disk and `third` in memory.
            expect(
                &runtime,
                "APPLY MIGRATION *",
                "applied 2 migration(s): applied: second; applied: third",
            );
            assert_eq!(balance(&runtime), 110);
            runtime.checkpoint().expect("checkpoint");
            drop(runtime);
            let runtime = open(&path);
            for name in ["add_ten", "second", "third"] {
                assert_eq!(status(&runtime, name), "applied", "{name}");
            }
        }
    }

    /// Affected versions could store a name again while the applied one was on
    /// disk. Such a database must not run it a second time.
    #[test]
    fn b322_a_name_stored_twice_counts_as_applied() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        prepare(&runtime);
        let store = runtime.db().store();
        let (_, mut fields) = find_migration(&store, "add_ten")
            .expect("read")
            .expect("add_ten");
        fields.insert("status".to_string(), Value::text("pending"));
        insert_meta_row(&store, mc::MIGRATIONS, fields).expect("second row");
        expect(&runtime, "APPLY MIGRATION *", "no pending migrations");
        expect(&runtime, "APPLY MIGRATION add_ten", "already applied");
        assert_eq!(balance(&runtime), 110);
    }

    /// The child stops with `abort` right after the last answer. Nothing gets
    /// the chance to write to disk after that, as with a killed server.
    #[test]
    fn b322_migration_status_survives_a_crash() {
        const CHILD: &str = "REDDB_TEST_MIGRATION_CRASH_PATH";
        const MODE: &str = "REDDB_TEST_MIGRATION_CRASH_MODE";
        let open_as = |path: &std::path::Path, mode: &str| {
            let (durability, _) = DurabilityMode::parse_spec(mode).expect("mode");
            let mut options = RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_durability_mode(durability);
            options.wal_lanes = Some(4);
            RedDBRuntime::with_options(options).expect("runtime")
        };
        if let Some(path) = std::env::var_os(CHILD) {
            let mode = std::env::var(MODE).expect("mode");
            let runtime = open_as(std::path::Path::new(&path), &mode);
            prepare(&runtime);
            runtime
                .execute_query("CREATE MIGRATION add_thousand AS UPDATE accounts SET n = n + 1000")
                .expect("add_thousand");
            // The new status has to replace a pending record that is on disk.
            runtime.checkpoint().expect("checkpoint");
            expect(&runtime, "APPLY MIGRATION add_thousand", "applied");
            println!("answered");
            std::process::abort();
        }
        for mode in ["strict", "grouped", "async"] {
            let directory = tempfile::tempdir().expect("fixture");
            let path = directory.path().join("migrations.rdb");
            let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "--nocapture",
                    "runtime::impl_migrations::tests::b322_migration_status_survives_a_crash",
                ])
                .env(CHILD, &path)
                .env(MODE, mode)
                .output()
                .expect("child");
            assert!(
                String::from_utf8_lossy(&child.stdout).contains("answered"),
                "{mode}: {}",
                String::from_utf8_lossy(&child.stderr)
            );

            let runtime = open_as(&path, mode);
            for name in ["add_ten", "add_thousand"] {
                assert_eq!(status(&runtime, name), "applied", "{mode}: {name}");
            }
            expect(&runtime, "APPLY MIGRATION *", "no pending migrations");
            assert_eq!(balance(&runtime), 1110, "{mode}");
        }
    }

    fn rows(runtime: &RedDBRuntime) -> Vec<(i64, i64)> {
        let answer = runtime
            .execute_query("SELECT id, n FROM accounts ORDER BY id")
            .expect("accounts");
        let field = |record: &crate::storage::query::unified::UnifiedRecord, name: &str| {
            record.get(name).and_then(Value::as_integer).expect("value")
        };
        let records = &answer.result.records;
        records
            .iter()
            .map(|r| (field(r, "id"), field(r, "n")))
            .collect()
    }

    /// The rollback reverted the migration's commit, which also holds the rows
    /// that others wrote between two migrations.
    #[test]
    fn b347_rollback_migration_changes_nothing() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE accounts (id INTEGER, n INTEGER)",
            "ALTER TABLE accounts SET VERSIONED = true",
            "INSERT INTO accounts (id, n) VALUES (1, 100)",
            "CREATE MIGRATION add_ten AS UPDATE accounts SET n = n + 10 WHERE id = 1",
            "APPLY MIGRATION add_ten",
            "INSERT INTO accounts (id, n) VALUES (2, 500)",
            "CREATE MIGRATION add_one AS UPDATE accounts SET n = n + 1 WHERE id = 1",
            "APPLY MIGRATION add_one",
        ] {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }

        let error = runtime
            .execute_query("ROLLBACK MIGRATION add_one")
            .expect_err("a rollback must be refused")
            .to_string();
        assert!(error.contains("was not rolled back"), "{error}");
        assert_eq!(rows(&runtime), [(1, 111), (2, 500)]);
        assert_eq!(status(&runtime, "add_one"), "applied");
    }
}
