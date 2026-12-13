use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use super::execution_context::capture_current_snapshot;
use super::impl_core::{
    collections_referenced, current_auth_identity, current_connection_id, current_tenant,
    has_with_prefix, intent_lock_modes_for, peek_top_level_as_of_with_table,
    query_has_volatile_builtin, query_is_ask_statement, ConfigSnapshotGuard, CurrentSnapshotGuard,
    KvStoreGuard, SecretStoreGuard, SnapshotContext, TxLocalTenantGuard,
};
use super::{RedDBRuntime, RuntimeQueryResult, RuntimeResultCacheEntry};
use crate::api::{RedDBError, RedDBResult};
use crate::auth::Role;
use crate::storage::transaction::snapshot::{Snapshot, SnapshotRetentionGuard, Xid};
use reddb_rql::ast::QueryExpr;
use reddb_rql::modes::{detect_mode, parse_multi, QueryMode};

/// Coarse privilege classification for a statement, computed once at
/// frame-build time from the SQL text. Mirrors the three-role auth
/// model (`Role::Read < Role::Write < Role::Admin`) so the frame can
/// answer "can this identity run this statement?" without re-walking
/// the parsed `QueryExpr` at every call site.
///
/// `None` means the statement does not touch the privilege gate at
/// all (transaction control, SET, SHOW). Such statements must remain
/// runnable under any authenticated identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Privilege {
    /// Read-only data access (SELECT, EXPLAIN, SHOW). Satisfied by
    /// any role from `Role::Read` upward.
    Read,
    /// Mutation of user data or schema author DDL (INSERT, UPDATE,
    /// DELETE, CREATE/ALTER/DROP TABLE, CREATE MIGRATION). Requires
    /// at least `Role::Write`.
    Write,
    /// Authority statements — GRANT, REVOKE, ALTER USER, APPLY /
    /// ROLLBACK MIGRATION, IAM policy mutation. Requires `Role::Admin`.
    Admin,
    /// Statement does not consult the privilege gate (BEGIN, COMMIT,
    /// ROLLBACK, SET, SHOW with no data exposure). Always permitted
    /// for any authenticated identity.
    None,
}

impl Privilege {
    /// `true` iff `role` is sufficient to execute a statement carrying
    /// this required privilege. Encodes the standard `Read ⊆ Write ⊆
    /// Admin` containment used by the auth fallback path.
    pub(crate) fn is_satisfied_by(self, role: Role) -> bool {
        match self {
            Self::None => true,
            Self::Read => role.can_read(),
            Self::Write => role.can_write(),
            Self::Admin => role.can_admin(),
        }
    }
}

/// Coarse lock intent for a statement, computed once at frame-build
/// time. Maps onto the storage-layer's `LockMode` matrix downstream
/// but stays decoupled here so the runtime can answer "does this
/// statement need the lock manager at all?" without a `use storage::`
/// at every call site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockIntent {
    /// No collection-level lock needed (transaction control, SET,
    /// SHOW, EXPLAIN). The lock-acquisition path can short-circuit.
    None,
    /// Reader-style intent: SELECT, joins, graph / queue / search
    /// reads. Maps to `(IS, IS)` at the storage layer.
    Shared,
    /// Writer- or DDL-style intent: INSERT/UPDATE/DELETE (`(IX, IX)`)
    /// and CREATE/ALTER/DROP (`(IX, X)`). Both are surfaced as
    /// `Exclusive` at this granularity — call sites that need the
    /// finer distinction still consult `intent_lock_modes_for`.
    Exclusive,
}

/// Small, stable Interface that *represents* a read statement's
/// execution context. Every read caller that needs to know "under
/// what scope / identity / snapshot am I running, and is there an
/// AS OF floor in effect?" consults this trait — never the
/// underlying thread-locals or runtime fields directly.
///
/// The deletion test: removing this trait would force the four
/// concerns it exposes back into ad-hoc lookups at every read
/// callsite (`current_tenant()`, `current_auth_identity()`,
/// `capture_current_snapshot()`, AS OF re-parsing). The trait
/// concentrates them in one place so future changes (per-statement
/// logging, audit, scope policy) have a single seam to extend.
pub(crate) trait ReadFrame {
    /// Effective tenant scope for the statement after WITHIN /
    /// SET LOCAL TENANT / SET TENANT resolution. `None` means
    /// "no tenant bound" (RLS deny-default applies).
    fn effective_scope(&self) -> Option<&str>;

    /// Authenticated identity observed at frame-build time, if any.
    /// Returns `(username, role)` so callers can render audit lines
    /// or feed RLS policy lookups without re-reading thread-locals.
    fn identity(&self) -> Option<(&str, Role)>;

    /// Immutable credential principal behind the SQL identity projection.
    fn auth_principal(&self) -> Option<&crate::auth::UserId> {
        None
    }

    /// MVCC snapshot the statement reads against. For autocommit
    /// this is a fresh snapshot; inside an active transaction it
    /// is the txn's snapshot; under AS OF it is the resolved
    /// historical xid.
    fn snapshot(&self) -> &Snapshot;

    /// Complete visibility context, including the reader's savepoint writes.
    fn snapshot_context(&self, runtime: &RedDBRuntime) -> SnapshotContext {
        SnapshotContext {
            branch: None,
            snapshot: self.snapshot().clone(),
            manager: runtime.inner.transaction_state.snapshot_manager(),
            own_xids: HashSet::new(),
            requires_index_fallback: true,
            hidden_writers_only: false,
            serializable_reader: None,
        }
    }

    /// AS OF xid floor when AS OF was applied for this statement,
    /// `None` for live reads. Useful for downstream callers that
    /// want to gate behaviour on historical-read mode without
    /// re-parsing the query.
    fn as_of_floor(&self) -> Option<Xid>;

    /// Stable result-cache key for the statement (already mixes
    /// effective tenant + identity).
    fn cache_key(&self) -> &str;

    /// Whether the statement is safe to serve from / populate the
    /// result cache. Combines two underlying signals:
    ///
    ///   * the query does not call a volatile builtin (e.g. `NOW()`,
    ///     `RANDOM()`, `UUID()`), which would change between calls,
    ///   * the connection is not inside an active transaction with
    ///     uncommitted writes that other readers shouldn't observe.
    ///
    /// SELECT cache callsites (read + write) consult this method
    /// instead of re-deriving safety from globals or poking the
    /// frame's private fields. Removing it would force every cache
    /// callsite to re-run `query_has_volatile_builtin` plus
    /// `result_cache_safe(conn_id)` inline.
    fn should_cache_result(&self) -> bool;

    /// Coarse privilege class the statement requires, computed once
    /// at frame-build time from the SQL prefix. Read/write dispatch
    /// sites consult this instead of re-classifying the parsed
    /// `QueryExpr` inline at every callsite.
    ///
    /// Removing this method would force every privilege gate to
    /// recompute the (action, resource) classification from the
    /// parsed expression and re-check the role hierarchy inline.
    fn required_privilege(&self) -> Privilege;

    /// Coarse collection-level lock intent the statement implies.
    /// `None` lets the lock-acquisition path short-circuit without
    /// touching the lock manager.
    ///
    /// Removing this method would force the lock-acquisition path
    /// to always invoke `intent_lock_modes_for` (which itself walks
    /// the parsed expression) even for transaction-control / SET /
    /// SHOW statements that need no collection lock at all.
    fn lock_intent(&self) -> LockIntent;

    /// Set of collection ids the calling identity is allowed to
    /// observe under the active `(tenant, role)` scope. Computed once
    /// at frame-build time via the `AuthStore` visible-collections
    /// cache (see `auth::scope_cache`) and used by `AuthorizedSearch`
    /// to pre-filter SEARCH SIMILAR / SEARCH CONTEXT candidate sets
    /// before any similarity score is computed (issue #119).
    ///
    /// `None` means the frame was built without an auth store wired —
    /// embedded / single-tenant tests run that way. AI search call
    /// sites refuse to proceed with `None`, which is the deny-default
    /// the issue requires; pure SELECT paths fall back to the existing
    /// per-row RLS gate.
    fn visible_collections(&self) -> Option<&std::collections::HashSet<String>>;
}

/// Cheap first-word classification of a SQL statement, used at
/// frame-build time to derive `Privilege` + `LockIntent` without
/// re-parsing the query. Matches the keywords that the legacy
/// inline checks in `RedDBRuntime::check_query_privilege` and
/// `intent_lock_modes_for` already key on.
/// Whether [`statement_kind`] reads `query` as a mutating statement.
/// The Request seam uses it to keep its pre-write commit-policy check off
/// read paths.
pub(crate) fn statement_is_write(query: &str) -> bool {
    statement_kind(query) == "write"
}

fn statement_kind(query: &str) -> &'static str {
    let trimmed = query.trim_start();
    // Skip a leading line / block comment so the classifier doesn't
    // misread `/* ... */ SELECT ...` as an unknown statement.
    let trimmed = if let Some(rest) = trimmed.strip_prefix("--") {
        rest.split_once('\n')
            .map(|(_, r)| r)
            .unwrap_or("")
            .trim_start()
    } else {
        trimmed
    };
    let mut tokens = trimmed.split(|c: char| c.is_whitespace() || c == '(' || c == ';');
    let first = tokens.next().unwrap_or("");
    let second = tokens.next().unwrap_or("");
    let is_any = |s: &str, words: &[&str]| words.iter().any(|w| s.eq_ignore_ascii_case(w));
    if first.eq_ignore_ascii_case("KV") {
        return if is_any(second, &["GET", "LIST", "WATCH"]) {
            "read"
        } else {
            "write"
        };
    }
    if first.eq_ignore_ascii_case("VAULT") {
        return if is_any(
            second,
            &["GET", "REVEAL", "UNSEAL", "LIST", "WATCH", "HISTORY"],
        ) {
            "read"
        } else {
            "write"
        };
    }
    // ASCII-uppercase compare without allocating: SQL keywords are ASCII.
    let mut buf = [0u8; 16];
    let bytes = first.as_bytes();
    let n = bytes.len().min(buf.len());
    for i in 0..n {
        buf[i] = bytes[i].to_ascii_uppercase();
    }
    match &buf[..n] {
        b"SELECT" | b"WITH" | b"SHOW" | b"EXPLAIN" | b"DESCRIBE" | b"DESC" | b"RANK"
        | b"APPROX" | b"APPROXIMATE" | b"ZRANK" | b"ZRANGE" | b"LIST" | b"WATCH" | b"GET"
        | b"HISTORY" | b"REVEAL" | b"UNSEAL" => "read",
        b"INSERT" | b"UPDATE" | b"DELETE" | b"UPSERT" | b"MERGE" | b"COPY" | b"TRUNCATE" => "write",
        b"CREATE" | b"ALTER" | b"DROP" | b"PROMOTE" | b"REINDEX" | b"VACUUM" | b"ANALYZE" => "ddl",
        b"GRANT" | b"REVOKE" => "admin",
        b"BEGIN" | b"START" | b"COMMIT" | b"ROLLBACK" | b"SAVEPOINT" | b"RELEASE" | b"END"
        | b"SET" | b"RESET" | b"PREPARE" | b"EXECUTE" | b"DEALLOCATE" | b"USE" => "control",
        b"PUT" | b"INCR" | b"DECR" | b"ADD" | b"ROTATE" | b"PURGE" | b"INVALIDATE" => "write",
        b"SCRUB" => "uncached",
        _ => "unknown",
    }
}

fn statement_uses_result_cache(query: &str) -> bool {
    !matches!(
        statement_kind(query),
        "write" | "ddl" | "admin" | "control" | "uncached"
    ) && !super::red_schema::is_computed_stats_query(query)
}

/// Refuse a pre-parsed expression that carries a top-level `AS OF`.
///
/// `AS OF` is resolved from the statement text (`AsOfSpec` -> commit /
/// branch / tag / timestamp -> xid) and `TableQuery::as_of` is consumed
/// nowhere in the runtime or scan path. An expression-only frame
/// therefore cannot honour it, and installing a live snapshot for a
/// historical read would answer with current rows presented as history.
/// Fail loudly instead; callers that have the text (`execute_query`,
/// `execute_prepared_query`, `execute_query_with_params`) resolve it
/// correctly. Mirrors `peek_top_level_as_of_with_table`, which likewise
/// only recognises a top-level `AS OF`.
fn reject_unresolvable_as_of(expr: &QueryExpr) -> RedDBResult<()> {
    let QueryExpr::Table(table) = expr else {
        return Ok(());
    };
    if table.as_of.is_none() {
        return Ok(());
    }
    Err(RedDBError::InvalidOperation(
        "AS OF cannot be resolved from a pre-parsed expression — \
         execute the statement text (execute_query / execute_prepared_query / \
         execute_query_with_params) so the historical snapshot is resolved"
            .to_string(),
    ))
}

fn classify_privilege(query: &str) -> Privilege {
    match statement_kind(query) {
        "read" => Privilege::Read,
        "write" => Privilege::Write,
        // DDL is gated at `Role::Write` in the legacy fallback (see
        // `RedDBRuntime::check_query_privilege` for CreateTable et al.),
        // so it classifies as Write here. APPLY / ROLLBACK MIGRATION and
        // GRANT / REVOKE upgrade to Admin via finer checks at the call
        // site — the frame surfaces only the coarse class.
        "ddl" => Privilege::Write,
        "admin" => Privilege::Admin,
        _ => Privilege::None,
    }
}

fn classify_lock_intent(query: &str) -> LockIntent {
    match statement_kind(query) {
        "read" => LockIntent::Shared,
        "write" | "ddl" => LockIntent::Exclusive,
        _ => LockIntent::None,
    }
}

pub(super) struct StatementExecutionFrame {
    sql_time_ms: i64,
    branch: Option<Arc<reddb_engine::transaction::read::BranchReadView>>,
    tx_local_tenant: Option<Option<String>>,
    snapshot: Snapshot,
    snapshot_retention: RefCell<Option<SnapshotRetentionGuard>>,
    own_xids: HashSet<Xid>,
    serializable_reader: Option<Xid>,
    cache_key: String,
    cache_data_epoch: Option<u64>,
    cache_revision: u64,
    is_volatile_query: bool,
    has_volatile_plan: bool,
    cache_safe: bool,
    /// Effective tenant captured at frame-build time after WITHIN /
    /// SET LOCAL TENANT / SET TENANT resolution. Stored on the frame
    /// so the `ReadFrame` Interface can return a borrow without
    /// re-touching the thread-local stack.
    effective_scope: Option<String>,
    /// Auth identity captured at frame-build time. `None` for
    /// embedded / anonymous callers.
    identity: Option<(String, Role)>,
    auth_principal: Option<crate::auth::UserId>,
    /// `Some(xid)` when AS OF resolved to a historical xid; `None`
    /// for live reads.
    as_of_floor: Option<Xid>,
    /// True when the statement snapshot can require tuple versions that
    /// current secondary indexes no longer contain.
    requires_index_fallback: bool,
    hidden_writers_only: bool,
    /// Privilege class required by the statement, derived from the
    /// SQL text at frame-build time. Read/write dispatch sites
    /// consult this instead of re-classifying the parsed expression.
    required_privilege: Privilege,
    /// Collection-level lock intent the statement implies. The
    /// lock-acquisition path short-circuits when this is `None`.
    lock_intent: LockIntent,
    /// Set of collection ids the active `(tenant, role)` scope is
    /// allowed to observe. Computed at frame-build time via the
    /// `AuthStore` visibility cache and consumed by `AuthorizedSearch`
    /// to gate SEARCH SIMILAR / SEARCH CONTEXT candidate sets before
    /// scoring (issue #119). `None` when no auth store is wired
    /// (embedded test mode) — AI search refuses on `None`.
    visible_collections: Option<HashSet<String>>,
    /// Per-owner buffer arena for query-result row chunks (#885). Owned
    /// by the frame because the frame already owns the query lifecycle;
    /// lent to the row-streaming path (`execute_runtime_table_query_in`)
    /// so chunk buffers are reused across the statement's chunk-fetches
    /// instead of allocated fresh per chunk. Reclaimed when the frame
    /// drops at statement end — no `thread_local!` scratch, which would
    /// be unsound under tokio's work-stealing runtime.
    row_arena: Rc<RefCell<super::query_exec::RowBufferArena>>,
}

thread_local! {
    static SQL_TIME_MS: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
}

pub(crate) fn sql_transaction_timestamp_ms() -> i64 {
    SQL_TIME_MS
        .with(|time| time.get())
        .unwrap_or_else(reddb_engine::query::runtime::temporal::current_unix_ms)
}

struct SqlTimeGuard(Option<i64>);
impl Drop for SqlTimeGuard {
    fn drop(&mut self) {
        SQL_TIME_MS.with(|time| time.set(self.0));
    }
}

pub(super) struct StatementFrameGuards {
    _sql_time: SqlTimeGuard,
    _tx_local_guard: TxLocalTenantGuard,
    _config_snapshot_guard: ConfigSnapshotGuard,
    _secret_store_guard: SecretStoreGuard,
    _kv_store_guard: KvStoreGuard,
    _snapshot_guard: CurrentSnapshotGuard,
}

pub(super) struct PreparedStatement {
    pub(super) expr: QueryExpr,
    pub(super) mode: QueryMode,
}

/// What a `StatementExecutionFrame` is built from.
///
/// The frame derives the statement snapshot (including any `AS OF`
/// floor), the coarse privilege class, the lock intent, the volatility
/// flag, and the result-cache key from its input. Feeding it anything
/// other than the statement itself makes every one of those describe a
/// different statement than the one that runs, so the input is named
/// explicitly here rather than being "some string".
#[derive(Clone, Copy)]
pub(super) enum StatementIdentity<'a> {
    /// The statement's SQL text. All five derivations are exact.
    Text(&'a str),
    /// A direct runtime read that needs the text-derived snapshot, scope and
    /// privilege context but does not traverse result-cache read/write paths.
    UncachedText(&'a str),
    /// A pre-parsed expression with no accompanying text — the nested
    /// in-statement callers (CTE prelude, materialized-view refresh,
    /// inline graph TVF) hold an expression the outer statement already
    /// parsed.
    ///
    /// Text-derived facts are not guessed from a kind label: there is no
    /// stable cache key (a label would collide across every statement of
    /// the same kind), and the coarse privilege / lock short-circuits are
    /// left at `None` so the deep grant engine stays the gate. `AS OF` is
    /// rejected up front by `build` because it cannot be resolved without
    /// the text.
    Expr(&'a QueryExpr),
}

impl<'a> StatementIdentity<'a> {
    /// SQL text when the frame was built from text, `""` otherwise. Used
    /// for the text-derived classifications, all of which degrade to the
    /// deliberately inert `unknown` / `None` classes on the expr path.
    fn text(&self) -> &'a str {
        match self {
            Self::Text(query) | Self::UncachedText(query) => query,
            Self::Expr(_) => "",
        }
    }
}

// Activating the durable result cache can write WAL and validate the embedded
// artifact. A plain count that already has a resident projection can answer
// without that I/O. The ordinary statement frame still supplies auth and MVCC.
fn cold_cache_count(runtime: &RedDBRuntime, sql: &str) -> bool {
    let store = runtime.db().store();
    if store.config().embedded_wal_path.is_none()
        || store.result_cache_format_fenced()
        || !sql
            .as_bytes()
            .windows(5)
            .any(|w| w.eq_ignore_ascii_case(b"count"))
    {
        return false;
    }
    let Ok(parsed) = reddb_rql::parser::parse(sql) else {
        return false;
    };
    let QueryExpr::Table(table) = parsed.query else {
        return false;
    };
    parsed.with_clause.is_none()
        && super::query_exec::is_scalar_count_query(&table)
        && table.where_expr.is_none()
        && table.filter.is_none()
        && table.having_expr.is_none()
        && table.having.is_none()
        && table.as_of.is_none()
        && table.expand.is_none()
        && table.order_by.is_empty()
        && current_tenant().is_none()
        && !runtime.is_rls_enabled(&table.table)
        && store.try_resident_row_count(&table.table, None).is_some()
}

impl StatementExecutionFrame {
    pub(super) fn build(
        runtime: &RedDBRuntime,
        identity_source: StatementIdentity<'_>,
    ) -> RedDBResult<Self> {
        let query = identity_source.text();
        let uses_result_cache = matches!(identity_source, StatementIdentity::Text(query) if statement_uses_result_cache(query) && !cold_cache_count(runtime, query));
        let (cache_data_epoch, cache_revision) = match identity_source {
            StatementIdentity::Text(_) if uses_result_cache => runtime.result_cache_snapshot(),
            StatementIdentity::Text(_)
            | StatementIdentity::UncachedText(_)
            | StatementIdentity::Expr(_) => (None, 0),
        };
        if let StatementIdentity::Expr(expr) = identity_source {
            reject_unresolvable_as_of(expr)?;
        }
        let conn_id = current_connection_id();
        let tx_local_tenant = runtime.inner.transaction_state.local_tenant(conn_id);
        let tx_context = runtime.inner.transaction_state.context(conn_id);
        let mut own_xids = own_transaction_xids(tx_context.as_ref());
        let graph_insert_xid = runtime.graph_insert_xid();
        if let Some(xid) = graph_insert_xid {
            own_xids.insert(xid);
        }
        let serializable_reader = tx_context
            .as_ref()
            .filter(|ctx| {
                ctx.isolation == crate::storage::transaction::IsolationLevel::Serializable
            })
            .map(|ctx| ctx.xid);
        let (snapshot, as_of_floor, snapshot_retention, branch) = {
            let store = runtime.db().store();
            let uses_vcs = runtime.vcs_has_versioned_collections()?;
            let _publication = uses_vcs.then(|| store.vault_publication_lock.lock());
            let (snapshot, as_of_floor, retention) =
                runtime.statement_snapshot(query, identity_source)?;
            let as_of = peek_top_level_as_of_with_table(query).map(|(spec, _)| spec);
            let branch = if uses_vcs {
                runtime.vcs_branch_read_view(&snapshot, as_of.as_ref())?
            } else {
                None
            };
            (snapshot, as_of_floor, retention, branch)
        };
        if as_of_floor.is_some() {
            own_xids.clear();
        }
        // Reserved autocommit slots are in every snapshot's `in_progress` but
        // have written nothing: only a writer that may already have written
        // can leave the indexes behind this snapshot.
        let hidden_writers_only = !(as_of_floor.is_some()
            || tx_context.is_some()
            || graph_insert_xid.is_some()
            || branch.is_some())
            && runtime
                .snapshot_manager()
                .snapshot_hides_real_writers(&snapshot);
        let requires_index_fallback = as_of_floor.is_some()
            || tx_context.is_some()
            || graph_insert_xid.is_some()
            || branch.is_some()
            || hidden_writers_only;
        let has_volatile_plan = match identity_source {
            StatementIdentity::Text(_) | StatementIdentity::UncachedText(_) => {
                query_has_volatile_builtin(query) || query_is_ask_statement(query)
            }
            StatementIdentity::Expr(_) => true,
        };
        let (cache_key, is_volatile_query) = match identity_source {
            StatementIdentity::Text(_) if uses_result_cache => {
                (result_cache_key(query), has_volatile_plan)
            }
            // No text means no stable key, so the frame opts out of the
            // result cache on both sides: an empty key is never read from
            // or written to, and `is_volatile_query` is set so
            // `should_cache_result` refuses regardless of the key.
            StatementIdentity::Text(_)
            | StatementIdentity::UncachedText(_)
            | StatementIdentity::Expr(_) => (String::new(), true),
        };
        // Branch and tag references can move without changing the query text.
        // The result cache key does not include the resolved snapshot.
        let cache_safe = !super::execution_context::UncachedResults::active()
            && as_of_floor.is_none()
            && branch.is_none()
            && graph_insert_xid.is_none()
            && runtime.result_cache_safe(conn_id);
        // Capture identity + effective scope under the same
        // thread-local view that the cache key was built from, so
        // the Interface and the cache key agree on what "this
        // statement" means.
        let effective_scope = current_tenant();
        let identity = current_auth_identity();

        // Coarse classification of the statement, computed once from
        // the SQL prefix so downstream callers don't re-derive it
        // from the parsed `QueryExpr` at every privilege / lock site.
        // On the expr path `query` is empty, so both classify as the
        // inert `None` class: the coarse gate can only deny, never
        // allow (see `check_query_privilege`), so declining to
        // short-circuit leaves the deep grant engine as the gate.
        let required_privilege = classify_privilege(query);
        let lock_intent = classify_lock_intent(query);

        let visible_collections =
            runtime.resolve_visible_collections(effective_scope.as_deref(), identity.as_ref());

        Ok(Self {
            sql_time_ms: tx_context
                .as_ref()
                .map_or_else(sql_transaction_timestamp_ms, |txn| txn.started_unix_ms),
            branch,
            tx_local_tenant,
            snapshot,
            snapshot_retention: RefCell::new(Some(snapshot_retention)),
            own_xids,
            serializable_reader,
            cache_key,
            cache_data_epoch,
            cache_revision,
            is_volatile_query,
            has_volatile_plan,
            cache_safe,
            effective_scope,
            identity,
            auth_principal: super::execution_context::current_auth_principal(),
            as_of_floor,
            requires_index_fallback,
            hidden_writers_only,
            required_privilege,
            lock_intent,
            visible_collections,
            row_arena: Rc::new(RefCell::new(super::query_exec::RowBufferArena::new())),
        })
    }

    /// Lend the frame's per-owner row-buffer arena (#885) to the
    /// row-streaming path. Returns a cloned `Rc` handle; the frame remains
    /// the owner and the arena is reclaimed when the frame drops at
    /// statement end.
    pub(super) fn row_arena(&self) -> Rc<RefCell<super::query_exec::RowBufferArena>> {
        Rc::clone(&self.row_arena)
    }

    pub(super) fn install(&self, runtime: &RedDBRuntime) -> StatementFrameGuards {
        let auth_store = runtime.inner.auth_store.read().clone();
        StatementFrameGuards {
            _sql_time: SqlTimeGuard(SQL_TIME_MS.with(|time| time.replace(Some(self.sql_time_ms)))),
            _tx_local_guard: TxLocalTenantGuard::install(self.tx_local_tenant.clone()),
            _config_snapshot_guard: ConfigSnapshotGuard::install(
                runtime.inner.db.snapshot(),
                auth_store.clone(),
            ),
            _secret_store_guard: SecretStoreGuard::install(runtime),
            _kv_store_guard: KvStoreGuard::install(auth_store),
            _snapshot_guard: CurrentSnapshotGuard::install(<Self as ReadFrame>::snapshot_context(
                self, runtime,
            )),
        }
    }

    pub(super) fn cache_key(&self) -> &str {
        &self.cache_key
    }

    pub(super) fn can_read_result_cache(&self) -> bool {
        // Delegates to the `ReadFrame` Interface so the volatile +
        // active-tx safety decision lives in exactly one place.
        <Self as ReadFrame>::should_cache_result(self)
    }

    pub(super) fn should_write_result_cache(&self, result: &RuntimeQueryResult) -> bool {
        // Cache-safety (volatile builtin, active-tx writes) comes from
        // the Interface; the rest are write-side payload heuristics
        // (statement shape, result size) that aren't part of the
        // safety contract.
        <Self as ReadFrame>::should_cache_result(self)
            && result.statement_type == "select"
            && result.engine != "vault"
            && result.engine != "runtime-rank"
            // `QUEUE READ` is a stateful read: a delayed message
            // (issue #722) becomes deliverable over time without a
            // producer push to invalidate the cache, so a cached empty
            // result would hide it. Skip caching entirely.
            && result.statement != "queue_group_read"
            // SCRUB is a stateful read too: the background form advances
            // a pacing cursor per tick (a cached tick would replay the
            // summary and never advance), and even a full pass must
            // re-read the file to see new corruption. Never cache.
            && result.engine != "runtime-scrub"
            && result.result.pre_serialized_json.is_none()
            // Graph-analytics TVF output (issue #802) is deterministic and
            // expensive to recompute, so it is cached at any row count. The
            // ≤5-row heuristic only bounds payload size for ordinary SELECTs.
            && (is_graph_tvf_engine(result.engine) || result.result.records.len() <= 5)
    }

    pub(super) fn read_result_cache(&self, runtime: &RedDBRuntime) -> Option<RuntimeQueryResult> {
        if runtime.resource_limits().read_execution_limits_enabled() {
            return None;
        }
        if self.can_read_result_cache() {
            runtime
                .get_result_cache_entry(self.cache_key(), self.cache_data_epoch)
                .map(|mut result| {
                    if let Some(vector) = result.result.stats.vector.as_mut() {
                        vector.cache_hit = true;
                    }
                    result
                })
        } else {
            None
        }
    }

    pub(super) fn write_result_cache(
        &self,
        runtime: &RedDBRuntime,
        result: &RuntimeQueryResult,
        scopes: HashSet<String>,
    ) {
        self.write_result_cache_for_query(runtime, result, scopes, None);
    }

    pub(super) fn write_result_cache_for_query(
        &self,
        runtime: &RedDBRuntime,
        result: &RuntimeQueryResult,
        scopes: HashSet<String>,
        range: Option<crate::storage::unified::store::ResultCacheRange>,
    ) {
        if self.should_write_result_cache(result)
            && !scopes
                .iter()
                .any(|scope| runtime.db().collection_has_timed_visibility(scope))
        {
            runtime.put_result_cache_entry(
                self.cache_key(),
                RuntimeResultCacheEntry {
                    result: result.clone(),
                    cached_at: std::time::Instant::now(),
                    scopes,
                    range,
                    data_epoch: self.cache_data_epoch.unwrap_or(0),
                },
                self.cache_data_epoch,
                self.cache_revision,
            );
        }
    }

    pub(super) fn prepare_cte(&self, query: &str) -> RedDBResult<Option<QueryExpr>> {
        // Detected via cheap prefix check so non-CTE queries skip the
        // full parse here. CTE-bearing queries bypass the plan cache
        // and result cache (rare workload — perf optimization is a
        // follow-up). Inlining substitutes every CTE reference with
        // its body as a subquery in FROM, after which the existing
        // subquery-in-FROM machinery handles execution. Recursive CTEs
        // retain a source that the executor materializes in this snapshot.
        if !has_with_prefix(query) {
            return Ok(None);
        }
        let parsed =
            reddb_rql::parser::parse(query).map_err(|err| RedDBError::Query(err.to_string()))?;
        if parsed.with_clause.is_some() {
            let rewritten = crate::storage::query::executors::inline_ctes(parsed)
                .map_err(|err| RedDBError::Query(err.to_string()))?;
            return Ok(Some(rewritten));
        }
        // No WITH after parse (the prefix matched something else like
        // `WITHIN` that already routed elsewhere) — fall through to
        // the normal path with the original query.
        Ok(None)
    }

    pub(super) fn prepare_statement(
        &self,
        runtime: &RedDBRuntime,
        query: &str,
    ) -> RedDBResult<PreparedStatement> {
        let mode = detect_mode(query);
        if matches!(mode, QueryMode::Unknown) {
            return Err(RedDBError::Query("unable to detect query mode".to_string()));
        }

        // ── Plan cache: reuse only exact-query ASTs ──
        //
        // Plan cache applies to SELECT, UPDATE, DELETE, and single-row INSERT
        // statements whose shape can be normalized + rebound across varying
        // literals. Multi-row bulk INSERTs (> 2 KiB) bypass the plan cache so
        // large VALUES payloads don't churn the LRU or burn normalization time.
        let first_word = query
            .trim_start()
            .split_ascii_whitespace()
            .next()
            .unwrap_or("");
        let is_bulk_insert = first_word.eq_ignore_ascii_case("INSERT") && query.len() > 2048;
        // #1370 — volatile queries ($config / $secret resolve mutable runtime
        // state at execution time) must bypass the plan cache too. A cached
        // optimized plan drops the live `$config` resolution, so a later
        // `SET CONFIG` would be ignored and the query would serve a stale value.
        // Re-parse fresh every time so the resolver runs against current state.
        let bypass_plan_cache = is_bulk_insert || self.has_volatile_plan;

        // Fused normalize+extract: one byte-scan produces both the
        // cache_key AND the literal bindings. Saves a second Lexer
        // pass over the query text on every cache hit — dominant
        // cost on tight UPDATE loops that hit the same shape
        // thousands of times with varying literals.
        let (cache_key, prescan_binds) = if bypass_plan_cache {
            (String::new(), Vec::new())
        } else {
            let (shape, binds) =
                crate::storage::query::planner::cache_key::normalize_and_extract(query);
            // A comparison can fold unary minus into its literal, while an
            // arithmetic expression can retain the operator in its AST. The
            // lexical binds contain only the magnitude. Cache the parsed SQL
            // by exact text when an operator minus survives normalization.
            if shape.contains('-') {
                (query.to_owned(), Vec::new())
            } else {
                (shape, binds)
            }
        };

        let expr = if bypass_plan_cache {
            // Bypass plan cache for INSERT — shape varies per query.
            parse_multi(query).map_err(|err| RedDBError::Query(err.to_string()))?
        } else {
            // ── Hot path: read lock only (no writer serialization on cache hits) ──
            //
            // peek() is a non-mutating probe: no LRU promotion, no touch().
            // This lets concurrent readers proceed without blocking each other.
            // On hit we bind literals if needed and return immediately.
            // Only on miss do we drop to a write lock to parse + insert.
            let hit = {
                let plan_cache = runtime.inner.query_cache.read();
                plan_cache.peek(&cache_key).map(|cached| {
                    let exact =
                        cached.parameter_count == 0 && cached.exact_query.as_deref() == Some(query);
                    (cached.parameter_count, cached.plan.optimized.clone(), exact)
                })
            };

            if let Some((count, optimized, exact)) = hit {
                let bound = if count == 0 {
                    exact.then_some(optimized)
                } else {
                    crate::storage::query::planner::shape::bind_parameterized_query(
                        &optimized,
                        &prescan_binds,
                        count,
                    )
                };
                // Never execute stale literals or unbound placeholders.
                match bound {
                    Some(expr) => expr,
                    None => parse_multi(query).map_err(|err| RedDBError::Query(err.to_string()))?,
                }
            } else {
                // Cache miss — parse, parameterize, store.
                let parsed =
                    parse_multi(query).map_err(|err| RedDBError::Query(err.to_string()))?;
                // A JSON object or array is one AST literal, but the lexical scan
                // binds its contents individually. Even matching counts are unsafe.
                let compound_insert = matches!(&parsed, QueryExpr::Insert(insert)
                    if insert.values.iter().flatten().any(|value|
                        matches!(value, reddb_types::Value::Json(_) | reddb_types::Value::Array(_))));
                let (cached_expr, parameter_count) = if prescan_binds.is_empty() || compound_insert
                {
                    (parsed.clone(), 0)
                } else if let Some(prepared) =
                    crate::storage::query::planner::shape::parameterize_query_expr(&parsed)
                {
                    (prepared.shape, prepared.parameter_count)
                } else {
                    (parsed.clone(), 0)
                };
                {
                    let mut pc = runtime.inner.query_cache.write();
                    let plan = crate::storage::query::planner::QueryPlan::new(
                        parsed.clone(),
                        cached_expr,
                        Default::default(),
                    );
                    pc.insert(
                        cache_key.clone(),
                        crate::storage::query::planner::CachedPlan::new(plan)
                            .with_shape_key(cache_key)
                            .with_exact_query(query.to_string())
                            .with_parameter_count(parameter_count),
                    );
                }
                parsed
            }
        };

        // Phase 5 PG parity: substitute any registered view name that
        // appears in the expression with its stored body. Runs after
        // parse and before dispatch so the SQL entrypoint gets the
        // same view resolution `execute_query_expr` already does.
        let expr = runtime.rewrite_view_refs(expr);

        Ok(PreparedStatement { expr, mode })
    }

    pub(super) fn check_query_privilege(
        &self,
        runtime: &RedDBRuntime,
        expr: &QueryExpr,
    ) -> RedDBResult<()> {
        // Frame-level coarse gate. We consult `required_privilege()`
        // (computed once at frame-build) against the captured identity
        // before the deep grant engine walks the parsed expression.
        // The coarse gate cannot ALLOW anything the grant engine would
        // deny — it only short-circuits the obvious "Role::Read tries
        // INSERT" case so a downstream caller never has to redo this
        // check inline. `Privilege::None` (transaction control / SET /
        // SHOW) flows through unchanged; the grant engine treats those
        // as bypass too.
        if let Some((username, role)) = <Self as ReadFrame>::identity(self) {
            let needed = <Self as ReadFrame>::required_privilege(self);
            if !needed.is_satisfied_by(role) {
                // Issue #205 — when the deep grant engine *also*
                // denies, we treat this as an ordinary permission
                // failure. But when an Admin-only statement reaches
                // this gate without an auth_store wired (so the deep
                // engine can't double-check), the coarse rejection is
                // the only line of defence — emit an OperatorEvent so
                // the operator notices an Admin-class statement was
                // attempted with insufficient role.
                if matches!(needed, Privilege::Admin) && runtime.inner.auth_store.read().is_none() {
                    crate::telemetry::operator_event::OperatorEvent::AuthBypass {
                        principal: username.to_string(),
                        resource: format!("statement requiring {needed:?}"),
                        detail: format!(
                            "auth_store not wired; coarse gate is sole defence (role={role:?})"
                        ),
                    }
                    .emit_global();
                }
                return Err(RedDBError::Query(format!(
                    "permission denied: principal=`{username}` role=`{role:?}` lacks {needed:?} privilege"
                )));
            }
        }
        runtime
            .check_query_privilege(expr)
            .map_err(|err| RedDBError::Query(format!("permission denied: {err}")))
    }

    pub(super) fn prepare_dispatch(
        &self,
        runtime: &RedDBRuntime,
        expr: &QueryExpr,
    ) -> RedDBResult<Option<crate::runtime::locking::LockerGuard>> {
        runtime.validate_model_operations_before_auth(expr)?;
        self.check_query_privilege(runtime, expr)?;
        self.release_snapshot_for_maintenance(expr);
        self.acquire_intent_locks(runtime, expr)
    }

    pub(super) fn release_snapshot_for_maintenance(&self, expr: &QueryExpr) {
        if matches!(
            expr,
            QueryExpr::MaintenanceCommand(reddb_rql::ast::MaintenanceCommand::Vacuum { .. })
        ) {
            // VACUUM inspects physical versions rather than reading its own
            // statement snapshot. Its temporary pin would otherwise inhibit
            // reclamation, especially with unused reserved autocommit xids.
            // Outer/nested reader frames keep their independent pins.
            self.snapshot_retention.borrow_mut().take();
        }
    }

    pub(super) fn acquire_intent_locks(
        &self,
        runtime: &RedDBRuntime,
        expr: &QueryExpr,
    ) -> RedDBResult<Option<crate::runtime::locking::LockerGuard>> {
        use crate::runtime::lock_manager::LockMode;
        use crate::runtime::locking::{LockerGuard, Resource};

        if !runtime.config_bool("concurrency.locking.enabled", true) {
            return Ok(None);
        }
        // Frame-level short-circuit: if the statement carries no lock
        // intent (transaction control, SET, SHOW), skip the lock
        // manager entirely instead of letting `intent_lock_modes_for`
        // walk the parsed expression to reach the same conclusion.
        if matches!(<Self as ReadFrame>::lock_intent(self), LockIntent::None) {
            return Ok(None);
        }
        let Some((global_mode, coll_mode)) = intent_lock_modes_for(expr) else {
            return Ok(None);
        };
        let needs_catalog_exclusive = coll_mode == LockMode::Exclusive
            || matches!(expr, QueryExpr::CreateIndex(q) if q.concurrently);
        if !needs_catalog_exclusive
            && matches!(
                global_mode,
                LockMode::IntentShared | LockMode::IntentExclusive
            )
            && matches!(
                coll_mode,
                LockMode::IntentShared | LockMode::IntentExclusive
            )
        {
            if let Some(guard) = LockerGuard::try_fast_intent(runtime.inner.lock_manager.clone(), 2)
            {
                return Ok(Some(guard));
            }
        }
        // A failed acquire (timeout, deadlock) used to be discarded and the
        // statement ran unlocked (#2376). Fail it instead; the client retries.
        let acquire = |guard: &mut LockerGuard, resource: Resource, mode: LockMode| {
            guard.acquire(resource.clone(), mode).map_err(|err| {
                RedDBError::Query(format!(
                    "could not acquire {mode:?} lock on {resource:?}: {err}; retry the statement"
                ))
            })
        };
        let mut guard = LockerGuard::new(runtime.inner.lock_manager.clone());
        acquire(&mut guard, Resource::Global, global_mode)?;
        // DDL takes X on its own collection, but every DDL also rewrites
        // shared catalog state the collection lock does not cover: the
        // system collections, the physical metadata and a full-store
        // `persist()`. Serialise all DDL on the catalog (#2376).
        if needs_catalog_exclusive {
            acquire(&mut guard, Resource::Catalog, LockMode::Exclusive)?;
        }
        for collection in collections_referenced(expr) {
            acquire(&mut guard, Resource::Collection(collection), coll_mode)?;
        }
        Ok(Some(guard))
    }
}

impl ReadFrame for StatementExecutionFrame {
    fn snapshot_context(&self, runtime: &RedDBRuntime) -> SnapshotContext {
        SnapshotContext {
            branch: self.branch.clone(),
            snapshot: self.snapshot.clone(),
            manager: runtime.inner.transaction_state.snapshot_manager(),
            own_xids: self.own_xids.clone(),
            requires_index_fallback: self.requires_index_fallback,
            hidden_writers_only: self.hidden_writers_only,
            serializable_reader: self.serializable_reader,
        }
    }

    fn effective_scope(&self) -> Option<&str> {
        self.effective_scope.as_deref()
    }

    fn identity(&self) -> Option<(&str, Role)> {
        self.identity.as_ref().map(|(u, r)| (u.as_str(), *r))
    }
    fn auth_principal(&self) -> Option<&crate::auth::UserId> {
        self.auth_principal.as_ref()
    }

    fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    fn as_of_floor(&self) -> Option<Xid> {
        self.as_of_floor
    }

    fn cache_key(&self) -> &str {
        &self.cache_key
    }

    fn should_cache_result(&self) -> bool {
        !self.is_volatile_query && self.cache_safe
    }

    fn required_privilege(&self) -> Privilege {
        self.required_privilege
    }

    fn lock_intent(&self) -> LockIntent {
        self.lock_intent
    }

    fn visible_collections(&self) -> Option<&HashSet<String>> {
        self.visible_collections.as_ref()
    }
}

/// Lightweight `ReadFrame` carrier used by AI command entry points
/// (`SEARCH SIMILAR`, `SEARCH CONTEXT`, `ASK`).
///
/// Issue #119 calls this struct `EffectiveScope`. It bundles the
/// `(tenant, structured principal, identity projection, role,
/// visible_collections, snapshot)` tuple so
/// every AI runtime entry can pass *one* value to `AuthorizedSearch`
/// instead of re-reading thread-locals at every call site.
///
/// Built via `RedDBRuntime::ai_scope()` which sources tenant + identity
/// from the per-statement thread-locals (identical to how
/// `StatementExecutionFrame::build` derives them) and resolves
/// `visible_collections` via the `AuthStore` cache.
pub struct EffectiveScope {
    pub(crate) captured_snapshot: Option<SnapshotContext>,
    pub(crate) tenant: Option<String>,
    pub(crate) identity: Option<(String, Role)>,
    pub(crate) auth_principal: Option<crate::auth::UserId>,
    pub(crate) snapshot: Snapshot,
    pub(crate) visible_collections: Option<HashSet<String>>,
}

impl EffectiveScope {
    /// Capability check used by the AI runtime (`runtime/ai/ner.rs`)
    /// to gate LLM-backed NER calls behind `ai:ner:read`.
    ///
    /// Placeholder for now: always returns `false`. The auth engine's
    /// capability matrix is future work; until it lands, every routed
    /// LLM-NER call denies at the gate and `extract_tokens_routed`'s
    /// heuristic fallback fires (see `ask_pipeline::extract_tokens_routed`).
    /// Documented in code so the wire-up is a one-line change once
    /// the auth engine learns capabilities.
    pub fn has_capability(&self, _capability: &str) -> bool {
        false
    }
}

impl ReadFrame for EffectiveScope {
    fn snapshot_context(&self, runtime: &RedDBRuntime) -> SnapshotContext {
        self.captured_snapshot
            .clone()
            .unwrap_or_else(|| SnapshotContext {
                branch: None,
                snapshot: self.snapshot.clone(),
                manager: runtime.inner.transaction_state.snapshot_manager(),
                own_xids: HashSet::new(),
                requires_index_fallback: true,
                hidden_writers_only: false,
                serializable_reader: None,
            })
    }

    fn effective_scope(&self) -> Option<&str> {
        self.tenant.as_deref()
    }
    fn identity(&self) -> Option<(&str, Role)> {
        self.identity.as_ref().map(|(u, r)| (u.as_str(), *r))
    }
    fn auth_principal(&self) -> Option<&crate::auth::UserId> {
        self.auth_principal.as_ref()
    }
    fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }
    fn as_of_floor(&self) -> Option<Xid> {
        None
    }
    fn cache_key(&self) -> &str {
        ""
    }
    fn should_cache_result(&self) -> bool {
        false
    }
    fn required_privilege(&self) -> Privilege {
        Privilege::Read
    }
    fn lock_intent(&self) -> LockIntent {
        LockIntent::Shared
    }
    fn visible_collections(&self) -> Option<&HashSet<String>> {
        self.visible_collections.as_ref()
    }
}

fn own_transaction_xids(
    ctx: Option<&crate::storage::transaction::snapshot::TxnContext>,
) -> HashSet<Xid> {
    let mut set = HashSet::new();
    if let Some(ctx) = ctx {
        set.insert(ctx.xid);
        for (_, sub) in &ctx.savepoints {
            set.insert(*sub);
        }
        for sub in &ctx.released_sub_xids {
            set.insert(*sub);
        }
    }
    set
}

impl RedDBRuntime {
    fn resolve_visible_collections(
        &self,
        tenant: Option<&str>,
        identity: Option<&(String, Role)>,
    ) -> Option<HashSet<String>> {
        match (self.inner.auth_store.read().clone(), identity) {
            (Some(store), Some((principal, role))) => Some(scope_visible_collections(
                &self.inner.db.snapshot(),
                &store,
                tenant,
                *role,
                principal,
            )),
            _ => None,
        }
    }

    /// Build the AI command `EffectiveScope` from the current
    /// statement thread-locals + auth store.
    pub(crate) fn ai_scope(&self) -> EffectiveScope {
        let tenant = super::impl_core::current_tenant();
        let identity = super::impl_core::current_auth_identity();
        let auth_principal = super::execution_context::current_auth_principal();
        let captured_snapshot = super::execution_context::capture_current_snapshot();
        let snapshot = captured_snapshot.as_ref().map_or_else(
            || self.current_snapshot(),
            |context| context.snapshot.clone(),
        );
        let visible_collections =
            self.resolve_visible_collections(tenant.as_deref(), identity.as_ref());
        EffectiveScope {
            captured_snapshot,
            tenant,
            identity,
            auth_principal,
            snapshot,
            visible_collections,
        }
    }
}

/// Test fixtures for callers that need to drive `ReadFrame` without
/// booting a runtime. Lives behind `cfg(test)` and `pub(crate)` so it
/// only leaks across module boundaries inside the crate.
#[cfg(test)]
pub(crate) mod test_support {
    use super::{LockIntent, Privilege, ReadFrame};
    use crate::auth::Role;
    use crate::storage::transaction::snapshot::{Snapshot, Xid};
    use std::collections::HashSet;

    /// A `ReadFrame` impl with hand-set fields. Used by
    /// `authorized_search` tests to assert the deny-default and
    /// scope-trim behaviour without going through frame construction.
    pub(crate) struct FakeReadFrame {
        pub tenant: Option<String>,
        pub identity: Option<(String, Role)>,
        pub snapshot: Snapshot,
        pub visible: Option<HashSet<String>>,
    }

    impl FakeReadFrame {
        pub(crate) fn without_scope() -> Self {
            Self {
                tenant: None,
                identity: None,
                snapshot: Snapshot {
                    xid: 0,
                    in_progress: HashSet::new(),
                },
                visible: None,
            }
        }

        pub(crate) fn with_visible(visible: HashSet<String>) -> Self {
            Self {
                tenant: Some("acme".to_string()),
                identity: Some(("alice".to_string(), Role::Read)),
                snapshot: Snapshot {
                    xid: 0,
                    in_progress: HashSet::new(),
                },
                visible: Some(visible),
            }
        }
    }

    impl ReadFrame for FakeReadFrame {
        fn effective_scope(&self) -> Option<&str> {
            self.tenant.as_deref()
        }
        fn identity(&self) -> Option<(&str, Role)> {
            self.identity.as_ref().map(|(u, r)| (u.as_str(), *r))
        }
        fn snapshot(&self) -> &Snapshot {
            &self.snapshot
        }
        fn as_of_floor(&self) -> Option<Xid> {
            None
        }
        fn cache_key(&self) -> &str {
            ""
        }
        fn should_cache_result(&self) -> bool {
            false
        }
        fn required_privilege(&self) -> Privilege {
            Privilege::Read
        }
        fn lock_intent(&self) -> LockIntent {
            LockIntent::Shared
        }
        fn visible_collections(&self) -> Option<&HashSet<String>> {
            self.visible.as_ref()
        }
    }
}

impl RedDBRuntime {
    /// Resolve the snapshot for the current statement, returning
    /// the snapshot itself and (when AS OF is in effect) the
    /// resolved xid floor. The floor is the same xid carried inside
    /// `Snapshot.xid` for AS OF reads — exposing it separately lets
    /// the `ReadFrame` Interface tell "live read" from "historical
    /// read" without inferring from `in_progress.is_empty()`.
    ///
    /// A live read nested inside an already-installed frame inherits that
    /// frame's snapshot instead of minting a fresh one — but only when it
    /// is genuinely *part of* that statement, which is exactly what
    /// [`StatementIdentity::Expr`] means. A CTE prelude, a
    /// materialized-view refresh, or an inline graph TVF is one statement
    /// and must observe one snapshot; re-minting under autocommit / Read
    /// Committed takes a new high-water mark, so the nodes and edges of a
    /// single graph TVF could otherwise be materialized under two
    /// different snapshots.
    ///
    /// A nested `Text` statement is a different thing entirely: a driver
    /// loop issuing statement after statement through `execute_query`.
    /// Those are sequential autocommit statements and each must see its
    /// predecessors' commits. Inheriting there froze the loop's view —
    /// `apply_batched` (`impl_migrations.rs`) drives `APPLY MIGRATION …
    /// BATCH N ROWS` by re-running the body with `LIMIT N` until fewer
    /// than `N` rows are affected, so a frozen snapshot re-selected the
    /// same rows forever and the migration never converged. Twenty-five
    /// rows at `BATCH 7` should finish in four iterations; it hung
    /// unbounded instead.
    ///
    /// `AS OF` still wins over both — it names its own snapshot explicitly.
    fn statement_snapshot(
        &self,
        query: &str,
        identity: StatementIdentity<'_>,
    ) -> RedDBResult<(Snapshot, Option<Xid>, SnapshotRetentionGuard)> {
        if let Some((spec, table)) = peek_top_level_as_of_with_table(query) {
            if let Some(table) = table {
                if !table.starts_with("red_")
                    && !table.starts_with("red.")
                    && !self.vcs_is_versioned(&table)?
                {
                    return Err(RedDBError::InvalidConfig(format!(
                        "AS OF requires a versioned collection — \
                         `{table}` has not opted in. \
                         Call vcs.set_versioned(\"{table}\", true) first."
                    )));
                }
            }
            let snapshot = self.vcs_resolve_snapshot(spec)?;
            let xid = snapshot.xid;
            let (snapshot, retention) = self.snapshot_manager().retain_snapshot(snapshot);
            return Ok((snapshot, Some(xid), retention));
        }
        let (snapshot, retention) = match (identity, capture_current_snapshot()) {
            (StatementIdentity::Expr(_), Some(outer)) => {
                self.snapshot_manager().retain_snapshot(outer.snapshot)
            }
            _ => self
                .inner
                .transaction_state
                .retained_current_snapshot(current_connection_id()),
        };
        Ok((snapshot, None, retention))
    }

    pub(super) fn result_cache_safe(&self, conn_id: u64) -> bool {
        let has_unsafe_xids = self
            .inner
            .transaction_state
            .snapshot_manager()
            .has_cache_unsafe_active_xids();
        let in_own_tx = self.inner.transaction_state.in_transaction(conn_id);
        !has_unsafe_xids && !in_own_tx
    }
}

/// Whether a result's `engine` tag is one of the graph-analytics TVF
/// executors (issue #802). Graph-collection (`louvain(g)`) and inline
/// (`louvain(nodes => …, edges => …)`) forms both produce deterministic
/// algorithm output that is cached regardless of row count.
fn is_graph_tvf_engine(engine: &str) -> bool {
    matches!(engine, "runtime-graph-tvf" | "runtime-graph-tvf-inline")
}

fn result_cache_key(query: &str) -> String {
    let tenant = current_tenant().unwrap_or_default();
    let auth = current_auth_identity()
        .map(|(user, role)| format!("{}|{:?}", user, role))
        .unwrap_or_default();
    if tenant.is_empty() && auth.is_empty() {
        query.to_string()
    } else {
        format!("{query}\u{001e}{tenant}\u{001e}{auth}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::impl_core::{
        clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
        set_current_tenant,
    };
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::runtime::RedDBRuntime;

    fn fresh_runtime() -> RedDBRuntime {
        reset_thread_locals();
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
    }

    fn reset_thread_locals() {
        clear_current_tenant();
        clear_current_auth_identity();
    }

    fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
        rt.execute_query(sql).expect(sql)
    }

    fn exec_conn(rt: &RedDBRuntime, conn: u64, sql: &str) -> RuntimeQueryResult {
        set_current_connection_id(conn);
        let res = rt.execute_query(sql);
        clear_current_connection_id();
        res.expect(sql)
    }

    #[test]
    fn repeated_document_inserts_keep_the_whole_literal() {
        let rt = fresh_runtime();
        for target in ["docs DOCUMENT", "docs"] {
            for body in [r#"{"score":10}"#, r#"{"score":20}"#, "[10]", "[20]"] {
                let sql = format!("INSERT INTO {target} VALUES ({body})");
                let frame =
                    StatementExecutionFrame::build(&rt, StatementIdentity::Text(&sql)).unwrap();
                let prepared = frame.prepare_statement(&rt, &sql).unwrap();
                let QueryExpr::Insert(actual) = prepared.expr else {
                    panic!("expected insert")
                };
                let QueryExpr::Insert(expected) = parse_multi(&sql).unwrap() else {
                    panic!("expected insert")
                };
                assert!(!expected.values.is_empty());
                assert_eq!(actual.values, expected.values, "{sql}");
            }
        }
    }

    fn parse_table_query(sql: &str) -> reddb_rql::ast::TableQuery {
        match parse_multi(sql).expect(sql) {
            QueryExpr::Table(q) => q,
            _ => panic!("expected table query for {sql}"),
        }
    }

    fn indexed_scan_records(
        rt: &RedDBRuntime,
        frame: &StatementExecutionFrame,
        sql: &str,
    ) -> Vec<crate::storage::query::UnifiedRecord> {
        let query = parse_table_query(sql);
        let _guards = frame.install(rt);
        super::super::query_exec::table::execute_runtime_canonical_table_query_indexed(
            &rt.db(),
            &query,
            Some(rt.index_store_ref()),
        )
        .expect("read captured snapshot")
    }

    fn dml_targets_for(
        rt: &RedDBRuntime,
        frame: &StatementExecutionFrame,
        table: &str,
        select_sql: &str,
    ) -> Vec<crate::storage::EntityId> {
        let query = parse_table_query(select_sql);
        let filter = reddb_rql::sql_lowering::effective_table_filter(&query).expect("filter");
        let _guards = frame.install(rt);
        super::super::dml_target_scan::DmlTargetScan::new(rt, table, Some(&filter), None)
            .find_target_ids()
            .expect("find DML targets")
    }

    #[derive(Clone, Copy)]
    enum HeldFrame {
        Ordinary,
        Nested,
        Historical,
    }

    #[test]
    fn held_frames_retain_versions_across_vacuum() {
        for (delete, kind) in [
            (false, HeldFrame::Ordinary),
            (true, HeldFrame::Ordinary),
            (false, HeldFrame::Nested),
            (true, HeldFrame::Historical),
        ] {
            clear_current_connection_id();
            let rt = fresh_runtime();
            exec_conn(&rt, 1, "CREATE TABLE frame_rows (id TEXT, n INTEGER)");
            exec_conn(&rt, 1, "INSERT INTO frame_rows (id, n) VALUES ('row', 1)");
            let historical_xid = rt.current_snapshot().xid;
            if matches!(kind, HeldFrame::Historical) {
                rt.vcs_set_versioned("frame_rows", true)
                    .expect("enable historical reads");
            }
            exec_conn(&rt, 2, "BEGIN");
            let query = if matches!(kind, HeldFrame::Historical) {
                format!("SELECT id, n FROM frame_rows AS OF SNAPSHOT {historical_xid}")
            } else {
                "SELECT id, n FROM frame_rows".to_string()
            };
            let frame = StatementExecutionFrame::build(&rt, StatementIdentity::Text(&query))
                .expect("frame captures its snapshot");
            let frame = if matches!(kind, HeldFrame::Nested) {
                let guards = frame.install(&rt);
                let expr = QueryExpr::Table(reddb_rql::ast::TableQuery::new("frame_rows"));
                let nested = StatementExecutionFrame::build(&rt, StatementIdentity::Expr(&expr))
                    .expect("nested frame inherits the protected snapshot");
                drop((guards, frame));
                nested
            } else {
                frame
            };
            exec_conn(
                &rt,
                2,
                if delete {
                    "DELETE FROM frame_rows WHERE id = 'row'"
                } else {
                    "UPDATE frame_rows SET n = 2 WHERE id = 'row'"
                },
            );
            exec_conn(&rt, 2, "COMMIT");
            exec_conn(&rt, 1, "VACUUM frame_rows");
            {
                let _guards = frame.install(&rt);
                let records =
                    super::super::record_search::scan_runtime_table_source_records_limited(
                        &rt.db(),
                        "frame_rows",
                        None,
                    )
                    .expect("captured frame scan succeeds after vacuum");
                assert_eq!(
                    records.len(),
                    1,
                    "vacuum reclaimed an active frame's visible row"
                );
                assert_eq!(records[0].get("n").expect("n").to_string(), "1");
            }
            drop(frame);
            exec_conn(&rt, 1, "VACUUM frame_rows");
            let physical = rt
                .db()
                .store()
                .get_collection("frame_rows")
                .expect("fixture collection")
                .query_all(|_| true)
                .len();
            assert_eq!(
                physical,
                usize::from(!delete),
                "completed frame leaked its retention pin"
            );
            clear_current_connection_id();
        }
    }

    #[test]
    fn autocommit_select_takes_live_snapshot_and_survives_index_publication() {
        let rt = fresh_runtime();
        let frame = StatementExecutionFrame::build(&rt, StatementIdentity::Text("SELECT 1"))
            .expect("frame builds for SELECT 1");
        let f: &dyn ReadFrame = &frame;
        assert!(f.as_of_floor().is_none(), "live read has no AS OF floor");
        assert_eq!(f.snapshot().xid, rt.snapshot_manager().peek_next_xid() - 1);
        assert!(!f.snapshot().sees(rt.snapshot_manager().peek_next_xid(), 0));

        // Hash index update after snapshot capture
        exec(
            &rt,
            "CREATE TABLE frame_index_race (id INT PRIMARY KEY, status TEXT)",
        );
        exec(
            &rt,
            "INSERT INTO frame_index_race (id, status) VALUES (1, 'old'), (2, 'old')",
        );
        exec(
            &rt,
            "CREATE INDEX frame_status_hash ON frame_index_race (status) USING HASH",
        );
        let sql = "SELECT id FROM frame_index_race WHERE status = 'old'";
        let frame =
            StatementExecutionFrame::build(&rt, StatementIdentity::Text(sql)).expect("capture");
        exec(
            &rt,
            "UPDATE frame_index_race SET status = 'new' WHERE id = 1",
        );
        let mut ids: Vec<_> = indexed_scan_records(&rt, &frame, sql)
            .iter()
            .map(|r| r.get("id").expect("id").to_string())
            .collect();
        ids.sort();
        assert_eq!(
            ids,
            ["1", "2"],
            "current index omitted a visible historical row"
        );

        // Range index update + delete after snapshot capture
        exec(
            &rt,
            "CREATE TABLE frame_range_race (id INT PRIMARY KEY, score INT)",
        );
        exec(
            &rt,
            "INSERT INTO frame_range_race (id, score) VALUES (1, 10), (2, 20)",
        );
        exec(
            &rt,
            "CREATE INDEX frame_score_range ON frame_range_race (score)",
        );
        let rsql = "SELECT id FROM frame_range_race WHERE score >= 10 AND score <= 20 ORDER BY id";
        let frame =
            StatementExecutionFrame::build(&rt, StatementIdentity::Text(rsql)).expect("capture");
        exec(&rt, "UPDATE frame_range_race SET score = 99 WHERE id = 1");
        exec(&rt, "DELETE FROM frame_range_race WHERE id = 2");
        let ids: Vec<_> = indexed_scan_records(&rt, &frame, rsql)
            .iter()
            .map(|r| r.get("id").expect("id").to_string())
            .collect();
        assert_eq!(ids, ["1", "2"]);
    }

    #[test]
    fn dml_target_scan_preserves_snapshot_and_respects_function_budget() {
        use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
        use std::sync::{mpsc, Mutex};
        use std::time::Duration;

        // Post-capture index update still finds both rows
        let rt = fresh_runtime();
        exec(
            &rt,
            "CREATE TABLE frame_dml_race (id INT PRIMARY KEY, status TEXT)",
        );
        exec(
            &rt,
            "INSERT INTO frame_dml_race (id, status) VALUES (1, 'old'), (2, 'old')",
        );
        exec(
            &rt,
            "CREATE INDEX frame_dml_status ON frame_dml_race (status) USING HASH",
        );
        let frame = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("DELETE FROM frame_dml_race WHERE status = 'old'"),
        )
        .expect("capture DML snapshot");
        exec(&rt, "UPDATE frame_dml_race SET status = 'new' WHERE id = 1");
        assert_eq!(
            dml_targets_for(
                &rt,
                &frame,
                "frame_dml_race",
                "SELECT id FROM frame_dml_race WHERE status = 'old'"
            )
            .len(),
            2,
            "DML target scan must discover both snapshot-visible rows"
        );

        // Stored function budget skips indexed retry
        let rt = fresh_runtime();
        exec(&rt, "CREATE TABLE dml_budget_guard (id INT, status TEXT)");
        exec(
            &rt,
            "INSERT INTO dml_budget_guard (id, status) VALUES (1, 'old')",
        );
        exec(
            &rt,
            "CREATE INDEX dml_budget_status ON dml_budget_guard (status) USING HASH",
        );
        let frame = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("DELETE FROM dml_budget_guard WHERE status = 'old'"),
        )
        .expect("capture snapshot");
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&calls);
        *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
            if collection == "dml_budget_guard"
                && phase == super::super::index_store::MutationTestPhase::DmlIndexLookupStarted
            {
                observed.fetch_add(1, Ordering::SeqCst);
            }
        }));
        {
            let _budget =
                super::super::function_budget::Scope::enter(1_000, 10_000).expect("budget");
            assert_eq!(
                dml_targets_for(
                    &rt,
                    &frame,
                    "dml_budget_guard",
                    "SELECT id FROM dml_budget_guard WHERE status = 'old'"
                )
                .len(),
                1
            );
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "bounded stored functions must not retry indexed discovery"
        );
        *rt.index_store_ref().mutation_hook.lock() = None;

        // Racing publication during target selection still sees both rows
        let rt = fresh_runtime();
        exec(
            &rt,
            "CREATE TABLE dml_lookup_race (id INT PRIMARY KEY, status TEXT)",
        );
        exec(
            &rt,
            "INSERT INTO dml_lookup_race (id, status) VALUES (1, 'old'), (2, 'old')",
        );
        exec(
            &rt,
            "CREATE INDEX dml_lookup_status ON dml_lookup_race (status) USING HASH",
        );
        let frame = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("DELETE FROM dml_lookup_race WHERE status = 'old'"),
        )
        .expect("capture snapshot");
        let (started_tx, started_rx) = mpsc::channel();
        let (published_tx, published_rx) = mpsc::channel();
        let published_rx = Mutex::new(published_rx);
        let first = AtomicBool::new(true);
        *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
            if collection == "dml_lookup_race"
                && phase == super::super::index_store::MutationTestPhase::DmlTargetSelectionStarted
                && first.swap(false, Ordering::SeqCst)
            {
                started_tx.send(()).expect("notify writer");
                published_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .expect("writer published");
            }
        }));
        std::thread::scope(|scope| {
            let writer_rt = &rt;
            let writer = scope.spawn(move || {
                started_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("lookup started");
                exec(
                    writer_rt,
                    "UPDATE dml_lookup_race SET status = 'new' WHERE id = 1",
                );
                published_tx.send(()).expect("release lookup");
            });
            let limits = super::super::resource_limits::ResourceLimits {
                max_query_duration: Some(Duration::from_secs(30)),
                ..Default::default()
            };
            let slots = AtomicU64::new(0);
            let _budget =
                super::super::query_budget::Scope::enter(&limits, &slots).expect("deadline scope");
            let ids = dml_targets_for(
                &rt,
                &frame,
                "dml_lookup_race",
                "SELECT id FROM dml_lookup_race WHERE status = 'old'",
            );
            writer.join().expect("writer thread");
            assert_eq!(
                ids.len(),
                2,
                "racing publication must not omit a snapshot-visible row"
            );
        });
        *rt.index_store_ref().mutation_hook.lock() = None;
    }

    #[test]
    fn replica_replay_preserves_snapshots_across_insert_update_and_delete() {
        use crate::replication::cdc::{change_record_from_entity, ChangeOperation};
        use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
        let source = fresh_runtime();
        let replica = fresh_runtime();
        for rt in [&source, &replica] {
            exec(rt, "CREATE TABLE replica_snapshot (id INT, status TEXT)");
        }
        exec(
            &replica,
            "CREATE INDEX replica_snapshot_status ON replica_snapshot (status) USING HASH",
        );
        let sql = "SELECT id FROM replica_snapshot WHERE status = 'old'";
        let capture = |q: &str| {
            StatementExecutionFrame::build(&replica, StatementIdentity::Text(q)).expect("capture")
        };
        let empty = capture(sql);
        exec(
            &source,
            "INSERT INTO replica_snapshot (id, status) VALUES (1, 'old')",
        );
        let applier = LogicalChangeApplier::new(0);
        let replay = |lsn, op| {
            let entity = source
                .db()
                .store()
                .get_collection("replica_snapshot")
                .unwrap()
                .query_all(|e| e.xmax == 0)
                .pop()
                .unwrap();
            applier
                .apply(
                    &replica.db(),
                    &change_record_from_entity(
                        lsn,
                        1,
                        op,
                        "replica_snapshot",
                        "table",
                        &entity,
                        12,
                        None,
                    ),
                    ApplyMode::Replica,
                )
                .expect("replay");
        };
        replay(1, ChangeOperation::Insert);
        assert_eq!(
            indexed_scan_records(&replica, &empty, sql).len(),
            0,
            "replay must not backdate insert"
        );
        let inserted = capture(sql);
        exec(
            &source,
            "UPDATE replica_snapshot SET status = 'new' WHERE id = 1",
        );
        replay(2, ChangeOperation::Update);
        assert_eq!(
            indexed_scan_records(&replica, &inserted, sql).len(),
            1,
            "old version remains visible"
        );
        assert_eq!(
            indexed_scan_records(&replica, &capture(sql), sql).len(),
            0,
            "fresh snapshot uses updated index"
        );
        let all_sql = "SELECT id FROM replica_snapshot";
        let before_delete = capture(all_sql);
        replay(3, ChangeOperation::Delete);
        assert_eq!(
            indexed_scan_records(&replica, &before_delete, all_sql).len(),
            1
        );
        assert_eq!(exec(&replica, all_sql).result.records.len(), 0);
    }

    #[test]
    fn autocommit_index_reads_keep_old_rows_while_another_transaction_is_open() {
        let rt = fresh_runtime();
        exec_conn(
            &rt,
            1,
            "CREATE TABLE active_writer_rows (id INT, status TEXT)",
        );
        exec_conn(
            &rt,
            1,
            "INSERT INTO active_writer_rows (id, status) VALUES (1, 'old')",
        );
        exec_conn(
            &rt,
            1,
            "CREATE INDEX active_writer_status ON active_writer_rows (status) USING HASH",
        );
        exec_conn(&rt, 2, "BEGIN");
        exec_conn(
            &rt,
            2,
            "UPDATE active_writer_rows SET status = 'new' WHERE id = 1",
        );
        assert_eq!(
            exec_conn(
                &rt,
                1,
                "SELECT id FROM active_writer_rows WHERE status = 'old'"
            )
            .result
            .records
            .len(),
            1
        );
        assert_eq!(
            exec_conn(
                &rt,
                1,
                "SELECT id FROM active_writer_rows WHERE status = 'new'"
            )
            .result
            .records
            .len(),
            0
        );
        exec_conn(&rt, 2, "ROLLBACK");
        assert_eq!(
            exec_conn(
                &rt,
                1,
                "SELECT id FROM active_writer_rows WHERE status = 'old'"
            )
            .result
            .records
            .len(),
            1
        );
    }

    #[test]
    fn frame_captures_identity_scope_and_routes_result_cache_with_volatility() {
        // Scope + identity captured and folded into cache key
        let rt = fresh_runtime();
        set_current_tenant("acme".into());
        set_current_auth_identity("alice".into(), Role::Write);
        let frame = StatementExecutionFrame::build(&rt, StatementIdentity::Text("SELECT 1"))
            .expect("frame");
        let f: &dyn ReadFrame = &frame;
        assert_eq!(f.effective_scope(), Some("acme"));
        assert_eq!(f.identity(), Some(("alice", Role::Write)));
        assert!(f.cache_key().contains("acme") && f.cache_key().contains("alice"));

        // SELECT populates scoped cache key
        set_current_auth_identity("alice".into(), Role::Read);
        assert_eq!(exec(&rt, "SELECT 1").statement_type, "select");
        {
            let cache = rt.inner.result_blob_entries.read();
            assert!(cache
                .0
                .keys()
                .any(|k| k.contains("acme") && k.contains("alice")));
        }

        // Plain SELECT populates blob backend after promotion
        let rt = fresh_runtime();
        assert_eq!(exec(&rt, "SELECT 1").statement_type, "select");
        let key = result_cache_key("SELECT 1");
        rt.inner.result_blob_entries.write().5 = Some(std::time::Instant::now());
        rt.promote_volatile_result_cache_entry();
        assert!(rt
            .inner
            .result_blob_cache
            .get("runtime.result_cache", &key)
            .is_some());
        assert!(rt.inner.result_blob_entries.read().0.contains_key(&key));

        // Volatile SELECT is kept out of both map and blob cache
        let vq = "SELECT pg_advisory_unlock(1)";
        let vframe =
            StatementExecutionFrame::build(&rt, StatementIdentity::Text(vq)).expect("frame");
        assert!(!ReadFrame::should_cache_result(&vframe));
        let _ = exec(&rt, vq);
        let vkey = result_cache_key(vq);
        assert!(!rt.inner.result_blob_entries.read().0.contains_key(&vkey));
        assert!(rt
            .inner
            .result_blob_cache
            .get("runtime.result_cache", &vkey)
            .is_none());

        // Expr frame opts out of result cache
        let expr = QueryExpr::Table(reddb_rql::ast::TableQuery::new("t"));
        let eframe = StatementExecutionFrame::build(&rt, StatementIdentity::Expr(&expr))
            .expect("expr frame");
        assert!(eframe.cache_key().is_empty() && !eframe.can_read_result_cache());
        reset_thread_locals();
    }

    #[test]
    fn as_of_frame_enforces_versioning_records_floor_and_rejects_expr() {
        let rt = fresh_runtime();

        // Non-versioned user collection rejected
        let err = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("SELECT * FROM not_versioned AS OF COMMIT 'deadbeef'"),
        )
        .err()
        .expect("non-versioned AS OF rejected");
        assert!(
            err.to_string()
                .contains("AS OF requires a versioned collection"),
            "got: {err}"
        );

        // red.* collection allowed and records xid floor
        let frame = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("SELECT * FROM red.vcs.commits AS OF SNAPSHOT 1"),
        )
        .expect("AS OF SNAPSHOT 1 resolves");
        let f: &dyn ReadFrame = &frame;
        assert_eq!(f.as_of_floor(), Some(1));
        assert_eq!(f.snapshot().xid, 1);
        assert!(f.snapshot().in_progress.is_empty());

        // Pre-parsed expr with AS OF refused loudly
        let mut table = reddb_rql::ast::TableQuery::new("red.vcs.commits");
        table.as_of = Some(reddb_rql::ast::AsOfClause::Snapshot(1));
        let expr = QueryExpr::Table(table);
        let err = StatementExecutionFrame::build(&rt, StatementIdentity::Expr(&expr))
            .err()
            .expect("expr AS OF refused");
        assert!(
            err.to_string()
                .contains("AS OF cannot be resolved from a pre-parsed expression"),
            "got: {err}"
        );
    }

    #[test]
    fn frame_classifies_privilege_lock_intent_and_enforces_gates() {
        let rt = fresh_runtime();
        let cases = [
            ("SELECT 1", Privilege::Read, LockIntent::Shared),
            ("LIST KV settings", Privilege::Read, LockIntent::Shared),
            (
                "KV GET settings.feature",
                Privilege::Read,
                LockIntent::Shared,
            ),
            ("VAULT LIST secrets", Privilege::Read, LockIntent::Shared),
            (
                "INSERT INTO t (id) VALUES (1)",
                Privilege::Write,
                LockIntent::Exclusive,
            ),
            (
                "KV PUT settings.feature = 'on'",
                Privilege::Write,
                LockIntent::Exclusive,
            ),
            (
                "VAULT PUT secrets.api = 'x'",
                Privilege::Write,
                LockIntent::Exclusive,
            ),
            (
                "UPDATE t SET x = 1 WHERE id = 1",
                Privilege::Write,
                LockIntent::Exclusive,
            ),
            (
                "DELETE FROM t WHERE id = 1",
                Privilege::Write,
                LockIntent::Exclusive,
            ),
            (
                "CREATE TABLE foo (id INT)",
                Privilege::Write,
                LockIntent::Exclusive,
            ),
            ("BEGIN", Privilege::None, LockIntent::None),
            ("COMMIT", Privilege::None, LockIntent::None),
            ("SET timezone = 'UTC'", Privilege::None, LockIntent::None),
        ];
        for (q, want_priv, want_lock) in cases {
            let frame = StatementExecutionFrame::build(&rt, StatementIdentity::Text(q))
                .unwrap_or_else(|e| panic!("frame builds for {q:?}: {e}"));
            let f: &dyn ReadFrame = &frame;
            assert_eq!(f.required_privilege(), want_priv, "privilege for {q:?}");
            assert_eq!(f.lock_intent(), want_lock, "lock intent for {q:?}");
        }

        // Control statement short-circuits intent locks
        let begin_frame =
            StatementExecutionFrame::build(&rt, StatementIdentity::Text("BEGIN")).expect("BEGIN");
        let expr = QueryExpr::Table(reddb_rql::ast::TableQuery::new("t"));
        assert!(begin_frame
            .acquire_intent_locks(&rt, &expr)
            .expect("no lock")
            .is_none());

        // Role::Read denied for INSERT via frame's coarse privilege gate
        set_current_auth_identity("alice".into(), Role::Read);
        let ins_frame = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("INSERT INTO t (id) VALUES (1)"),
        )
        .expect("INSERT frame");
        let f: &dyn ReadFrame = &ins_frame;
        assert_eq!(f.required_privilege(), Privilege::Write);
        assert!(!f
            .required_privilege()
            .is_satisfied_by(f.identity().expect("id").1));
        let msg = ins_frame
            .check_query_privilege(&rt, &expr)
            .expect_err("denied")
            .to_string();
        assert!(
            msg.contains("permission denied") && msg.contains("Write"),
            "got: {msg}"
        );
        reset_thread_locals();
    }

    #[test]
    fn large_select_through_frame_arena_returns_all_rows_in_order() {
        let rt = fresh_runtime();
        exec(&rt, "CREATE TABLE big (id INT)");
        const N: usize = 2_500;
        for start in (0..N).step_by(250) {
            let values = (start..(start + 250).min(N))
                .map(|i| format!("({i})"))
                .collect::<Vec<_>>()
                .join(", ");
            exec(&rt, &format!("INSERT INTO big (id) VALUES {values}"));
        }
        let result = exec(&rt, "SELECT id FROM big ORDER BY id");
        assert_eq!(result.statement_type, "select");
        assert_eq!(result.result.records.len(), N);
        for (i, record) in result.result.records.iter().enumerate() {
            assert_eq!(
                record.get("id"),
                Some(&reddb_types::Value::Integer(i as i64))
            );
        }
    }

    #[test]
    fn parameterized_transport_adapters_delegate_binding_to_runtime() {
        let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        for relative in [
            "src/server/handlers_query.rs",
            "src/rpc_stdio.rs",
            "src/wire/redwire/session.rs",
            "src/wire/postgres/server.rs",
            "src/grpc.rs",
        ] {
            let path = manifest_dir.join(relative);
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            assert!(
                text.contains("QueryRequestExecutor"),
                "{relative} should delegate via QueryRequestExecutor"
            );
            assert!(
                !text.contains("user_params::bind"),
                "{relative} must not bind SQL params in adapter"
            );
        }
        let seam = std::fs::read_to_string(manifest_dir.join("src/runtime/query_request.rs"))
            .expect("read src/runtime/query_request.rs");
        assert!(seam.contains("execute_query_with_params"));
    }

    #[test]
    fn nested_expr_inherits_outer_snapshot_while_nested_text_mints_fresh() {
        let rt = fresh_runtime();
        exec(&rt, "CREATE TABLE nested_snap (id INT)");
        let outer = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("SELECT * FROM nested_snap"),
        )
        .expect("outer frame");
        let _outer_guards = outer.install(&rt);
        exec(&rt, "INSERT INTO nested_snap (id) VALUES (1)");

        let expr = QueryExpr::Table(reddb_rql::ast::TableQuery::new("nested_snap"));
        let nested_expr = StatementExecutionFrame::build(&rt, StatementIdentity::Expr(&expr))
            .expect("nested expr frame");
        assert_eq!(
            ReadFrame::snapshot(&nested_expr).xid,
            ReadFrame::snapshot(&outer).xid
        );

        let nested_text = StatementExecutionFrame::build(
            &rt,
            StatementIdentity::Text("SELECT * FROM nested_snap"),
        )
        .expect("nested text frame");
        assert_ne!(
            ReadFrame::snapshot(&nested_text).xid,
            ReadFrame::snapshot(&outer).xid
        );
    }
}

/// The collections a principal may read for AI and search scopes. The grant
/// engine decides per collection; system collections (`red`, `red.*`, the
/// retired `red_config`) are then removed for a non-admin, after the shared
/// per-principal cache, by the same rule as sensitive config redaction.
fn scope_visible_collections(
    db: &crate::storage::RedDB,
    store: &crate::auth::store::AuthStore,
    tenant: Option<&str>,
    role: crate::auth::Role,
    principal: &str,
) -> std::collections::HashSet<String> {
    let collections = db.store().list_collections();
    let mut visible = store.visible_collections_for_scope(tenant, role, principal, &collections);
    if !role.can_admin() {
        visible.retain(|name| !super::impl_ddl::is_system_schema_name(name));
    }
    visible
}
