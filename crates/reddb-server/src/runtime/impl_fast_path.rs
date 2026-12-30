//! Fast-path entity lookup, compiled indexed point lookup, plan-cache invalidation, and DDL epoch.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 9/10, issue #1630).
//! Houses the string-pattern `try_fast_entity_lookup`, the compiled
//! `try_fast_param_indexed_lookup` / `try_fast_literal_indexed_lookup`,
//! `invalidate_plan_cache`, the monotonic `ddl_epoch` reader, and
//! `clear_table_planner_stats`.
use super::execution_context::{
    current_auth_identity, current_tenant, entity_visible_under_current_snapshot,
};
use super::impl_core::has_scope_override_active;
use super::insert_table_lock::{InsertTableLock, TableLockReason};
use super::mvcc::current_connection_id;
use super::*;
use reddb_engine::query::records::{projected_row_schema, projected_table_row};
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, Projection, QueryExpr, TableSource,
};
use reddb_rql::sql_lowering::{effective_table_filter, effective_table_projections};
use reddb_types::{DataType, Value};

const FAST_POINT_LOOKUP_CACHE_MAX: usize = 512;
const FAST_IN_LITERAL_MAX: usize = 256;
const FAST_RANGE_LIMIT_MAX_WINDOW: usize = 4096;
const FAST_DOC_MAX_ROOTS: usize = 16;

#[derive(Clone)]
pub(super) struct FastPointLookupCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastPointLookupPlan>>,
}

#[derive(Clone)]
pub(super) struct FastRangeLimitCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastRangeLimitPlan>>,
}

#[derive(Clone)]
pub(super) struct FastParamInsertCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastParamInsertPlan>>,
}

enum FastInsertCell {
    Param(usize),
    Literal(Value),
}

pub(crate) struct SinglePkStripePlan {
    pub(crate) col_slot: usize,
    pub(crate) rule: reddb_engine::catalog::enforcement::UniquenessRule,
    pub(crate) pk_hash_pocket: String,
}

pub(crate) enum ClusterFastKey {
    TableValue {
        table: String,
        value: Value,
        is_write: bool,
    },
    KvKey {
        collection: String,
        key: String,
        is_write: bool,
    },
}

pub(crate) struct FastParamUpdateCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastParamUpdatePlan>>,
}

#[derive(Clone)]
enum FastUpdateRhs {
    Param(usize),
    Literal(Value),
    /// `<col> + <delta>` or `<col> - <delta>` (covers `balance = balance + 1`
    /// and `balance = balance + $1` without AST evaluation or HashMap cloning).
    ColAddDelta {
        col_slot: usize,
        delta_param: Option<usize>,
        delta_lit: i64,
        subtract: bool,
    },
}

struct FastUpdateAssignment {
    col_slot: usize,
    col_type: Option<DataType>,
    nullable: bool,
    rhs: FastUpdateRhs,
}

pub(crate) struct FastParamUpdatePlan {
    table: String,
    ddl_epoch: u64,
    pk_col_idx: usize,
    pk_col_type: Option<DataType>,
    pk_param_idx: usize,
    expected_param_count: usize,
    assignments: Vec<FastUpdateAssignment>,
    expected_row_schema: Arc<Vec<String>>,
    manager: Arc<crate::storage::SegmentManager>,
    schema_epoch: u64,
    pk_index_name: String,
    pk_hash_index: Arc<crate::storage::unified::hash_index::ShardedHashIndex>,
    pk_hash_index_gen: u64,
    /// Single-column non-unique `Hash`/`BTree` secondary indexes whose columns
    /// are strictly untouched by `assignments` (`B-35c`), so physical version
    /// ID replacement stays on the fast path instead of falling back to generic
    /// UPDATE whenever a table carries e.g. `idx_accounts_tenant`.
    unmodified_secondary_cols: Vec<(String, usize)>,
    /// The statement as it was parsed, for the rights of its caller.
    statement: QueryExpr,
}

impl FastParamUpdatePlan {
    /// Whether nobody has replaced version `id` since it was read. `cold` is
    /// what `try_get_cold_with_metadata` gave for it, if it came from disk.
    /// Ask under the publication lock: nobody else replaces a version then. If
    /// another writer was first, the full executor reports the conflict.
    ///
    /// A row from disk has a copy in memory as soon as anybody marks it. The
    /// file itself, and with it the revision, stays the same.
    fn is_still_current(
        &self,
        id: crate::storage::unified::EntityId,
        cold: &Option<(Option<crate::storage::Metadata>, u64)>,
    ) -> bool {
        match cold {
            Some((_, revision)) => {
                self.manager.get_with(id, |_| ()).is_none()
                    && self.manager.is_cold_unchanged(id, *revision)
            }
            None => self.manager.get_with(id, |old| old.xmax == 0) == Some(true),
        }
    }
}

/// `INSERT INTO <table> (<columns>) VALUES (...)` and no other clause than
/// `RETURNING`.
fn is_plain_row_insert(insert: &reddb_rql::ast::InsertQuery) -> bool {
    insert.entity_type == reddb_rql::ast::InsertEntityType::Row
        && insert.source.is_none()
        && insert.on_conflict.is_none()
        && insert.auto_embed.is_none()
        && insert.ttl_ms.is_none()
        && insert.expires_at_ms.is_none()
        && insert.with_metadata.is_empty()
        && !insert.columns.is_empty()
        && !insert.value_exprs.is_empty()
        && insert
            .value_exprs
            .iter()
            .all(|row| row.len() == insert.columns.len())
        && !super::red_schema::is_virtual_table(&insert.table)
        && !super::is_system_schema_name(&insert.table)
        && !insert
            .columns
            .iter()
            .any(|column| super::impl_dml::resolve_sql_ttl_metadata_key(column).is_some())
}

pub(crate) struct FastParamInsertPlan {
    pub(crate) runtime_id: u64,
    pub(crate) table: String,
    pub(crate) table_arc: Arc<str>,
    pub(crate) ddl_epoch: u64,
    /// The columns that the statement names, in its order.
    pub(crate) given_columns: Arc<Vec<String>>,
    /// The columns that a row stores: those and the ones with a default, in the
    /// order of the table. The same `Arc` if the statement names them like this.
    pub(crate) column_names: Arc<Vec<String>>,
    /// Flattened `(row_count * given_columns.len())` cell bindings so both
    /// single-row (`row_count == 1`) and multi-row parameterized batches
    /// (`VALUES ($1,$2), ($3,$4), ...`) skip per-statement RQL lexing/parsing.
    row_count: usize,
    cells: Vec<FastInsertCell>,
    expected_param_count: usize,
    pub(crate) suppress_events: bool,
    pub(crate) single_pk_stripe: Option<SinglePkStripePlan>,
    /// Why the table is locked, if it is.
    pub(crate) table_lock: TableLockReason,
    pub(crate) indexed_schema: Vec<String>,
    pub(crate) indexed_slots: Vec<usize>,
    pub(crate) has_cached_indexed_slots: bool,
    /// The statement as it was parsed, for the rights of its caller.
    /// `None` when they were checked before the plan was made.
    statement: Option<QueryExpr>,
}

enum RangeAccessPlan {
    CompositeBTree {
        columns: [String; 2],
        descending: bool,
    },
    EqHashTopK {
        hash_index_name: Arc<str>,
        descending: bool,
    },
}

#[derive(Clone, Copy)]
enum FastTableOutColumn {
    RowCol(usize),
    Rid,
}

pub(super) struct FastRangeLimitPlan {
    table: String,
    access: RangeAccessPlan,
    eq_col_idx: usize,
    eq_col_type: Option<DataType>,
    eq_param_idx: usize,
    range_col_idx: usize,
    range_col_type: Option<DataType>,
    lo_param_idx: usize,
    hi_param_idx: usize,
    /// Optional secondary tie-breaker `(col_idx, ascending)` for e.g.
    /// `ORDER BY score DESC, id ASC`.
    tie_break: Option<(usize, bool)>,
    out_columns: Vec<String>,
    out_schema: Arc<Vec<Arc<str>>>,
    out_has_rid_column: bool,
    out_col_indices: Vec<FastTableOutColumn>,
    expected_row_schema: Arc<Vec<String>>,
    projects_all: bool,
    limit: usize,
    offset: usize,
}

#[derive(Clone, Copy)]
enum FastDocFallback {
    None,
    LogicalId,
    CreatedAt,
    UpdatedAt,
    Collection,
    Kind,
    Null,
}

#[derive(Clone)]
enum FastDocFieldSpec {
    LogicalId,
    TopLevel {
        root_slot: usize,
        fallback: FastDocFallback,
    },
    NestedPath {
        literal_slot: Option<usize>,
        root_slot: usize,
        tail: Vec<String>,
    },
}

enum FastPointLookupSource {
    Table {
        filter_col_idx: usize,
        out_col_indices: Vec<FastTableOutColumn>,
        expected_row_schema: Arc<Vec<String>>,
        projects_all: bool,
        schema_epoch: u64,
    },
    Document {
        filter_col_name: String,
        root_names: Vec<String>,
        filter_field: FastDocFieldSpec,
        out_fields: Vec<FastDocFieldSpec>,
    },
}

pub(super) struct FastPointLookupPlan {
    runtime_id: u64,
    ddl_epoch: u64,
    table: String,
    hash_index_name: Arc<str>,
    is_unique_index: bool,
    source: FastPointLookupSource,
    filter_col_type: Option<DataType>,
    out_columns: Vec<String>,
    out_col_names: Arc<[Arc<str>]>,
    out_schema: Arc<Vec<Arc<str>>>,
    out_has_rid_column: bool,
    limit: Option<usize>,
    /// Direct handles cached once per DDL epoch so hot point lookups execute
    /// with ZERO global `RwLock::read()` acquisitions (`M-14`).
    manager: Arc<crate::storage::SegmentManager>,
    hash_index: Arc<crate::storage::unified::hash_index::ShardedHashIndex>,
    hash_index_gen: u64,
    collection_mutation: Arc<crate::runtime::index_store::CollectionMutationState>,
    unscoped_mutation: Arc<crate::runtime::index_store::CollectionMutationState>,
    has_explicit_retention: bool,
}

impl FastPointLookupPlan {
    #[inline]
    fn filter_column_name(&self) -> Option<&str> {
        match &self.source {
            FastPointLookupSource::Table {
                filter_col_idx,
                expected_row_schema,
                ..
            } => expected_row_schema.get(*filter_col_idx).map(String::as_str),
            FastPointLookupSource::Document {
                filter_col_name, ..
            } => Some(filter_col_name.as_str()),
        }
    }

    #[inline]
    fn is_document(&self) -> bool {
        matches!(self.source, FastPointLookupSource::Document { .. })
    }
}

/// Lock-free 8-slot thread-local plan cache avoiding global `RwLock::read()`
/// MESI cache-line bouncing on hot repeated SQL templates (`M-14`).
///
/// Stores `Weak<P>` handles keyed by monotonic `runtime_cache_id: u64` so
/// thread-local slots NEVER retain `Arc<SegmentManager>` or pager file handles
/// past runtime drop / plan-cache invalidation and are immune to pointer-reuse ABA.
const TLS_PLAN_CACHE_SLOTS: usize = 8;

enum TlsCachedPlan<P> {
    Some(std::sync::Weak<P>),
    None,
}

struct TlsPlanSlot<P> {
    runtime_id: u64,
    epoch: u64,
    sql: String,
    plan: TlsCachedPlan<P>,
}

struct TlsPlanCache<P> {
    slots: Vec<TlsPlanSlot<P>>,
    next_evict: usize,
}

impl<P> Default for TlsPlanCache<P> {
    fn default() -> Self {
        Self {
            slots: Vec::with_capacity(TLS_PLAN_CACHE_SLOTS),
            next_evict: 0,
        }
    }
}

impl<P> TlsPlanCache<P> {
    #[inline]
    fn get(&self, runtime_id: u64, epoch: u64, sql: &str) -> Option<Option<Arc<P>>> {
        for slot in &self.slots {
            if slot.runtime_id == runtime_id && slot.epoch == epoch && slot.sql == sql {
                return match &slot.plan {
                    TlsCachedPlan::Some(weak) => weak.upgrade().map(Some),
                    TlsCachedPlan::None => Some(None),
                };
            }
        }
        None
    }

    #[inline]
    fn insert(&mut self, runtime_id: u64, epoch: u64, sql: &str, plan: Option<&Arc<P>>) {
        let cached = plan.map_or(TlsCachedPlan::None, |p| {
            TlsCachedPlan::Some(Arc::downgrade(p))
        });
        for slot in &mut self.slots {
            if slot.runtime_id == runtime_id && slot.sql == sql {
                slot.epoch = epoch;
                slot.plan = cached;
                return;
            }
        }
        let entry = TlsPlanSlot {
            runtime_id,
            epoch,
            sql: sql.to_owned(),
            plan: cached,
        };
        if self.slots.len() < TLS_PLAN_CACHE_SLOTS {
            self.slots.push(entry);
        } else {
            let idx = self.next_evict % TLS_PLAN_CACHE_SLOTS;
            self.next_evict = self.next_evict.wrapping_add(1);
            self.slots[idx] = entry;
        }
    }
}

thread_local! {
    static TLS_POINT_LOOKUP_PLANS: std::cell::RefCell<TlsPlanCache<FastPointLookupPlan>> =
        std::cell::RefCell::new(TlsPlanCache::default());
    static TLS_PARAM_INSERT_PLANS: std::cell::RefCell<TlsPlanCache<FastParamInsertPlan>> =
        std::cell::RefCell::new(TlsPlanCache::default());
    static TLS_PARAM_UPDATE_PLANS: std::cell::RefCell<TlsPlanCache<FastParamUpdatePlan>> =
        std::cell::RefCell::new(TlsPlanCache::default());
    #[cfg(test)]
    static FAST_PARAM_INSERT_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// This thread sends its one-row writes to the full executor.
    #[cfg(test)]
    pub(crate) static SHORT_WRITES_OFF: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// One-row UPDATEs that this thread ran on the short way.
    #[cfg(test)]
    pub(crate) static FAST_PARAM_UPDATE_HITS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    #[cfg(test)]
    static FAST_PARAM_INSERT_TX_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    #[cfg(test)]
    static FAST_POINT_LOOKUP_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    #[cfg(test)]
    static FAST_POINT_LOOKUP_DOC_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many statements of one runtime took each short way, on any thread.
#[cfg(test)]
#[derive(Default)]
pub(super) struct ShortWays {
    pub(super) updates: std::sync::atomic::AtomicU64,
    pub(super) inserts: std::sync::atomic::AtomicU64,
    pub(super) reads: std::sync::atomic::AtomicU64,
}

#[cfg(test)]
pub(crate) fn reset_fast_param_insert_test_counters() {
    FAST_PARAM_INSERT_HITS.with(|c| c.set(0));
    FAST_PARAM_INSERT_TX_HITS.with(|c| c.set(0));
}

#[cfg(test)]
pub(crate) fn fast_param_insert_test_counters() -> (u64, u64) {
    let total = FAST_PARAM_INSERT_HITS.with(std::cell::Cell::get);
    let in_tx = FAST_PARAM_INSERT_TX_HITS.with(std::cell::Cell::get);
    (total, in_tx)
}

#[cfg(test)]
pub(crate) fn reset_fast_point_lookup_test_counters() {
    FAST_POINT_LOOKUP_HITS.with(|c| c.set(0));
    FAST_POINT_LOOKUP_DOC_HITS.with(|c| c.set(0));
}

#[cfg(test)]
pub(crate) fn fast_point_lookup_test_counters() -> (u64, u64) {
    let total = FAST_POINT_LOOKUP_HITS.with(std::cell::Cell::get);
    let docs = FAST_POINT_LOOKUP_DOC_HITS.with(std::cell::Cell::get);
    (total, docs)
}

pub(super) enum StackHashKey<'a> {
    Bytes8([u8; 8]),
    Bytes16([u8; 16]),
    Byte1([u8; 1]),
    Slice(&'a [u8]),
}

impl<'a> StackHashKey<'a> {
    #[inline]
    pub(super) fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Bytes8(b) => b,
            Self::Bytes16(b) => b,
            Self::Byte1(b) => b,
            Self::Slice(s) => s,
        }
    }
}

/// Split an autocommit SQL literal point lookup of the form
/// `SELECT ... FROM ... WHERE <col> = <integer>[;]` into `(template_with_$1, Value::Integer(n))`
/// without parsing the whole query. The resulting template is validated by the real
/// RQL parser once when compiled into `fast_point_lookup_cache`.
fn split_trailing_int_eq_literal(query: &str) -> Option<(String, Value)> {
    let trimmed = query.trim().trim_end_matches(';').trim_end();
    if trimmed.len() < 16 {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let mut i = bytes.len();
    while i > 0 && bytes[i - 1].is_ascii_digit() {
        i -= 1;
    }
    if i == bytes.len() {
        return None;
    }
    if i > 0 && bytes[i - 1] == b'-' {
        i -= 1;
    }
    let num_str = &trimmed[i..];
    let n: i64 = num_str.parse().ok()?;
    let before_num = trimmed[..i].trim_end();
    if !before_num.ends_with('=') {
        return None;
    }
    // Reject `!=`, `<=`, `>=`, `<>`
    let before_eq = &before_num.as_bytes()[..before_num.len() - 1];
    if matches!(before_eq.last(), Some(b'!' | b'<' | b'>' | b'=')) {
        return None;
    }
    let mut template = String::with_capacity(before_num.len() + 3);
    template.push_str(before_num);
    template.push_str(" $1");
    Some((template, Value::Integer(n)))
}

/// `n = 5, note = 'x'` with the values taken out: `n = $2, note = $3`, and the
/// values. `None` for everything but plain names with whole numbers or simple
/// strings, which the parser has to read.
fn split_set_literals(set_clause: &str) -> Option<(String, Vec<Value>)> {
    let mut template = String::with_capacity(set_clause.len() + 8);
    let mut values = Vec::new();
    let mut rest = set_clause.trim_start();
    loop {
        let (column, after) = rest.split_once('=')?;
        if !is_plain_rql_ident(column.trim_end()) {
            return None;
        }
        let after = after.trim_start();
        let (value, after) = if let Some(text) = after.strip_prefix('\'') {
            let (text, after) = text.split_once('\'')?;
            // `''` is a quote inside of the string.
            if text.contains('\\') || after.starts_with('\'') {
                return None;
            }
            (Value::text(text), after)
        } else {
            let end = after
                .find(|c: char| c == ',' || c.is_ascii_whitespace())
                .unwrap_or(after.len());
            let (number, after) = after.split_at(end);
            if number.starts_with('+') {
                return None;
            }
            (Value::Integer(number.parse().ok()?), after)
        };
        values.push(value);
        template.push_str(column.trim_end());
        // `$1` is the key.
        template.push_str(&format!(" = ${}", values.len() + 1));
        let after = after.trim_start();
        if after.is_empty() {
            return Some((template, values));
        }
        rest = after.strip_prefix(',')?.trim_start();
        template.push_str(", ");
    }
}

/// Split an autocommit SQL literal `IN` lookup of the form
/// `SELECT ... FROM ... WHERE <col> IN (<int>, <int>, ...)[;]` into
/// `(template_with_= $1, Vec<i64>)` without parsing the query.
/// Explicitly rejects `NOT IN`, empty lists, non-integers, and lists > 256 items.
fn split_trailing_int_in_literals(query: &str) -> Option<(String, Vec<i64>)> {
    let trimmed = query.trim().trim_end_matches(';').trim_end();
    let bytes = trimmed.as_bytes();
    if bytes.len() < 20 || *bytes.last()? != b')' {
        return None;
    }
    let open_paren = trimmed.rfind('(')?;
    let inside = &trimmed[open_paren + 1..trimmed.len() - 1];
    if inside.is_empty() {
        return None;
    }
    let before_paren = trimmed[..open_paren].trim_end();
    if before_paren.len() < 4 {
        return None;
    }
    let in_start = before_paren.len() - 2;
    if !before_paren[in_start..].eq_ignore_ascii_case("IN") {
        return None;
    }
    let before_in_raw = &before_paren[..in_start];
    if !before_in_raw
        .as_bytes()
        .last()
        .is_some_and(|b| b.is_ascii_whitespace())
    {
        return None;
    }
    let before_in = before_in_raw.trim_end();
    // Reject `NOT IN (...)`.
    if before_in.len() >= 3
        && before_in[before_in.len() - 3..].eq_ignore_ascii_case("NOT")
        && (before_in.len() == 3 || before_in.as_bytes()[before_in.len() - 4].is_ascii_whitespace())
    {
        return None;
    }

    let mut values = Vec::with_capacity(32);
    for part in inside.split(',') {
        let token = part.trim();
        if token.is_empty() || values.len() >= FAST_IN_LITERAL_MAX {
            return None;
        }
        let n: i64 = token.parse().ok()?;
        values.push(n);
    }
    if values.is_empty() {
        return None;
    }

    let mut template = String::with_capacity(before_in.len() + 5);
    template.push_str(before_in);
    template.push_str(" = $1");
    Some((template, values))
}

#[inline]
fn is_fast_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

#[inline]
fn is_fast_ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[inline]
fn is_fast_value_delim(b: u8) -> bool {
    b.is_ascii_whitespace() || b == b',' || b == b')'
}

/// Find the next byte index `>= start` containing either `b'\''` or `b'\\'`,
/// scanning 8 bytes per iteration via SWAR in 100% safe Rust.
///
/// Uses little-endian word loads (`u64::from_le_bytes`) so byte `pos + 0` is
/// always the least-significant lane on every architecture and borrow
/// propagation can never create a false positive before the first matching byte.
#[inline]
fn find_quote_or_backslash_swar(bytes: &[u8], start: usize) -> Option<usize> {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    const QUOTE_MASK: u64 = u64::from_le_bytes([b'\''; 8]);
    const BACKSLASH_MASK: u64 = u64::from_le_bytes([b'\\'; 8]);

    let mut pos = start;
    let len = bytes.len();
    while pos + 8 <= len {
        let word = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
        let xq = word ^ QUOTE_MASK;
        let has_q = xq.wrapping_sub(LO) & !xq & HI;
        let xb = word ^ BACKSLASH_MASK;
        let has_b = xb.wrapping_sub(LO) & !xb & HI;
        let mask = has_q | has_b;
        if mask != 0 {
            return Some(pos + ((mask.trailing_zeros() >> 3) as usize));
        }
        pos += 8;
    }
    while pos < len {
        let b = bytes[pos];
        if b == b'\'' || b == b'\\' {
            return Some(pos);
        }
        pos += 1;
    }
    None
}

#[derive(Debug, Clone)]
pub(super) struct FastLiteralBatchInsert {
    pub(super) table: String,
    pub(super) columns: Vec<String>,
    pub(super) rows: Vec<Vec<Value>>,
}

thread_local! {
    static PREPARSED_FAST_LITERAL_BATCH_INSERT: std::cell::RefCell<
        Option<(usize, usize, FastLiteralBatchInsert)>,
    > = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static TEST_B114A_PREPARSED_BATCH_INSERT_HITS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    static TEST_B114A_REPARSE_BATCH_INSERT_HITS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn reset_b114a_batch_insert_counters() {
    TEST_B114A_PREPARSED_BATCH_INSERT_HITS.with(|c| c.set(0));
    TEST_B114A_REPARSE_BATCH_INSERT_HITS.with(|c| c.set(0));
}

#[cfg(test)]
pub(super) fn b114a_batch_insert_counters() -> (usize, usize) {
    (
        TEST_B114A_PREPARSED_BATCH_INSERT_HITS.with(|c| c.get()),
        TEST_B114A_REPARSE_BATCH_INSERT_HITS.with(|c| c.get()),
    )
}

/// RAII thread-local handoff carrying a single-pass parsed
/// [`FastLiteralBatchInsert`] from `QueryRequestExecutor::bind` into
/// `RedDBRuntime::try_fast_literal_batch_insert` without double-parsing.
pub(super) struct PreparsedFastBatchInsertGuard {
    prev: Option<(usize, usize, FastLiteralBatchInsert)>,
}

impl PreparsedFastBatchInsertGuard {
    #[inline]
    pub(super) fn install(sql: &str, parsed: FastLiteralBatchInsert) -> Self {
        let prev = PREPARSED_FAST_LITERAL_BATCH_INSERT.with(|slot| {
            slot.borrow_mut()
                .replace((sql.as_ptr() as usize, sql.len(), parsed))
        });
        Self { prev }
    }
}

impl Drop for PreparsedFastBatchInsertGuard {
    #[inline]
    fn drop(&mut self) {
        let prev = self.prev.take();
        PREPARSED_FAST_LITERAL_BATCH_INSERT.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

#[inline]
fn take_preparsed_fast_literal_batch_insert(sql: &str) -> Option<FastLiteralBatchInsert> {
    let key = (sql.as_ptr() as usize, sql.len());
    PREPARSED_FAST_LITERAL_BATCH_INSERT.with(|slot| {
        let mut borrow = slot.borrow_mut();
        if borrow
            .as_ref()
            .is_some_and(|(ptr, len, _)| *ptr == key.0 && *len == key.1)
        {
            borrow.take().map(|(_, _, parsed)| parsed)
        } else {
            None
        }
    })
}

struct CollectBatchInsertSink {
    table: String,
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    current_row: Vec<Value>,
}

impl CollectBatchInsertSink {
    fn new() -> Self {
        Self {
            table: String::new(),
            columns: Vec::with_capacity(8),
            rows: Vec::new(),
            current_row: Vec::new(),
        }
    }
    #[inline]
    fn set_table(&mut self, table: &str) {
        self.table = table.to_string();
    }
    #[inline]
    fn push_column(&mut self, col: &str) {
        self.columns.push(col.to_string());
    }
    #[inline]
    fn reserve_rows(&mut self, est_rows: usize) {
        self.rows.reserve(est_rows);
    }
    #[inline]
    fn begin_row(&mut self, col_count: usize) {
        self.current_row = Vec::with_capacity(col_count);
    }
    #[inline]
    fn push_str_slice(&mut self, s: &str) {
        self.current_row.push(Value::text(s));
    }
    #[inline]
    fn push_owned_string(&mut self, s: String) {
        self.current_row.push(Value::text(s));
    }
    #[inline]
    fn push_i64(&mut self, n: i64) {
        self.current_row.push(Value::Integer(n));
    }
    #[inline]
    fn push_f64(&mut self, f: f64) {
        self.current_row.push(Value::Float(f));
    }
    #[inline]
    fn push_null(&mut self) {
        self.current_row.push(Value::Null);
    }
    #[inline]
    fn push_bool(&mut self, b: bool) {
        self.current_row.push(Value::Boolean(b));
    }
    #[inline]
    fn end_row(&mut self) {
        let row = std::mem::take(&mut self.current_row);
        self.rows.push(row);
    }
    #[inline]
    fn finish(self) -> FastLiteralBatchInsert {
        FastLiteralBatchInsert {
            table: self.table,
            columns: self.columns,
            rows: self.rows,
        }
    }
}

/// Single-pass zero-AST scanner for pure literal relational SQL inserts:
/// `INSERT INTO <table> (<c1>, ..., <ck>) VALUES (<lit>, ...), (<lit>, ...)[;]`.
///
/// Returns `None` on any non-literal token, expression, parameter, comment,
/// backslash escape, trailing clause (`ON CONFLICT`, `RETURNING`, `WITH`,
/// `SUPPRESS`), or malformed input so the full RQL parser handles it.
pub(super) fn parse_fast_literal_batch_insert(sql: &str) -> Option<FastLiteralBatchInsert> {
    let mut sink = CollectBatchInsertSink::new();
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut pos = 0usize;

    let skip_ws = |p: &mut usize| {
        while *p < len && bytes[*p].is_ascii_whitespace() {
            *p += 1;
        }
    };
    let consume_ident = |p: &mut usize| -> Option<&str> {
        let start = *p;
        if start >= len || !is_fast_ident_start(bytes[start]) {
            return None;
        }
        *p += 1;
        while *p < len && is_fast_ident_cont(bytes[*p]) {
            *p += 1;
        }
        Some(&sql[start..*p])
    };
    let consume_kw = |p: &mut usize, kw: &[u8]| -> bool {
        let end = *p + kw.len();
        if end > len || !bytes[*p..end].eq_ignore_ascii_case(kw) {
            return false;
        }
        if end < len && is_fast_ident_cont(bytes[end]) {
            return false;
        }
        *p = end;
        true
    };

    skip_ws(&mut pos);
    if !consume_kw(&mut pos, b"INSERT") {
        return None;
    }
    skip_ws(&mut pos);
    if !consume_kw(&mut pos, b"INTO") {
        return None;
    }
    skip_ws(&mut pos);
    sink.set_table(consume_ident(&mut pos)?);

    skip_ws(&mut pos);
    if pos >= len || bytes[pos] != b'(' {
        return None;
    }
    pos += 1;

    let mut col_count = 0usize;
    loop {
        skip_ws(&mut pos);
        sink.push_column(consume_ident(&mut pos)?);
        col_count += 1;
        skip_ws(&mut pos);
        if pos >= len {
            return None;
        }
        match bytes[pos] {
            b',' => {
                pos += 1;
            }
            b')' => {
                pos += 1;
                break;
            }
            _ => return None,
        }
    }
    if col_count == 0 {
        return None;
    }

    skip_ws(&mut pos);
    if !consume_kw(&mut pos, b"VALUES") {
        return None;
    }
    skip_ws(&mut pos);

    let est_rows =
        ((len.saturating_sub(pos)) / (col_count.saturating_mul(6).max(8))).clamp(1, 1024);
    sink.reserve_rows(est_rows);
    let mut row_count = 0usize;

    loop {
        if pos >= len || bytes[pos] != b'(' {
            return None;
        }
        pos += 1;
        sink.begin_row(col_count);
        for col_idx in 0..col_count {
            skip_ws(&mut pos);
            if pos >= len {
                return None;
            }
            match bytes[pos] {
                b'\'' => {
                    pos += 1;
                    let mut seg_start = pos;
                    let mut escaped: Option<String> = None;
                    loop {
                        let hit = find_quote_or_backslash_swar(bytes, pos)?;
                        if bytes[hit] == b'\\' {
                            // Defer backslash escapes to the full RQL lexer.
                            return None;
                        }
                        if hit + 1 < len && bytes[hit + 1] == b'\'' {
                            let buf = escaped.get_or_insert_with(|| {
                                String::with_capacity((hit - seg_start).saturating_add(16))
                            });
                            buf.push_str(&sql[seg_start..hit]);
                            buf.push('\'');
                            pos = hit + 2;
                            seg_start = pos;
                            continue;
                        }
                        pos = hit + 1;
                        match escaped {
                            Some(mut buf) => {
                                buf.push_str(&sql[seg_start..hit]);
                                sink.push_owned_string(buf);
                            }
                            None => sink.push_str_slice(&sql[seg_start..hit]),
                        }
                        break;
                    }
                }
                b'0'..=b'9' | b'-' | b'+' => {
                    let num_start = pos;
                    if bytes[pos] == b'-' || bytes[pos] == b'+' {
                        pos += 1;
                        if pos >= len || !bytes[pos].is_ascii_digit() {
                            return None;
                        }
                    }
                    while pos < len && bytes[pos].is_ascii_digit() {
                        pos += 1;
                    }
                    let mut is_float = false;
                    if pos < len && bytes[pos] == b'.' {
                        is_float = true;
                        pos += 1;
                        if pos >= len || !bytes[pos].is_ascii_digit() {
                            return None;
                        }
                        while pos < len && bytes[pos].is_ascii_digit() {
                            pos += 1;
                        }
                    }
                    if pos < len && (bytes[pos] == b'e' || bytes[pos] == b'E') {
                        is_float = true;
                        pos += 1;
                        if pos < len && (bytes[pos] == b'+' || bytes[pos] == b'-') {
                            pos += 1;
                        }
                        if pos >= len || !bytes[pos].is_ascii_digit() {
                            return None;
                        }
                        while pos < len && bytes[pos].is_ascii_digit() {
                            pos += 1;
                        }
                    }
                    if pos < len && !is_fast_value_delim(bytes[pos]) {
                        return None;
                    }
                    let slice = &sql[num_start..pos];
                    if is_float {
                        let f: f64 = slice.parse().ok()?;
                        if !f.is_finite() {
                            return None;
                        }
                        sink.push_f64(f);
                    } else {
                        let n: i64 = slice.parse().ok()?;
                        sink.push_i64(n);
                    }
                }
                b'N' | b'n'
                    if pos + 4 <= len
                        && bytes[pos..pos + 4].eq_ignore_ascii_case(b"NULL")
                        && (pos + 4 == len || is_fast_value_delim(bytes[pos + 4])) =>
                {
                    pos += 4;
                    sink.push_null();
                }
                b'T' | b't'
                    if pos + 4 <= len
                        && bytes[pos..pos + 4].eq_ignore_ascii_case(b"TRUE")
                        && (pos + 4 == len || is_fast_value_delim(bytes[pos + 4])) =>
                {
                    pos += 4;
                    sink.push_bool(true);
                }
                b'F' | b'f'
                    if pos + 5 <= len
                        && bytes[pos..pos + 5].eq_ignore_ascii_case(b"FALSE")
                        && (pos + 5 == len || is_fast_value_delim(bytes[pos + 5])) =>
                {
                    pos += 5;
                    sink.push_bool(false);
                }
                _ => return None,
            }
            skip_ws(&mut pos);
            if pos >= len {
                return None;
            }
            if col_idx + 1 < col_count {
                if bytes[pos] != b',' {
                    return None;
                }
                pos += 1;
            } else {
                if bytes[pos] != b')' {
                    return None;
                }
                pos += 1;
            }
        }
        sink.end_row();
        row_count += 1;
        skip_ws(&mut pos);
        if pos < len && bytes[pos] == b',' {
            pos += 1;
            skip_ws(&mut pos);
            continue;
        }
        break;
    }

    if row_count == 0 {
        return None;
    }
    if pos < len && bytes[pos] == b';' {
        pos += 1;
        skip_ws(&mut pos);
    }
    if pos != len {
        return None;
    }
    Some(sink.finish())
}

fn coerce_range_param<'a>(
    param: &'a Value,
    col_type: Option<DataType>,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;
    if param.is_null() {
        return None;
    }
    match col_type {
        Some(DataType::Float) => {
            let f = match param {
                Value::Float(f) => *f,
                Value::Integer(n) | Value::BigInt(n) => *n as f64,
                Value::UnsignedInteger(u) => *u as f64,
                Value::Text(s) => s.trim().parse::<f64>().ok()?,
                _ => return None,
            };
            if !f.is_finite() {
                return None;
            }
            Some(Cow::Owned(Value::Float(f)))
        }
        Some(DataType::BigInt) => match param {
            Value::Text(s) => s
                .trim()
                .parse::<i64>()
                .ok()
                .map(|n| Cow::Owned(Value::BigInt(n))),
            _ => coerce_point_param(param, col_type),
        },
        Some(DataType::Integer) => match param {
            Value::Text(s) => s
                .trim()
                .parse::<i64>()
                .ok()
                .map(|n| Cow::Owned(Value::Integer(n))),
            _ => coerce_point_param(param, col_type),
        },
        _ => coerce_point_param(param, col_type),
    }
}

// Explicit projections expose only their labels in result.columns. Records
// also carry the same system metadata as a scan, including for stream resume.
// Returns `(out_schema, out_has_rid_column)` where `out_has_rid_column` is
// true iff `out_columns` carries a single `rid` column sourced from row
// identity (so `fast_projected_table_row` avoids duplicating `sys_key_rid`).
fn fast_output_schema(
    projections: &[Projection],
    out_columns: &mut Vec<String>,
    is_rid_source: impl Fn(usize) -> bool,
) -> Option<(Arc<Vec<Arc<str>>>, bool)> {
    if out_columns.is_empty() {
        return None;
    }
    let mut rid_output_count = 0usize;
    for (idx, name) in out_columns.iter().enumerate() {
        match name.as_str() {
            "rid" => {
                if !is_rid_source(idx) {
                    return None;
                }
                rid_output_count += 1;
                if rid_output_count > 1 {
                    return None;
                }
            }
            "rcollection" | "rkind" | "rtenant" | "rcreated_at" | "rupdated_at" => {
                return None;
            }
            _ => {}
        }
    }
    let out_has_rid_column = rid_output_count == 1;
    let out_schema = if out_has_rid_column {
        fast_projected_row_schema_without_dup_rid(out_columns)
    } else {
        projected_row_schema(out_columns)
    };
    if matches!(projections, [Projection::All]) {
        if out_has_rid_column {
            return None;
        }
        *out_columns = out_schema.iter().map(ToString::to_string).collect();
    } else if projections.iter().any(|p| matches!(p, Projection::All)) {
        return None;
    }
    Some((out_schema, out_has_rid_column))
}

fn fast_projected_row_schema_without_dup_rid(schema: &[String]) -> Arc<Vec<Arc<str>>> {
    let mut out: Vec<Arc<str>> = Vec::with_capacity(10 + schema.len());
    for name in schema {
        out.push(Arc::from(name.as_str()));
    }
    out.push(crate::storage::query::unified::sys_key_rcollection());
    out.push(crate::storage::query::unified::sys_key_rkind());
    out.push(crate::storage::query::unified::sys_key_rtenant());
    out.push(crate::storage::query::unified::sys_key_rcreated_at());
    out.push(crate::storage::query::unified::sys_key_rupdated_at());
    if !schema.iter().any(|name| name == "collection") {
        out.push(crate::storage::query::unified::sys_key_collection());
    }
    if !schema.iter().any(|name| name == "kind") {
        out.push(crate::storage::query::unified::sys_key_kind());
    }
    if !schema.iter().any(|name| name == "tenant") {
        out.push(crate::storage::query::unified::sys_key_tenant());
    }
    if !schema.iter().any(|name| name == "created_at") {
        out.push(crate::storage::query::unified::sys_key_created_at());
    }
    if !schema.iter().any(|name| name == "updated_at") {
        out.push(crate::storage::query::unified::sys_key_updated_at());
    }
    Arc::new(out)
}

fn fast_projected_table_row(
    entity: &crate::storage::UnifiedEntity,
    row: &crate::storage::RowData,
    sys_schema: Arc<Vec<Arc<str>>>,
    mut values: Vec<Value>,
    out_has_rid_column: bool,
) -> crate::storage::query::unified::UnifiedRecord {
    if !out_has_rid_column {
        return projected_table_row(entity, row, sys_schema, values);
    }
    let created_at = entity.created_at;
    let updated_at = entity.updated_at;
    let first_alias = values.len() + 5;
    let col_val = Value::text(entity.kind.collection());
    let kind_str = if row.has_kv_shape() {
        "kv"
    } else if reddb_engine::query::records::runtime_row_has_document_capability(row) {
        "document"
    } else {
        "row"
    };
    let kind_val = Value::text(kind_str);
    let tenant_val = row
        .get_field("tenant_id")
        .or_else(|| row.get_field("tenant"))
        .cloned()
        .unwrap_or(Value::Null);
    values.push(col_val.clone());
    values.push(kind_val.clone());
    values.push(tenant_val.clone());
    values.push(Value::UnsignedInteger(created_at));
    values.push(Value::UnsignedInteger(updated_at));
    for legacy in sys_schema.iter().skip(first_alias) {
        values.push(match legacy.as_ref() {
            "collection" => col_val.clone(),
            "kind" => kind_val.clone(),
            "tenant" => tenant_val.clone(),
            "created_at" => Value::UnsignedInteger(created_at),
            _ => Value::UnsignedInteger(updated_at),
        });
    }
    assert_eq!(
        values.len(),
        sys_schema.len(),
        "invariant: fast projected row values must match schema width"
    );
    crate::storage::query::unified::UnifiedRecord::from_columnar(sys_schema, values)
}

#[inline]
fn resolve_fast_table_out_column(
    row_schema: &[String],
    column: &str,
) -> Option<FastTableOutColumn> {
    if let Some(si) = row_schema.iter().position(|c| c == column) {
        return Some(FastTableOutColumn::RowCol(si));
    }
    (column == "rid").then_some(FastTableOutColumn::Rid)
}

#[inline]
fn read_fast_table_out_column(
    entity: &crate::storage::UnifiedEntity,
    row: &crate::storage::RowData,
    expected_row_schema: &Arc<Vec<String>>,
    col: FastTableOutColumn,
) -> Option<Value> {
    match col {
        FastTableOutColumn::RowCol(ci) => row_col_val(row, expected_row_schema, ci).cloned(),
        FastTableOutColumn::Rid => Some(Value::UnsignedInteger(entity.logical_id().raw())),
    }
}

#[inline]
fn row_col_val<'a>(
    row: &'a crate::storage::unified::RowData,
    expected_schema: &Arc<Vec<String>>,
    col_idx: usize,
) -> Option<&'a Value> {
    if row.named.is_none() {
        if row.columns.len() == expected_schema.len()
            && row.schema.as_ref().is_none_or(|s| {
                Arc::ptr_eq(s, expected_schema) || s.as_slice() == expected_schema.as_slice()
            })
        {
            return row.columns.get(col_idx);
        }
        // Fallback for compacted rows whose explicit schema order/width differs
        // (e.g. post-ALTER prefix rows or rows compacted before DDL schema):
        // resolve by column name without dropping back to the full SQL planner.
        return row.get_field(&expected_schema[col_idx]);
    }
    row.get_field(&expected_schema[col_idx])
}

/// True when a row carries any undeclared custom field not present in
/// `expected_schema`. Used by `SELECT *` fast paths (`B-40`) so FLEXIBLE /
/// Dynamic rows with custom fields fall back cleanly without dropping them,
/// while columnar resident rows sharing `expected_schema` pay two pointer
/// checks and cold paged declared-only rows stay on the fast path.
#[inline]
fn row_has_extra_named_fields(
    row: &crate::storage::unified::RowData,
    expected_schema: &Arc<Vec<String>>,
) -> bool {
    if let Some(named) = row.named.as_deref() {
        if named.len() > expected_schema.len() {
            return true;
        }
        return named
            .keys()
            .any(|k| !expected_schema.iter().any(|col| col == k));
    }
    let Some(schema) = row.schema.as_ref() else {
        return false;
    };
    if Arc::ptr_eq(schema, expected_schema) {
        return false;
    }
    schema.len() > expected_schema.len()
        || schema
            .iter()
            .any(|k| !expected_schema.iter().any(|col| col == k))
}

#[inline]
fn intern_fast_doc_root(roots: &mut Vec<String>, name: &str) -> Option<usize> {
    if let Some(pos) = roots.iter().position(|existing| existing == name) {
        return Some(pos);
    }
    if roots.len() >= FAST_DOC_MAX_ROOTS {
        return None;
    }
    roots.push(name.to_owned());
    Some(roots.len() - 1)
}

fn classify_fast_doc_field(
    field: &FieldRef,
    table_name: &str,
    table_alias: Option<&str>,
    roots: &mut Vec<String>,
    allow_rid: bool,
) -> Option<FastDocFieldSpec> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    if column.is_empty() {
        return None;
    }
    let matches_table = table.is_empty() || table == table_name || table_alias == Some(table);
    let dotted_path: Option<String> = if !table.is_empty() && !matches_table {
        if table.eq_ignore_ascii_case("metadata") {
            return None;
        }
        Some(format!("{table}.{column}"))
    } else if column.contains('.') {
        if column.starts_with("metadata.") {
            return None;
        }
        Some(column.clone())
    } else {
        None
    };

    if let Some(path) = dotted_path {
        let segments =
            reddb_engine::query::runtime::field_resolution::parse_runtime_document_path(&path);
        let (first, rest) = segments.split_first()?;
        if first.eq_ignore_ascii_case("metadata") {
            return None;
        }
        if first == "body" {
            let (inner_root, inner_tail) = rest.split_first()?;
            let root_slot = intern_fast_doc_root(roots, inner_root)?;
            if inner_tail.is_empty() {
                return Some(FastDocFieldSpec::TopLevel {
                    root_slot,
                    fallback: FastDocFallback::None,
                });
            }
            return Some(FastDocFieldSpec::NestedPath {
                literal_slot: None,
                root_slot,
                tail: inner_tail.to_vec(),
            });
        }
        if rest.is_empty() {
            return None;
        }
        let literal_slot = intern_fast_doc_root(roots, &path);
        let root_slot = intern_fast_doc_root(roots, first)?;
        return Some(FastDocFieldSpec::NestedPath {
            literal_slot,
            root_slot,
            tail: rest.to_vec(),
        });
    }

    if allow_rid && column == "rid" {
        return Some(FastDocFieldSpec::LogicalId);
    }

    match column.as_str() {
        "body" | "metadata" | "rid" | "entity_id" | "row_id" | "rcreated_at" | "rupdated_at"
        | "red_sequence_id" | "rcollection" | "red_collection" | "rkind" | "red_kind"
        | "rtenant" => return None,
        _ => {}
    }

    let fallback = match column.as_str() {
        "id" => FastDocFallback::LogicalId,
        "created_at" => FastDocFallback::CreatedAt,
        "updated_at" => FastDocFallback::UpdatedAt,
        "collection" => FastDocFallback::Collection,
        "kind" => FastDocFallback::Kind,
        "tenant" => FastDocFallback::Null,
        _ => FastDocFallback::None,
    };
    let root_slot = intern_fast_doc_root(roots, column.as_str())?;
    Some(FastDocFieldSpec::TopLevel {
        root_slot,
        fallback,
    })
}

enum FastDocBody<'a> {
    Body(&'a [u8]),
    ModerationHidden,
    Fallback,
}

#[inline]
fn borrow_fast_doc_body<'a>(
    entity: &'a crate::storage::UnifiedEntity,
    row: &'a crate::storage::RowData,
) -> FastDocBody<'a> {
    use reddb_engine::storage::entity::EntityKind;
    use reddb_engine::storage::visibility::{
        MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING, MODERATION_STATUS_REJECTED,
    };
    if !matches!(entity.kind, EntityKind::TableRow { .. }) {
        return FastDocBody::Fallback;
    }
    if entity.has_aux()
        && (!entity.embeddings().is_empty()
            || !entity.cross_refs().is_empty()
            || entity.branch_version().is_some())
    {
        return FastDocBody::Fallback;
    }
    let mut body_slice: Option<&[u8]> = None;
    let mut moderation_hidden = false;

    if let Some(named) = &row.named {
        if named.is_empty() || named.len() > 2 {
            return FastDocBody::Fallback;
        }
        for (name, val) in named.iter() {
            if name == "body" {
                match val {
                    Value::Json(bytes)
                        if bytes.starts_with(reddb_types::document_body_codec::MAGIC) =>
                    {
                        body_slice = Some(bytes.as_slice());
                    }
                    _ => return FastDocBody::Fallback,
                }
            } else if name == MODERATION_STATUS_FIELD {
                match val {
                    Value::Text(status)
                        if status.as_ref() == MODERATION_STATUS_PENDING
                            || status.as_ref() == MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    _ => return FastDocBody::Fallback,
                }
            } else {
                return FastDocBody::Fallback;
            }
        }
    } else if let Some(schema) = &row.schema {
        if schema.is_empty() || schema.len() > 2 || row.columns.len() != schema.len() {
            return FastDocBody::Fallback;
        }
        for (name, val) in schema.iter().zip(row.columns.iter()) {
            if name == "body" {
                if body_slice.is_some() {
                    return FastDocBody::Fallback;
                }
                match val {
                    Value::Json(bytes)
                        if bytes.starts_with(reddb_types::document_body_codec::MAGIC) =>
                    {
                        body_slice = Some(bytes.as_slice());
                    }
                    _ => return FastDocBody::Fallback,
                }
            } else if name == MODERATION_STATUS_FIELD {
                match val {
                    Value::Text(status)
                        if status.as_ref() == MODERATION_STATUS_PENDING
                            || status.as_ref() == MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    _ => return FastDocBody::Fallback,
                }
            } else {
                return FastDocBody::Fallback;
            }
        }
    } else {
        return FastDocBody::Fallback;
    }

    let Some(body) = body_slice else {
        return FastDocBody::Fallback;
    };
    if moderation_hidden {
        return FastDocBody::ModerationHidden;
    }
    FastDocBody::Body(body)
}

#[inline]
fn fast_doc_fallback_value(
    fallback: FastDocFallback,
    entity: &crate::storage::UnifiedEntity,
    table_name: &str,
) -> Option<Value> {
    match fallback {
        FastDocFallback::None => None,
        FastDocFallback::LogicalId => Some(Value::UnsignedInteger(entity.logical_id().raw())),
        FastDocFallback::CreatedAt => Some(Value::UnsignedInteger(entity.created_at)),
        FastDocFallback::UpdatedAt => Some(Value::UnsignedInteger(entity.updated_at)),
        FastDocFallback::Collection => Some(Value::text(table_name)),
        FastDocFallback::Kind => Some(Value::text("document")),
        FastDocFallback::Null => Some(Value::Null),
    }
}

fn resolve_fast_doc_nested_rdoc(rdoc_bytes: &[u8], tail: &[String]) -> Result<Option<Value>, ()> {
    let Some((head, rest)) = tail.split_first() else {
        return Ok(None);
    };
    let mut off = [None; 1];
    reddb_types::document_body_codec::resolve_field_offsets_last_wins(
        rdoc_bytes,
        None,
        &[head.as_str()],
        &mut off,
    )
    .map_err(|_| ())?;
    let Some(val_off) = off[0] else {
        return Ok(None);
    };
    let borrowed =
        reddb_types::document_body_codec::decode_borrowed_value_at_offset(rdoc_bytes, val_off)
            .map_err(|_| ())?;
    if matches!(
        borrowed,
        reddb_types::document_body_codec::BorrowedDocValue::Secret { .. }
    ) {
        return Err(());
    }
    if rest.is_empty() {
        let owned = borrowed.to_owned_value(rdoc_bytes).map_err(|_| ())?;
        if matches!(owned, Value::Secret(_)) {
            return Err(());
        }
        Ok(Some(owned))
    } else {
        resolve_fast_doc_nested_borrowed(borrowed, rdoc_bytes, rest)
    }
}

fn resolve_fast_doc_nested_borrowed(
    root_val: reddb_types::document_body_codec::BorrowedDocValue<'_>,
    body: &[u8],
    tail: &[String],
) -> Result<Option<Value>, ()> {
    use reddb_engine::query::runtime::field_resolution::{
        resolve_runtime_document_json_path, resolve_runtime_document_path_from_value,
    };
    use reddb_types::document_body_codec::BorrowedDocValue;
    match root_val {
        BorrowedDocValue::Secret { .. } => Err(()),
        BorrowedDocValue::Json(bytes) => {
            if bytes.starts_with(reddb_types::document_body_codec::MAGIC) {
                return resolve_fast_doc_nested_rdoc(bytes, tail);
            }
            let Ok(json) = reddb_types::json::from_slice::<reddb_types::json::Value>(bytes) else {
                return Ok(None);
            };
            match resolve_runtime_document_json_path(&json, tail) {
                Some(Value::Secret(_)) => Err(()),
                other => Ok(other),
            }
        }
        BorrowedDocValue::Text(raw) => {
            let trimmed = raw.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                let Ok(json) = reddb_types::json::from_str::<reddb_types::json::Value>(raw) else {
                    return Ok(None);
                };
                match resolve_runtime_document_json_path(&json, tail) {
                    Some(Value::Secret(_)) => Err(()),
                    other => Ok(other),
                }
            } else {
                Ok(None)
            }
        }
        other => {
            let owned = other.to_owned_value(body).map_err(|_| ())?;
            if matches!(owned, Value::Secret(_)) {
                return Err(());
            }
            match resolve_runtime_document_path_from_value(&owned, tail) {
                Some(Value::Secret(_)) => Err(()),
                other => Ok(other),
            }
        }
    }
}

#[inline]
fn borrowed_doc_value_eq(
    borrowed: reddb_types::document_body_codec::BorrowedDocValue<'_>,
    body: &[u8],
    expected: &Value,
) -> Result<bool, ()> {
    use reddb_types::document_body_codec::BorrowedDocValue;
    match (borrowed, expected) {
        (BorrowedDocValue::Secret { .. }, _) => Err(()),
        (BorrowedDocValue::Text(a), Value::Text(b)) => Ok(a == b.as_ref()),
        (
            BorrowedDocValue::Integer(a) | BorrowedDocValue::BigInt(a),
            Value::Integer(b) | Value::BigInt(b),
        ) => Ok(a == *b),
        (BorrowedDocValue::UnsignedInteger(a), Value::UnsignedInteger(b)) => Ok(a == *b),
        (BorrowedDocValue::Bool(a), Value::Boolean(b)) => Ok(a == *b),
        (BorrowedDocValue::Null, _) => Ok(false),
        _ => {
            let owned = borrowed.to_owned_value(body).map_err(|_| ())?;
            if matches!(owned, Value::Secret(_)) {
                return Err(());
            }
            Ok(crate::runtime::join_filter::compare_runtime_values(
                &owned,
                expected,
                CompareOp::Eq,
            ))
        }
    }
}

#[inline]
fn fast_doc_field_equals(
    spec: &FastDocFieldSpec,
    body: &[u8],
    entity: &crate::storage::UnifiedEntity,
    table_name: &str,
    offsets: &[Option<u32>],
    expected: &Value,
) -> Result<bool, ()> {
    match spec {
        FastDocFieldSpec::LogicalId => Ok(crate::runtime::join_filter::compare_runtime_values(
            &Value::UnsignedInteger(entity.logical_id().raw()),
            expected,
            CompareOp::Eq,
        )),
        FastDocFieldSpec::TopLevel {
            root_slot,
            fallback,
        } => {
            if let Some(off) = offsets[*root_slot] {
                let borrowed =
                    reddb_types::document_body_codec::decode_borrowed_value_at_offset(body, off)
                        .map_err(|_| ())?;
                return borrowed_doc_value_eq(borrowed, body, expected);
            }
            let Some(val) = fast_doc_fallback_value(*fallback, entity, table_name) else {
                return Ok(false);
            };
            Ok(crate::runtime::join_filter::compare_runtime_values(
                &val,
                expected,
                CompareOp::Eq,
            ))
        }
        FastDocFieldSpec::NestedPath {
            literal_slot,
            root_slot,
            tail,
        } => {
            if let Some(lit_slot) = literal_slot {
                if let Some(off) = offsets[*lit_slot] {
                    let borrowed =
                        reddb_types::document_body_codec::decode_borrowed_value_at_offset(
                            body, off,
                        )
                        .map_err(|_| ())?;
                    return borrowed_doc_value_eq(borrowed, body, expected);
                }
            }
            let Some(off) = offsets[*root_slot] else {
                return Ok(false);
            };
            let borrowed =
                reddb_types::document_body_codec::decode_borrowed_value_at_offset(body, off)
                    .map_err(|_| ())?;
            let Some(val) = resolve_fast_doc_nested_borrowed(borrowed, body, tail)? else {
                return Ok(false);
            };
            Ok(crate::runtime::join_filter::compare_runtime_values(
                &val,
                expected,
                CompareOp::Eq,
            ))
        }
    }
}

#[inline]
fn resolve_fast_doc_field_owned(
    spec: &FastDocFieldSpec,
    body: &[u8],
    entity: &crate::storage::UnifiedEntity,
    table_name: &str,
    offsets: &[Option<u32>],
) -> Result<Value, ()> {
    match spec {
        FastDocFieldSpec::LogicalId => Ok(Value::UnsignedInteger(entity.logical_id().raw())),
        FastDocFieldSpec::TopLevel {
            root_slot,
            fallback,
        } => {
            if let Some(off) = offsets[*root_slot] {
                let borrowed =
                    reddb_types::document_body_codec::decode_borrowed_value_at_offset(body, off)
                        .map_err(|_| ())?;
                if matches!(
                    borrowed,
                    reddb_types::document_body_codec::BorrowedDocValue::Secret { .. }
                ) {
                    return Err(());
                }
                let owned = borrowed.to_owned_value(body).map_err(|_| ())?;
                if matches!(owned, Value::Secret(_)) {
                    return Err(());
                }
                return Ok(owned);
            }
            Ok(fast_doc_fallback_value(*fallback, entity, table_name).unwrap_or(Value::Null))
        }
        FastDocFieldSpec::NestedPath {
            literal_slot,
            root_slot,
            tail,
        } => {
            if let Some(lit_slot) = literal_slot {
                if let Some(off) = offsets[*lit_slot] {
                    let borrowed =
                        reddb_types::document_body_codec::decode_borrowed_value_at_offset(
                            body, off,
                        )
                        .map_err(|_| ())?;
                    if matches!(
                        borrowed,
                        reddb_types::document_body_codec::BorrowedDocValue::Secret { .. }
                    ) {
                        return Err(());
                    }
                    let owned = borrowed.to_owned_value(body).map_err(|_| ())?;
                    if matches!(owned, Value::Secret(_)) {
                        return Err(());
                    }
                    return Ok(owned);
                }
            }
            let Some(off) = offsets[*root_slot] else {
                return Ok(Value::Null);
            };
            let borrowed =
                reddb_types::document_body_codec::decode_borrowed_value_at_offset(body, off)
                    .map_err(|_| ())?;
            Ok(resolve_fast_doc_nested_borrowed(borrowed, body, tail)?.unwrap_or(Value::Null))
        }
    }
}

#[inline]
fn extract_int_value(val: &Value) -> Option<i64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

#[inline]
fn compare_values_ordering(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => x.total_cmp(y),
        (Value::Integer(x) | Value::BigInt(x), Value::Integer(y) | Value::BigInt(y)) => x.cmp(y),
        (Value::UnsignedInteger(x), Value::UnsignedInteger(y)) => x.cmp(y),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        _ => {
            crate::runtime::join_filter::runtime_sort_cmp(a, b).unwrap_or(std::cmp::Ordering::Equal)
        }
    }
}

fn coerce_point_param<'a>(
    param: &'a Value,
    col_type: Option<DataType>,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;
    if param.is_null() {
        return None;
    }
    match (col_type, param) {
        (Some(DataType::BigInt), Value::Integer(n)) => Some(Cow::Owned(Value::BigInt(*n))),
        (Some(DataType::BigInt), Value::BigInt(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::BigInt), Value::UnsignedInteger(u)) => {
            i64::try_from(*u).ok().map(|n| Cow::Owned(Value::BigInt(n)))
        }
        (Some(DataType::Integer), Value::Integer(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::Integer), Value::BigInt(n)) => Some(Cow::Owned(Value::Integer(*n))),
        (Some(DataType::UnsignedInteger), Value::UnsignedInteger(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::UnsignedInteger), Value::Integer(n)) if *n >= 0 => {
            Some(Cow::Owned(Value::UnsignedInteger(*n as u64)))
        }
        (Some(DataType::Uuid), Value::Uuid(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::Uuid), Value::Text(text)) => {
            reddb_types::coerce::coerce(text, DataType::Uuid, None)
                .ok()
                .map(Cow::Owned)
        }
        (Some(DataType::Text), Value::Text(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::Boolean), Value::Boolean(_)) => Some(Cow::Borrowed(param)),
        (
            None,
            Value::Integer(_)
            | Value::BigInt(_)
            | Value::UnsignedInteger(_)
            | Value::Text(_)
            | Value::Uuid(_)
            | Value::Boolean(_),
        ) => Some(Cow::Borrowed(param)),
        _ => None,
    }
}

pub(super) fn encode_stack_hash_key(val: &Value) -> Option<StackHashKey<'_>> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => Some(StackHashKey::Bytes8(n.to_le_bytes())),
        Value::UnsignedInteger(n) => Some(StackHashKey::Bytes8(n.to_le_bytes())),
        Value::Uuid(bytes) => Some(StackHashKey::Bytes16(*bytes)),
        Value::Boolean(b) => Some(StackHashKey::Byte1([u8::from(*b)])),
        Value::Text(s) => Some(StackHashKey::Slice(s.as_bytes())),
        _ => None,
    }
}

fn is_plain_rql_ident(s: &str) -> bool {
    let bytes = s.as_bytes();
    let Some(&first) = bytes.first() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
        && !reddb_rql::lexer::is_keyword_or_special_token(s)
}

/// Split `<collection>.<key>` for the zero-parse KV fast path.
///
/// Mirrors `reddb_rql::parser::kv::parse_kv_key` strictly:
/// - `<collection>` must be a plain non-keyword identifier (`[A-Za-z_][A-Za-z0-9_]*`).
/// - `<key>` may be either a plain non-keyword identifier or a simple single-quoted
///   string literal (`'...'` with no embedded quotes or backslashes, e.g. `cache.'user:42'`).
/// - Any RQL keyword token (such as bare `k` which RQL lexes as `Token::K` → `"K"`),
///   unquoted punctuation (`:`, `-`), or dotted multi-segment path returns `None` so
///   the full RQL parser handles it identically across `KV PUT`, `KV GET`, and `KV DELETE`.
fn parse_simple_kv_target(target: &str) -> Option<(&str, &str)> {
    let dot = target.find('.')?;
    let collection = &target[..dot];
    let raw_key = &target[dot + 1..];
    if !is_plain_rql_ident(collection) || raw_key.is_empty() {
        return None;
    }
    if raw_key.len() >= 2 && raw_key.starts_with('\'') && raw_key.ends_with('\'') {
        let inner = &raw_key[1..raw_key.len() - 1];
        if !inner.is_empty() && !inner.contains('\'') && !inner.contains('\\') {
            return Some((collection, inner));
        }
        return None;
    }
    if !is_plain_rql_ident(raw_key) {
        return None;
    }
    Some((collection, raw_key))
}

/// Splits `SELECT … FROM <table> WHERE _entity_id = <id>` into the text before
/// `WHERE`, the table and the ID.
fn parse_entity_lookup(query: &str) -> Option<(&str, &str, u64)> {
    let q = query.trim();
    if !q.starts_with("SELECT") && !q.starts_with("select") {
        return None;
    }
    const WHERE_ID: usize = "WHERE _entity_id".len();
    let where_pos = q
        .find("WHERE _entity_id")
        .or_else(|| q.find("where _entity_id"))?;
    let after_eq = q[where_pos + WHERE_ID..].trim_start().strip_prefix('=')?;
    let entity_id = after_eq.trim().parse().ok()?;

    let head = &q[..where_pos];
    let from_pos = head.find("FROM ").or_else(|| head.find("from "))? + 5;
    let table = head[from_pos..].trim();
    if table.is_empty() || table.contains(' ') && !table.contains(" AS ") && !table.contains(" as ")
    {
        return None; // complex query, fall through
    }
    Some((head, table.split_whitespace().next()?, entity_id))
}

#[cfg(test)]
thread_local! {
    /// Called when a fast update of this thread is logged and not yet
    /// committed. A hook of the index store turns the fast way off.
    pub(crate) static FAST_UPDATE_LOGGED: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    /// Called when a fast update of this thread has read its row and not yet
    /// locked the store to replace it.
    pub(crate) static FAST_UPDATE_READ: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

/// Whether the text before `WHERE` selects the plain row.
fn selects_all_columns(head: &str) -> bool {
    let mut words = head.split_whitespace().skip(1);
    words.next() == Some("*")
        && words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("FROM"))
}

impl RedDBRuntime {
    /// Zero-parse Express path for simple `KV GET <col>.<key>` and
    /// `KV PUT <col>.<key> = '<text>'` commands, bypassing RQL lexing/parsing
    /// while preserving full `execute_kv_command` durability, stats, and guards.
    pub(crate) fn try_fast_kv_command(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let trimmed = query.trim().trim_end_matches(';').trim_end();
        let bytes = trimmed.as_bytes();
        if bytes.len() < 9 || !bytes[..3].eq_ignore_ascii_case(b"KV ") {
            return None;
        }
        let rest = trimmed[3..].trim_start();
        let rest_bytes = rest.as_bytes();
        if rest_bytes.len() > 4 && rest_bytes[..4].eq_ignore_ascii_case(b"GET ") {
            let target = rest[4..].trim();
            let (collection, key) = parse_simple_kv_target(target)?;
            let cmd = reddb_rql::ast::KvCommand::Get {
                model: crate::catalog::CollectionModel::KV,
                collection: collection.to_string(),
                key: key.to_string(),
            };
            return Some(self.execute_kv_command(query, &cmd));
        }
        if rest_bytes.len() > 4 && rest_bytes[..4].eq_ignore_ascii_case(b"PUT ") {
            let body = rest[4..].trim();
            let eq_pos = body.find('=')?;
            let target = body[..eq_pos].trim();
            let (collection, key) = parse_simple_kv_target(target)?;
            let val_part = body[eq_pos + 1..].trim();
            if val_part.len() >= 2 && val_part.starts_with('\'') && val_part.ends_with('\'') {
                let inner = &val_part[1..val_part.len() - 1];
                if !inner.contains('\'') && !inner.contains('\\') {
                    if let Err(err) = self.checkpoint_before_statement_for(
                        super::memory_admission::WritePaceScope::Collection(collection),
                    ) {
                        return Some(Err(err));
                    }
                    let cmd = reddb_rql::ast::KvCommand::Put {
                        model: crate::catalog::CollectionModel::KV,
                        collection: collection.to_string(),
                        key: key.to_string(),
                        value: Value::text(inner.to_string()),
                        ttl_ms: None,
                        tags: Vec::new(),
                        if_not_exists: false,
                    };
                    return Some(self.execute_kv_command(query, &cmd));
                }
            }
        }
        None
    }

    /// Zero-parse shard-key extraction for cluster routing (`M-08` Part 3B).
    ///
    /// Reuses the compiled DDL-epoch-validated [`FastParamInsertPlan`] and
    /// [`FastPointLookupPlan`] caches (plus simple `KV GET`/`KV PUT` target
    /// parsing) so cluster routers and owners skip full `parse_multi` +
    /// `user_params::bind` + AST cloning on hot single-key SQL/KV operations
    /// and execute straight on `try_fast_param_insert` / `try_fast_param_indexed_lookup`.
    pub(crate) fn try_classify_cluster_fast_key<F>(
        &self,
        sql: &str,
        params: &[Value],
        shard_col_lookup: &F,
    ) -> Option<ClusterFastKey>
    where
        F: Fn(&str) -> String,
    {
        let trimmed = sql.trim_start();
        let bytes = trimmed.as_bytes();
        if !params.is_empty() && bytes.len() >= 12 && bytes[..6].eq_ignore_ascii_case(b"INSERT") {
            let plan = self.resolve_fast_param_insert_plan(sql)?;
            if params.len() != plan.expected_param_count {
                return None;
            }
            let shard_col = shard_col_lookup(&plan.table);
            if shard_col == "__doc_id" {
                return None;
            }
            let col_idx = plan
                .given_columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(&shard_col))?;
            let value = match plan.cells.get(col_idx)? {
                FastInsertCell::Param(idx) => params.get(*idx)?.clone(),
                FastInsertCell::Literal(val) => val.clone(),
            };
            return Some(ClusterFastKey::TableValue {
                table: plan.table.clone(),
                value,
                is_write: true,
            });
        }

        if bytes.len() >= 16 && bytes[..6].eq_ignore_ascii_case(b"SELECT") {
            if params.len() == 1 {
                let plan = self.resolve_fast_point_lookup_plan(sql)?;
                let shard_col = shard_col_lookup(&plan.table);
                if plan
                    .filter_column_name()
                    .is_some_and(|c| c.eq_ignore_ascii_case(&shard_col))
                {
                    return Some(ClusterFastKey::TableValue {
                        table: plan.table.clone(),
                        value: params[0].clone(),
                        is_write: false,
                    });
                }
                return None;
            }
            if params.is_empty() {
                let (template, literal_val) = split_trailing_int_eq_literal(sql)?;
                let plan = self.resolve_fast_point_lookup_plan(&template)?;
                let shard_col = shard_col_lookup(&plan.table);
                if plan
                    .filter_column_name()
                    .is_some_and(|c| c.eq_ignore_ascii_case(&shard_col))
                {
                    return Some(ClusterFastKey::TableValue {
                        table: plan.table.clone(),
                        value: literal_val,
                        is_write: false,
                    });
                }
                return None;
            }
        }

        if params.is_empty() && bytes.len() >= 9 && bytes[..3].eq_ignore_ascii_case(b"KV ") {
            let clean = trimmed.trim().trim_end_matches(';').trim_end();
            if clean.contains(';') {
                return None;
            }
            let rest = clean[3..].trim_start();
            let rest_bytes = rest.as_bytes();
            if rest_bytes.len() > 4 && rest_bytes[..4].eq_ignore_ascii_case(b"GET ") {
                let (collection, key) = parse_simple_kv_target(rest[4..].trim())?;
                return Some(ClusterFastKey::KvKey {
                    collection: collection.to_string(),
                    key: key.to_string(),
                    is_write: false,
                });
            }
            if rest_bytes.len() > 4 && rest_bytes[..4].eq_ignore_ascii_case(b"PUT ") {
                let body = rest[4..].trim();
                let eq_pos = body.find('=')?;
                let (collection, key) = parse_simple_kv_target(body[..eq_pos].trim())?;
                let val_part = body[eq_pos + 1..].trim();
                if val_part.len() >= 2 && val_part.starts_with('\'') && val_part.ends_with('\'') {
                    let inner = &val_part[1..val_part.len() - 1];
                    if !inner.contains('\'') && !inner.contains('\\') {
                        return Some(ClusterFastKey::KvKey {
                            collection: collection.to_string(),
                            key: key.to_string(),
                            is_write: true,
                        });
                    }
                }
            }
        }

        None
    }

    /// Compiled zero-AST-clone fast path for single-equality hash-indexed point lookups:
    /// `SELECT <cols> FROM <table> WHERE <indexed_col> = $1 [LIMIT N]`.
    ///
    /// Bypasses per-call AST cloning, `StatementExecutionFrame` allocation, and
    /// `SnapshotManager::state.write()` horizon locks while preserving MVCC visibility,
    /// schema/DDL invalidation, cancellation, RLS, IAM/auth, tenant isolation, and
    /// exact hash-collision verification.
    /// Non-blocking microsecond point-lookup dispatcher for RedWire's direct
    /// Tokio loop. Returns `Some(result)` ONLY when a lock-free / resident fast
    /// point lookup completes in-place; returns `None` immediately on any
    /// miss/fallback so the caller offloads full SQL execution to
    /// `spawn_blocking` without ever stalling a Tokio I/O reactor worker.
    pub(crate) fn try_fast_point_select_inline(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if self.db().store().save_holds_writers() {
            return None;
        }
        if params.is_empty() {
            if let Some(result) = self.try_fast_entity_lookup(query) {
                return Some(result);
            }
            if let Some(result) = self.try_fast_literal_indexed_lookup(query) {
                return Some(result);
            }
            return self.try_fast_literal_in_lookup(query);
        }
        self.try_fast_param_indexed_lookup(query, params)
    }

    pub(crate) fn try_fast_param_indexed_lookup(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.len() != 1 {
            return None;
        }
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let plan = self.resolve_fast_point_lookup_plan(query)?;
        self.execute_fast_point_lookup_plan(query, &plan, &params[0])
    }

    /// Ad-hoc SQL companion to [`Self::try_fast_param_indexed_lookup`] for
    /// `SELECT <cols> FROM <table> WHERE <indexed_col> = <integer>`.
    pub(crate) fn try_fast_literal_indexed_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let (template, literal_val) = split_trailing_int_eq_literal(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        self.execute_fast_point_lookup_plan(query, &plan, &literal_val)
    }

    /// Compiled zero-AST-clone fast path for 3-parameter indexed range pagination:
    /// `SELECT <cols> FROM <table> WHERE <eq_col> = $p1 AND <range_col> BETWEEN $p2 AND $p3
    ///  [ORDER BY <range_col> [ASC|DESC] [, <tie_col> [ASC|DESC]]] LIMIT L [OFFSET O]`.
    pub(crate) fn try_fast_param_range_limit_lookup(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.len() != 3 {
            return None;
        }
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let plan = self.resolve_fast_range_limit_plan(query)?;
        self.execute_fast_range_limit_plan(query, &plan, params)
    }

    /// Ad-hoc SQL fast path for `SELECT <cols> FROM <table> WHERE <indexed_col> IN (<i1>, ...)`.
    /// Reuses [`FastPointLookupPlan`] compilation & DDL-epoch caching while probing the
    /// resident hash index in a single lock acquisition and single pass.
    pub(crate) fn try_fast_literal_in_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let (template, mut ints) = split_trailing_int_in_literals(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        ints.sort_unstable();
        ints.dedup();
        self.execute_fast_int_in_lookup_plan(query, &plan, &ints)
    }

    /// Nothing about this session changes what a statement does or may do,
    /// apart from a login.
    #[inline]
    fn fast_path_session_is_plain(&self, conn_id: u64) -> bool {
        !(has_scope_override_active()
            || self.inner.query_audit.has_rules()
            || self.resource_limits().read_execution_limits_enabled()
            || crate::runtime::function_budget::stored_function_active()
            || current_tenant().is_some()
            || super::execution_context::anonymous_request_active()
            || self.graph_insert_xid().is_some()
            || self.inner.transaction_state.local_tenant(conn_id).is_some())
    }

    #[inline]
    fn fast_path_base_context_eligible(&self, conn_id: u64) -> bool {
        if !self.fast_path_session_is_plain(conn_id) || current_auth_identity().is_some() {
            return false;
        }
        if self
            .inner
            .auth_store_present
            .load(std::sync::atomic::Ordering::Acquire)
            && self
                .inner
                .auth_store
                .read()
                .as_ref()
                .is_some_and(|auth| auth.iam_authorization_enabled())
        {
            return false;
        }
        true
    }

    /// The same for a write by key, which a caller with a login may also send.
    /// Its plan must ask `caller_may_write` at every execution. Reads must not
    /// use this: nothing on their short way applies policies or masks.
    #[inline]
    fn fast_write_context_eligible(&self, conn_id: u64) -> bool {
        #[cfg(test)]
        if SHORT_WRITES_OFF.get() {
            return false;
        }
        if current_auth_identity().is_none() {
            return self.fast_path_base_context_eligible(conn_id);
        }
        self.fast_path_session_is_plain(conn_id)
            && super::execution_context::current_auth_principal()
                .is_some_and(|user| user.tenant.is_none())
    }

    /// Whether the caller may run `statement`, a write to `table`, on the short
    /// way. These are the checks of the full executor, called again for every
    /// execution, so a right that was taken away counts at once. Whatever they
    /// refuse goes to the full executor, which answers with the error.
    ///
    /// `values` are the ones that `statement` has only parameters for.
    ///
    /// Call it with the statement lock held and the plan's `ddl_epoch`
    /// compared, and before anything looks for the row.
    fn caller_may_write<'a>(
        &self,
        table: &str,
        statement: Option<&QueryExpr>,
        values: impl Iterator<Item = &'a Value>,
    ) -> bool {
        let Some((_, role)) = current_auth_identity() else {
            return true;
        };
        let Some(statement) = statement else {
            return false;
        };
        super::statement_frame::Privilege::Write.is_satisfied_by(role)
            && !self.has_masked_tables()
            && !self.is_rls_enabled(table)
            && self
                .validate_model_operations_before_auth(statement)
                .is_ok()
            && self.check_query_privilege(statement).is_ok()
            && match statement {
                QueryExpr::Insert(insert) => self.check_insert_column_policy(insert).is_ok(),
                _ => true,
            }
            && !self.values_need_check(statement, values)
    }

    #[inline]
    pub(crate) fn fast_point_lookup_context_eligible(&self) -> bool {
        let conn_id = current_connection_id();
        !self.inner.transaction_state.in_transaction(conn_id)
            && self.fast_path_base_context_eligible(conn_id)
    }

    #[inline]
    fn fast_param_insert_context_eligible(&self) -> bool {
        let conn_id = current_connection_id();
        if !self.fast_write_context_eligible(conn_id)
            || super::execution_context::VisitorInsert::active()
            || crate::storage::UnifiedStore::deferred_store_wal_capture_active()
        {
            return false;
        }
        #[cfg(test)]
        if self.index_store_ref().mutation_hook.lock().is_some() {
            return false;
        }
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some()
            && !crate::cluster::live_coordinator::in_cluster_local_exec()
        {
            return false;
        }
        true
    }

    #[inline]
    fn fast_param_update_context_eligible(&self) -> bool {
        // An UPDATE in a transaction needs its snapshot and its undo record.
        !self
            .inner
            .transaction_state
            .in_transaction(current_connection_id())
            && self.fast_param_insert_context_eligible()
    }

    /// Statement lock for writes that run without a `StatementExecutionFrame`,
    /// under the same rules as `StatementExecutionFrame::acquire_intent_locks`.
    /// Hold it from before the schema is read until the write is published, so
    /// `ALTER`/`DROP` never run in between. `None` means that DDL holds or awaits
    /// a lock: use the full executor, which waits for it.
    #[inline]
    fn try_fast_write_lock(&self) -> Option<Option<crate::runtime::locking::LockerGuard>> {
        if !self.config_bool("concurrency.locking.enabled", true) {
            return Some(None);
        }
        crate::runtime::locking::LockerGuard::try_fast_intent(self.inner.lock_manager.clone(), 2)
            .map(Some)
    }

    #[inline]
    fn runtime_cache_id(&self) -> u64 {
        self.inner.runtime_cache_id
    }

    fn resolve_fast_point_lookup_plan(&self, template: &str) -> Option<Arc<FastPointLookupPlan>> {
        let epoch = self.ddl_epoch();
        let rt_id = self.runtime_cache_id();
        if let Some(hit) = TLS_POINT_LOOKUP_PLANS.with(|c| c.borrow().get(rt_id, epoch, template)) {
            return hit;
        }
        {
            let cache = self.inner.fast_point_lookup_cache.read();
            if let Some(entry) = cache.get(template) {
                if entry.epoch == epoch {
                    let plan = entry.plan.clone();
                    TLS_POINT_LOOKUP_PLANS
                        .with(|c| c.borrow_mut().insert(rt_id, epoch, template, plan.as_ref()));
                    return plan;
                }
            }
        }
        self.resolve_fast_point_lookup_plan_uncached(template, epoch, rt_id)
            .unwrap_or_default()
    }

    /// Resolve a compiled point-lookup plan, preserving the distinction between:
    /// - `Ok(Some(plan))` — compiled & cached for `epoch`
    /// - `Ok(None)` — permanently ineligible for `epoch` (negatively cached)
    /// - `Err(())` — transient state (e.g. collection empty before first insert),
    ///   NOT negatively cached so callers can retry on subsequent executions.
    fn resolve_fast_point_lookup_plan_uncached(
        &self,
        template: &str,
        epoch: u64,
        rt_id: u64,
    ) -> Result<Option<Arc<FastPointLookupPlan>>, ()> {
        enum CompileOutcome {
            Eligible(Arc<FastPointLookupPlan>),
            Ineligible,
            RetryLater,
        }
        let outcome = match self.compile_fast_point_lookup_plan(template, epoch, rt_id) {
            Some(Ok(plan)) => CompileOutcome::Eligible(plan),
            Some(Err(())) => CompileOutcome::RetryLater,
            None => CompileOutcome::Ineligible,
        };
        match outcome {
            CompileOutcome::RetryLater => Err(()),
            CompileOutcome::Eligible(plan) => {
                let mut cache = self.inner.fast_point_lookup_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
                    cache.clear();
                }
                cache.insert(
                    template.to_string(),
                    FastPointLookupCacheEntry {
                        epoch,
                        plan: Some(Arc::clone(&plan)),
                    },
                );
                TLS_POINT_LOOKUP_PLANS
                    .with(|c| c.borrow_mut().insert(rt_id, epoch, template, Some(&plan)));
                Ok(Some(plan))
            }
            CompileOutcome::Ineligible => {
                let mut cache = self.inner.fast_point_lookup_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
                    cache.clear();
                }
                cache.insert(
                    template.to_string(),
                    FastPointLookupCacheEntry { epoch, plan: None },
                );
                TLS_POINT_LOOKUP_PLANS
                    .with(|c| c.borrow_mut().insert(rt_id, epoch, template, None));
                Ok(None)
            }
        }
    }

    /// Resolve and cache a DDL-epoch-pinned opaque fast-select token for a
    /// prepared SQL point lookup (`TABLE` or `DOCUMENT`).
    ///
    /// - `Ok(Some((ddl_epoch, token)))`: eligible for direct typed binary execution.
    /// - `Ok(None)`: ineligible at the current `ddl_epoch` (use full SQL executor).
    /// - `Err(())`: transient runtime state (e.g., empty collection before first
    ///   insert); caller should keep the cache unresolved and retry on next step.
    // `Err(())` only means "not ready yet, ask again"; there is no cause to report.
    #[allow(clippy::result_unit_err)]
    pub fn resolve_prepared_fast_select_token(
        &self,
        sql: &str,
    ) -> Result<Option<(u64, Arc<dyn std::any::Any + Send + Sync>)>, ()> {
        let trimmed = sql.trim_start();
        if trimmed.len() < 16 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") {
            return Ok(None);
        }
        let epoch = self.ddl_epoch();
        let rt_id = self.runtime_cache_id();
        if let Some(hit) = TLS_POINT_LOOKUP_PLANS.with(|c| c.borrow().get(rt_id, epoch, sql)) {
            return Ok(hit.map(|plan| {
                let plan_epoch = plan.ddl_epoch;
                let token: Arc<dyn std::any::Any + Send + Sync> = plan;
                (plan_epoch, token)
            }));
        }
        {
            let cache = self.inner.fast_point_lookup_cache.read();
            if let Some(entry) = cache.get(sql) {
                if entry.epoch == epoch {
                    let plan = entry.plan.clone();
                    TLS_POINT_LOOKUP_PLANS
                        .with(|c| c.borrow_mut().insert(rt_id, epoch, sql, plan.as_ref()));
                    return Ok(plan.map(|plan| {
                        let plan_epoch = plan.ddl_epoch;
                        let token: Arc<dyn std::any::Any + Send + Sync> = plan;
                        (plan_epoch, token)
                    }));
                }
            }
        }
        match self.resolve_fast_point_lookup_plan_uncached(sql, epoch, rt_id)? {
            Some(plan) => {
                let plan_epoch = plan.ddl_epoch;
                let token: Arc<dyn std::any::Any + Send + Sync> = plan;
                Ok(Some((plan_epoch, token)))
            }
            None => Ok(None),
        }
    }

    /// Execute a prepared fast-select token returned by
    /// [`Self::resolve_prepared_fast_select_token`] directly on the typed binary
    /// point-lookup path (`TABLE` or `DOCUMENT`), returning
    /// `Some(Ok((columns, rows, is_document)))` with zero SQL parsing, zero
    /// `RuntimeQueryResult` / `UnifiedRecord` boxing, and zero JSON round-trips.
    ///
    /// Returns `None` whenever the token is stale (`ddl_epoch` or runtime mismatch),
    /// parameter count mismatches, an explicit transaction is active, or any
    /// security/masking/RLS/TTL/schema/fallback condition requires the full SQL
    /// executor.
    pub fn try_execute_prepared_fast_select_token(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        params: &[Value],
    ) -> Option<RedDBResult<(Arc<[Arc<str>]>, Vec<Vec<Value>>, bool)>> {
        if params.len() != 1 || !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let plan = token.downcast_ref::<FastPointLookupPlan>()?;
        if plan.runtime_id != self.runtime_cache_id() || plan.ddl_epoch != self.ddl_epoch() {
            return None;
        }
        let (rows, _scanned) = self.execute_fast_point_lookup_core(
            plan,
            &params[0],
            plan.out_col_names.len(),
            |_entity, _row, values| values,
        )?;
        Some(Ok((
            Arc::clone(&plan.out_col_names),
            rows,
            plan.is_document(),
        )))
    }

    /// Returns `Some(Ok(plan))` if eligible, `Some(Err(()))` if runtime state (e.g.
    /// empty table before first insert) is transient and should not be negatively
    /// cached, or `None` if the query shape is permanently ineligible for this DDL epoch.
    fn compile_fast_point_lookup_plan(
        &self,
        template: &str,
        ddl_epoch: u64,
        runtime_id: u64,
    ) -> Option<Result<Arc<FastPointLookupPlan>, ()>> {
        let trimmed = template.trim();
        let head = trimmed.get(..6)?;
        if !head.eq_ignore_ascii_case("SELECT") {
            return None;
        }
        let parsed = reddb_rql::modes::parse_multi(template).ok()?;
        let QueryExpr::Table(tq) = parsed else {
            return None;
        };
        if !matches!(tq.source, None | Some(TableSource::Name(_))) {
            return None;
        }
        if tq.table.is_empty()
            || tq.table.eq_ignore_ascii_case("any")
            || tq.table.starts_with("red.")
            || tq.table.starts_with("information_schema.")
            || tq.table.starts_with("pg_")
        {
            return None;
        }
        if !tq.group_by.is_empty()
            || !tq.group_by_exprs.is_empty()
            || tq.having.is_some()
            || tq.having_expr.is_some()
            || !tq.order_by.is_empty()
            || tq.offset.is_some()
            || tq.offset_param.is_some()
            || tq.limit_param.is_some()
            || tq.distinct
            || !tq.distinct_on.is_empty()
            || tq.expand.is_some()
            || tq.as_of.is_some()
            || tq.sessionize.is_some()
            || !tq.grouping_sets.is_empty()
        {
            return None;
        }
        if matches!(tq.limit, Some(0)) {
            return None;
        }
        if self.inner.views.read().contains_key(&tq.table)
            || self.inner.foreign_tables.is_foreign_table(&tq.table)
            || self.is_rls_enabled(&tq.table)
            || self.has_active_masking_for(&tq.table)
            || self.vcs_is_versioned(&tq.table).unwrap_or(true)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(&tq.table)
        {
            return None;
        }

        // Verify the WHERE clause is strictly `<field> = $1` (or `$1 = <field>`).
        let table_name = tq.table.as_str();
        let table_alias = tq.alias.as_deref();
        let matches_table = |qualifier: &str| -> bool {
            qualifier.is_empty() || qualifier == table_name || table_alias == Some(qualifier)
        };
        let (filter_qualifier, filter_raw_col) = if let Some(expr) = tq.where_expr.as_ref() {
            match expr {
                Expr::BinaryOp {
                    op: BinOp::Eq,
                    lhs,
                    rhs,
                    ..
                } => match (lhs.as_ref(), rhs.as_ref()) {
                    (
                        Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        },
                        Expr::Parameter { index: 0, .. },
                    )
                    | (
                        Expr::Parameter { index: 0, .. },
                        Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        },
                    ) => (table.as_str(), column.as_str()),
                    _ => return None,
                },
                _ => return None,
            }
        } else if let Some(Filter::Compare { .. }) = effective_table_filter(&tq) {
            return None;
        } else {
            return None;
        };

        // Ensure no other parameters appear in SELECT items.
        if tq
            .select_items
            .iter()
            .any(|item| matches!(item, reddb_rql::ast::SelectItem::Expr { expr, .. } if reddb_rql::sql_lowering::expr_contains_parameter(expr)))
        {
            return None;
        }

        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&tq.table)?;
        let projections = effective_table_projections(&tq);
        if projections.is_empty() {
            return None;
        }
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(&tq.table) else {
            return Some(Err(()));
        };
        let idx_store = self.index_store_ref();
        let has_explicit_retention = contract.retention_column.is_some();

        if contract.declared_model == crate::catalog::CollectionModel::Document {
            if contract
                .declared_columns
                .iter()
                .any(|c| c.data_type.eq_ignore_ascii_case("secret") || c.masking.is_some())
            {
                return None;
            }
            let filter_field_ref = FieldRef::TableColumn {
                table: filter_qualifier.to_string(),
                column: filter_raw_col.to_string(),
            };
            let filter_col_name = if matches_table(filter_qualifier) {
                if filter_raw_col.is_empty() || filter_raw_col.starts_with('_') {
                    return None;
                }
                filter_raw_col.to_string()
            } else {
                if filter_qualifier.starts_with('_') || filter_raw_col.is_empty() {
                    return None;
                }
                format!("{filter_qualifier}.{filter_raw_col}")
            };

            let mut root_names: Vec<String> = Vec::new();
            let filter_field = classify_fast_doc_field(
                &filter_field_ref,
                table_name,
                table_alias,
                &mut root_names,
                false,
            )?;

            let idx = idx_store.find_hash_index_for_column(&tq.table, &filter_col_name)?;
            let hash_index_name: Arc<str> = Arc::from(idx.hash_lookup_name().as_ref());
            let hash_index_gen = idx_store.hash.topology_generation();
            let Some(hash_index) = idx_store.hash.index_handle(&tq.table, &hash_index_name) else {
                return Some(Err(()));
            };
            let (collection_mutation, unscoped_mutation) =
                idx_store.collection_mutation_handles(&tq.table);

            let mut out_columns = Vec::with_capacity(projections.len());
            let mut out_fields = Vec::with_capacity(projections.len());
            for proj in &projections {
                match proj {
                    Projection::All => return None,
                    Projection::Column(col)
                        if !col.starts_with("LIT:") && !col.starts_with('_') =>
                    {
                        let field_ref = FieldRef::TableColumn {
                            table: String::new(),
                            column: col.clone(),
                        };
                        let spec = classify_fast_doc_field(
                            &field_ref,
                            table_name,
                            table_alias,
                            &mut root_names,
                            true,
                        )?;
                        out_columns.push(col.clone());
                        out_fields.push(spec);
                    }
                    Projection::Alias(col, alias)
                        if !col.starts_with("LIT:") && !col.starts_with('_') =>
                    {
                        let field_ref = FieldRef::TableColumn {
                            table: String::new(),
                            column: col.clone(),
                        };
                        let spec = classify_fast_doc_field(
                            &field_ref,
                            table_name,
                            table_alias,
                            &mut root_names,
                            true,
                        )?;
                        out_columns.push(alias.clone());
                        out_fields.push(spec);
                    }
                    Projection::Field(field_ref @ FieldRef::TableColumn { column, .. }, alias)
                        if !column.starts_with('_') =>
                    {
                        let spec = classify_fast_doc_field(
                            field_ref,
                            table_name,
                            table_alias,
                            &mut root_names,
                            true,
                        )?;
                        let label = alias
                            .clone()
                            .unwrap_or_else(|| reddb_engine::query::labels::projection_name(proj));
                        out_columns.push(label);
                        out_fields.push(spec);
                    }
                    _ => return None,
                }
            }
            let (out_schema, out_has_rid_column) =
                fast_output_schema(&projections, &mut out_columns, |idx| {
                    matches!(out_fields.get(idx), Some(FastDocFieldSpec::LogicalId))
                })?;
            let out_col_names: Arc<[Arc<str>]> = out_columns
                .iter()
                .map(|c| Arc::from(c.as_str()))
                .collect::<Vec<_>>()
                .into();

            return Some(Ok(Arc::new(FastPointLookupPlan {
                runtime_id,
                ddl_epoch,
                table: tq.table,
                hash_index_name,
                is_unique_index: idx.unique,
                source: FastPointLookupSource::Document {
                    filter_col_name,
                    root_names,
                    filter_field,
                    out_fields,
                },
                filter_col_type: None,
                out_columns,
                out_col_names,
                out_schema,
                out_has_rid_column,
                limit: tq.limit.map(|l| l as usize),
                manager,
                hash_index,
                hash_index_gen,
                collection_mutation,
                unscoped_mutation,
                has_explicit_retention,
            })));
        }

        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.declared_columns.is_empty()
            || contract.declared_columns.iter().any(|c| {
                c.data_type.eq_ignore_ascii_case("secret")
                    || c.masking.is_some()
                    || c.generated.as_ref().is_some_and(|expr| expr.is_virtual())
            })
        {
            return None;
        }
        if !matches_table(filter_qualifier)
            || filter_raw_col.contains('.')
            || filter_raw_col.starts_with('_')
        {
            return None;
        }
        let filter_col = filter_raw_col.to_string();

        let row_schema = manager.column_schema().unwrap_or_else(|| {
            Arc::new(
                contract
                    .declared_columns
                    .iter()
                    .map(|c| c.name.clone())
                    .collect(),
            )
        });
        let filter_col_idx = row_schema.iter().position(|c| c == &filter_col)?;
        let filter_col_type = contract
            .declared_columns
            .iter()
            .find(|c| c.name == filter_col)
            .and_then(|c| {
                DataType::from_sql_name(&c.data_type)
                    .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
            });

        let idx = idx_store.find_hash_index_for_column(&tq.table, &filter_col)?;
        let hash_index_name: Arc<str> = Arc::from(idx.hash_lookup_name().as_ref());
        let hash_index_gen = idx_store.hash.topology_generation();
        let Some(hash_index) = idx_store.hash.index_handle(&tq.table, &hash_index_name) else {
            return Some(Err(()));
        };
        let (collection_mutation, unscoped_mutation) =
            idx_store.collection_mutation_handles(&tq.table);
        let schema_epoch = manager.column_schema_epoch();
        let is_unique_column = idx.unique
            || contract.table_def.as_ref().is_some_and(|td| {
                (td.primary_key.len() == 1 && td.primary_key[0] == filter_col)
                    || td.constraints.iter().any(|c| {
                        matches!(
                            c.constraint_type,
                            reddb_types::table::ConstraintType::PrimaryKey
                                | reddb_types::table::ConstraintType::Unique
                        ) && c.columns.len() == 1
                            && c.columns[0] == filter_col
                    })
                    || td
                        .indexes
                        .iter()
                        .any(|i| i.unique && i.columns.len() == 1 && i.columns[0] == filter_col)
            });

        let mut out_columns = Vec::with_capacity(projections.len());
        let mut out_col_indices = Vec::with_capacity(projections.len());
        for proj in &projections {
            match proj {
                Projection::All => {
                    for (si, col_name) in row_schema.iter().enumerate() {
                        out_columns.push(col_name.clone());
                        out_col_indices.push(FastTableOutColumn::RowCol(si));
                    }
                }
                Projection::Column(col)
                    if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
                {
                    let out_col = resolve_fast_table_out_column(&row_schema, col)?;
                    out_columns.push(col.clone());
                    out_col_indices.push(out_col);
                }
                Projection::Alias(col, alias)
                    if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
                {
                    let out_col = resolve_fast_table_out_column(&row_schema, col)?;
                    out_columns.push(alias.clone());
                    out_col_indices.push(out_col);
                }
                Projection::Field(FieldRef::TableColumn { table, column }, alias)
                    if matches_table(table)
                        && !column.contains('.')
                        && !column.starts_with('_') =>
                {
                    let out_col = resolve_fast_table_out_column(&row_schema, column)?;
                    let label = alias
                        .clone()
                        .unwrap_or_else(|| reddb_engine::query::labels::projection_name(proj));
                    out_columns.push(label);
                    out_col_indices.push(out_col);
                }
                _ => return None,
            }
        }
        let user_col_count = out_columns.len();
        let (out_schema, out_has_rid_column) =
            fast_output_schema(&projections, &mut out_columns, |idx| {
                matches!(out_col_indices.get(idx), Some(FastTableOutColumn::Rid))
            })?;
        let out_col_names: Arc<[Arc<str>]> = out_columns[..user_col_count]
            .iter()
            .map(|c| Arc::from(c.as_str()))
            .collect::<Vec<_>>()
            .into();
        let projects_all = matches!(projections.as_slice(), [Projection::All]);

        Some(Ok(Arc::new(FastPointLookupPlan {
            runtime_id,
            ddl_epoch,
            table: tq.table,
            hash_index_name,
            is_unique_index: is_unique_column,
            source: FastPointLookupSource::Table {
                filter_col_idx,
                out_col_indices,
                expected_row_schema: row_schema,
                projects_all,
                schema_epoch,
            },
            filter_col_type,
            out_columns,
            out_col_names,
            out_schema,
            out_has_rid_column,
            limit: tq.limit.map(|l| l as usize),
            manager,
            hash_index,
            hash_index_gen,
            collection_mutation,
            unscoped_mutation,
            has_explicit_retention,
        })))
    }

    fn execute_fast_point_lookup_plan(
        &self,
        query: &str,
        plan: &FastPointLookupPlan,
        raw_param: &Value,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let (records, scanned) = self.execute_fast_point_lookup_core(
            plan,
            raw_param,
            plan.out_schema.len(),
            |entity, row, values| {
                fast_projected_table_row(
                    entity,
                    row,
                    Arc::clone(&plan.out_schema),
                    values,
                    plan.out_has_rid_column,
                )
            },
        )?;

        Some(Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "runtime-table",
            result: crate::storage::query::unified::UnifiedResult {
                columns: plan.out_columns.clone(),
                records,
                stats: crate::storage::query::unified::QueryStats {
                    rows_scanned: scanned,
                    ..Default::default()
                },
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }))
    }

    fn execute_fast_point_lookup_core<T, F>(
        &self,
        plan: &FastPointLookupPlan,
        raw_param: &Value,
        values_capacity: usize,
        mut build_row: F,
    ) -> Option<(Vec<T>, u64)>
    where
        F: FnMut(&crate::storage::UnifiedEntity, &crate::storage::RowData, Vec<Value>) -> T,
    {
        if self.is_rls_enabled(&plan.table)
            || self.has_active_masking_for(&plan.table)
            || plan.has_explicit_retention
            || !plan.manager.metadata_expiry_projection_ready()
            || plan.manager.has_any_metadata_expiry_versions()
        {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table) {
            return None;
        }
        let coerced = coerce_point_param(raw_param, plan.filter_col_type)?;
        // A single document hash key can omit equivalent values such as
        // the number 10 and the text "10". Use the same guard as regular SELECT.
        if plan.is_document()
            && !super::query_exec::table::document_hash_value_is_exact(coerced.as_ref())
        {
            return None;
        }
        let key = encode_stack_hash_key(coerced.as_ref())?;

        let manager = &plan.manager;
        if let FastPointLookupSource::Table {
            expected_row_schema,
            schema_epoch,
            ..
        } = &plan.source
        {
            if manager.column_schema_epoch() != *schema_epoch {
                if let Some(current_schema) = manager.column_schema() {
                    if !Arc::ptr_eq(&current_schema, expected_row_schema)
                        && current_schema.as_slice() != expected_row_schema.as_slice()
                    {
                        return None;
                    }
                }
            }
        }

        let snap_mgr = self.snapshot_manager();
        let row_limit = plan.limit.unwrap_or(usize::MAX);
        // `has_explicit_retention == false`, `metadata_expiry_projection_ready == true`,
        // and `scheduled_metadata_expiry_count() == 0` above guarantee no TTL/retention
        // expiry applies to this collection, avoiding 3x `db.snapshot()` + `contracts.read()`.
        let mut project_entity = |entity: &crate::storage::UnifiedEntity| -> Result<Option<T>, ()> {
            let Some(visible) = snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax)
            else {
                return Err(());
            };
            if !visible {
                return Ok(None);
            }
            let Some(row) = entity.data.as_row() else {
                return Err(());
            };
            match &plan.source {
                FastPointLookupSource::Table {
                    filter_col_idx,
                    out_col_indices,
                    expected_row_schema,
                    projects_all,
                    ..
                } => {
                    if *projects_all && row_has_extra_named_fields(row, expected_row_schema) {
                        return Err(());
                    }
                    let Some(filter_val) = row_col_val(row, expected_row_schema, *filter_col_idx)
                    else {
                        return Err(());
                    };
                    if !crate::runtime::join_filter::compare_runtime_values(
                        filter_val,
                        coerced.as_ref(),
                        CompareOp::Eq,
                    ) {
                        return Ok(None);
                    }
                    let mut values = Vec::with_capacity(values_capacity);
                    for &out_col in out_col_indices {
                        let Some(v) =
                            read_fast_table_out_column(entity, row, expected_row_schema, out_col)
                        else {
                            return Err(());
                        };
                        values.push(v);
                    }
                    Ok(Some(build_row(entity, row, values)))
                }
                FastPointLookupSource::Document {
                    root_names,
                    filter_field,
                    out_fields,
                    ..
                } => {
                    let body = match borrow_fast_doc_body(entity, row) {
                        FastDocBody::Body(body) => body,
                        FastDocBody::ModerationHidden => return Ok(None),
                        FastDocBody::Fallback => return Err(()),
                    };
                    let mut root_strs = [""; FAST_DOC_MAX_ROOTS];
                    let root_len = root_names.len();
                    for (slot, name) in root_strs.iter_mut().zip(root_names.iter()) {
                        *slot = name.as_str();
                    }
                    let mut offsets = [None; FAST_DOC_MAX_ROOTS];
                    if reddb_types::document_body_codec::resolve_field_offsets_last_wins(
                        body,
                        None,
                        &root_strs[..root_len],
                        &mut offsets[..root_len],
                    )
                    .is_err()
                    {
                        return Err(());
                    }
                    let filter_matched = fast_doc_field_equals(
                        filter_field,
                        body,
                        entity,
                        &plan.table,
                        &offsets[..root_len],
                        coerced.as_ref(),
                    )?;
                    if !filter_matched {
                        return Ok(None);
                    }
                    let mut values = Vec::with_capacity(values_capacity);
                    for spec in out_fields {
                        let val = resolve_fast_doc_field_owned(
                            spec,
                            body,
                            entity,
                            &plan.table,
                            &offsets[..root_len],
                        )?;
                        values.push(val);
                    }
                    Ok(Some(build_row(entity, row, values)))
                }
            }
        };

        // For unique-key point reads during a concurrent hot-row UPDATE, an
        // in-place `replace_entity_id` swap completes within a few microseconds
        // after `commit()`. Retry briefly if we observe an empty unique result
        // during an active indexed mutation rather than falling back straight
        // to the snapshot/await_real_writers slow path.
        let max_attempts = if plan.is_unique_index { 4usize } else { 1usize };
        let mut records: Vec<T> = Vec::new();
        let mut scanned = 0u64;
        let use_cached_hash = idx_store.hash.topology_generation() == plan.hash_index_gen;

        for attempt in 0..max_attempts {
            // For non-unique indexes, a concurrent native insert may already be
            // visible in storage while its hash posting is still pending, so a
            // partial result could miss that row. For unique indexes, however,
            // finding THE visible unique row proves no other row for that key
            // can be visible at the same linearization instant — we only need
            // to check mutation state on a unique-key MISS.
            let gen_before = if !plan.is_unique_index {
                if plan.collection_mutation.has_pending_inserts() {
                    return None;
                }
                plan.collection_mutation
                    .generation()
                    .wrapping_add(plan.unscoped_mutation.generation())
            } else if attempt > 0 {
                plan.collection_mutation
                    .generation()
                    .wrapping_add(plan.unscoped_mutation.generation())
            } else {
                0
            };

            // Copy candidate EntityIds out under the hash-index shard read lock
            // so we never nest segment locks inside hash-index locks. Stack array
            // handles up to 4 candidates (covers 99.99% of PK lookups with zero
            // heap allocation). When the hash index is paged (after checkpoint
            // on persistent DBs), probe via `lookup_owned`.
            let mut stack_ids = [crate::storage::unified::EntityId::new(0); 4];
            let mut stack_len = 0usize;
            let mut spill_ids: Option<Vec<crate::storage::unified::EntityId>> = None;
            let mut owned_candidates: Option<crate::storage::unified::hash_index::HashCandidates> =
                None;
            let resident_ok = if use_cached_hash {
                plan.hash_index
                    .lookup_resident_with(key.as_bytes(), |slice| {
                        if slice.len() <= stack_ids.len() {
                            stack_ids[..slice.len()].copy_from_slice(slice);
                            stack_len = slice.len();
                        } else {
                            spill_ids = Some(slice.to_vec());
                        }
                    })
            } else {
                idx_store
                    .hash
                    .lookup_resident_with(
                        &plan.table,
                        &plan.hash_index_name,
                        key.as_bytes(),
                        |slice| {
                            if slice.len() <= stack_ids.len() {
                                stack_ids[..slice.len()].copy_from_slice(slice);
                                stack_len = slice.len();
                            } else {
                                spill_ids = Some(slice.to_vec());
                            }
                        },
                    )
                    .ok()?
            };
            records.clear();
            let mut fallback = false;
            let mut handled_direct_paged = false;
            if resident_ok.is_some() {
                if let Some(v) = spill_ids.as_mut() {
                    if v.len() > 1 {
                        v.sort_unstable();
                    }
                } else if stack_len > 1 {
                    stack_ids[..stack_len].sort_unstable();
                }
            } else {
                // Single-pass published point lookup (`M-14`): probe the cached
                // `Arc<ShardedHashIndex>` directly without acquiring the global
                // `idx_store.hash.indices` read lock and project each verified
                // `&UnifiedEntity` directly without a second `manager.try_get`.
                #[cfg(all(test, not(target_family = "wasm")))]
                let sim_hook_active = self.inner.fast_lookup_sim_hook.lock().is_some();
                #[cfg(not(all(test, not(target_family = "wasm"))))]
                let sim_hook_active = false;

                if use_cached_hash && !sim_hook_active {
                    let direct = plan
                        .hash_index
                        .try_lookup_paged_entities_direct(
                            self,
                            manager.as_ref(),
                            key.as_bytes(),
                            |entity| {
                                if records.len() >= row_limit {
                                    return false;
                                }
                                scanned += 1;
                                match project_entity(entity) {
                                    Ok(Some(rec)) => {
                                        records.push(rec);
                                        !(plan.is_unique_index || records.len() >= row_limit)
                                    }
                                    Ok(None) => true,
                                    Err(()) => {
                                        fallback = true;
                                        false
                                    }
                                }
                            },
                        )
                        .ok()?;
                    if direct.is_some() {
                        handled_direct_paged = true;
                    }
                }
                if !handled_direct_paged {
                    let mut owned = if use_cached_hash {
                        plan.hash_index.lookup_owned_direct(key.as_bytes()).ok()?
                    } else {
                        idx_store
                            .hash
                            .lookup_owned(&plan.table, &plan.hash_index_name, key.as_bytes())
                            .ok()?
                    };
                    if owned.len() > 1 {
                        owned.as_mut_slice().sort_unstable();
                    }
                    owned_candidates = Some(owned);
                }
            }

            if !handled_direct_paged {
                let candidates: &[crate::storage::unified::EntityId] =
                    if let Some(owned) = owned_candidates.as_deref() {
                        owned
                    } else if let Some(v) = spill_ids.as_deref() {
                        v
                    } else {
                        &stack_ids[..stack_len]
                    };

                records.reserve(candidates.len().min(row_limit).min(4));
                #[cfg(all(test, not(target_family = "wasm")))]
                let stale_has_backing_before_loop = manager.has_backing();

                for &id in candidates {
                    if records.len() >= row_limit {
                        break;
                    }
                    #[cfg(all(test, not(target_family = "wasm")))]
                    let _ = self.fast_lookup_sim_arrive(
                        crate::cluster::live_coordinator::deterministic_sim::Point::CandidateReady,
                    );
                    let outcome = if let Some(outcome) = manager.get_with(id, |entity| {
                        scanned += 1;
                        project_entity(entity)
                    }) {
                        // Zero-copy resident borrow: handles both in-memory tables
                        // and backed persistent tables whose hot row is resident in
                        // RAM without cloning the full `UnifiedEntity`.
                        outcome
                    } else {
                        #[cfg(all(test, not(target_family = "wasm")))]
                        {
                            let _ = self.fast_lookup_sim_arrive(
                                crate::cluster::live_coordinator::deterministic_sim::Point::ResidentMiss,
                            );
                            let retry_decision = self.fast_lookup_sim_arrive(
                                crate::cluster::live_coordinator::deterministic_sim::Point::BeforeBackingRetry,
                            );
                            if retry_decision
                                == crate::cluster::live_coordinator::deterministic_sim::Decision::StopBeforeNextStage
                                && !stale_has_backing_before_loop
                            {
                                // M-18 B-34 negative control: reproduces the pre-fix stale
                                // pre-loop `has_backing == false` skip of `manager.try_get`.
                                continue;
                            }
                        }
                        // B-34: never rely on a pre-loop `has_backing` boolean.
                        // A concurrent background checkpoint can drain `growing`/
                        // `sealed` and install `backing` mid-lookup. `manager.try_get`
                        // acquires `backing.read()`, re-checks resident segments, and
                        // reads the newly installed paged base atomically.
                        match manager.try_get(id, usize::MAX) {
                            Ok(Some(entity)) => {
                                scanned += 1;
                                project_entity(&entity)
                            }
                            Ok(None) => continue,
                            Err(_) => Err(()),
                        }
                    };
                    match outcome {
                        Ok(Some(rec)) => {
                            records.push(rec);
                            if plan.is_unique_index {
                                break;
                            }
                        }
                        Ok(None) => {}
                        Err(()) => {
                            fallback = true;
                            break;
                        }
                    }
                }
            }

            if fallback {
                return None;
            }
            // Linearizability invariant: if `plan.is_unique_index` and we found
            // THE MVCC-visible, TTL-visible, filter-verified unique row at
            // `try_autocommit_point_visible`'s linearization instant `t*`, at
            // most one row for this unique key can be visible at `t*`, so
            // concurrent updates to other rows (or later updates to this row)
            // cannot invalidate this result.
            if plan.is_unique_index && !records.is_empty() {
                break;
            }
            let gen_after = plan
                .collection_mutation
                .generation()
                .wrapping_add(plan.unscoped_mutation.generation());
            // Never accept an empty unique-key result on `attempt == 0` without
            // proving `gen_after == gen_before`: if a concurrent hot-row UPDATE
            // ran and completed before this check, `attempt == 1` captures
            // `gen_before` prior to probing and verifies no mutation overlapped.
            let clean_read = snap_mgr.is_idle_for_point_read()
                && !plan.collection_mutation.has_pending_inserts()
                && !plan.collection_mutation.is_active()
                && !plan.unscoped_mutation.is_active()
                && gen_after == gen_before;
            if clean_read {
                break;
            }
            if plan.is_unique_index && attempt + 1 < max_attempts {
                std::thread::yield_now();
                continue;
            }
            return None;
        }

        #[cfg(test)]
        {
            FAST_POINT_LOOKUP_HITS.with(|c| c.set(c.get() + 1));
            let reads = &self.inner.short_ways.reads;
            reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if plan.is_document() {
                FAST_POINT_LOOKUP_DOC_HITS.with(|c| c.set(c.get() + 1));
            }
        }
        Some((records, scanned))
    }

    fn execute_fast_int_in_lookup_plan(
        &self,
        query: &str,
        plan: &FastPointLookupPlan,
        sorted_ints: &[i64],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if sorted_ints.is_empty() {
            return None;
        }
        let FastPointLookupSource::Table {
            filter_col_idx,
            out_col_indices,
            expected_row_schema,
            projects_all,
            ..
        } = &plan.source
        else {
            return None;
        };
        if self.is_rls_enabled(&plan.table)
            || self.has_active_masking_for(&plan.table)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(&plan.table)
        {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table) {
            return None;
        }
        // Only integer/bigint/uint columns can use the direct i64 key path.
        match plan.filter_col_type {
            Some(DataType::Integer | DataType::BigInt) | None => {}
            Some(DataType::UnsignedInteger) => {
                if sorted_ints[0] < 0 {
                    return None;
                }
            }
            _ => return None,
        }
        let store = self.inner.db.snapshot().store();
        let manager = store.get_collection(&plan.table)?;
        if manager.has_backing() {
            return None;
        }
        if let Some(current_schema) = manager.column_schema() {
            if !Arc::ptr_eq(&current_schema, expected_row_schema)
                && current_schema.as_slice() != expected_row_schema.as_slice()
            {
                return None;
            }
        }

        let snap_mgr = self.snapshot_manager();
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);

        // Encode all integer keys on stack (8 bytes each) and probe the hash
        // index under ONE read lock in ONE pass.
        let encoded_keys: Vec<[u8; 8]> = sorted_ints.iter().map(|n| n.to_le_bytes()).collect();
        let mut candidates: Vec<crate::storage::unified::EntityId> =
            Vec::with_capacity(sorted_ints.len());
        let resident_ok = idx_store
            .hash
            .lookup_resident_many_with(
                &plan.table,
                &plan.hash_index_name,
                encoded_keys.iter().map(|k| k.as_slice()),
                |slice| candidates.extend_from_slice(slice),
            )
            .ok()?;
        resident_ok?;
        if candidates.len() > 1 {
            candidates.sort_unstable();
            candidates.dedup();
        }

        let row_limit = plan.limit.unwrap_or(usize::MAX);
        let mut records: Vec<crate::storage::query::unified::UnifiedRecord> =
            Vec::with_capacity(candidates.len().min(row_limit));
        let mut seen_logical: Vec<crate::storage::unified::EntityId> =
            Vec::with_capacity(candidates.len().min(row_limit));
        let mut fallback = false;
        let mut scanned = 0u64;

        manager.for_each_id(&candidates, |_, entity| {
            if fallback || records.len() >= row_limit {
                return;
            }
            scanned += 1;
            let Some(visible) = snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax)
            else {
                fallback = true;
                return;
            };
            if !visible
                || !self
                    .inner
                    .db
                    .snapshot()
                    .entity_visible_at_read(&plan.table, entity)
            {
                return;
            }
            let Some(row) = entity.data.as_row() else {
                fallback = true;
                return;
            };
            if *projects_all && row_has_extra_named_fields(row, expected_row_schema) {
                fallback = true;
                return;
            }
            let Some(filter_val) = row_col_val(row, expected_row_schema, *filter_col_idx) else {
                fallback = true;
                return;
            };
            let Some(col_int) = extract_int_value(filter_val) else {
                return;
            };
            if sorted_ints.binary_search(&col_int).is_err() {
                return;
            }
            let logical = entity.logical_id();
            if seen_logical.contains(&logical) {
                return;
            }
            seen_logical.push(logical);
            let mut values = Vec::with_capacity(plan.out_schema.len());
            for &out_col in out_col_indices {
                let Some(v) = read_fast_table_out_column(entity, row, expected_row_schema, out_col)
                else {
                    fallback = true;
                    return;
                };
                values.push(v);
            }
            records.push(fast_projected_table_row(
                entity,
                row,
                Arc::clone(&plan.out_schema),
                values,
                plan.out_has_rid_column,
            ));
        });

        if fallback || manager.has_backing() {
            return None;
        }
        if (!plan.is_unique_index || records.len() < sorted_ints.len())
            && (!snap_mgr.is_idle_for_point_read()
                || idx_store.indexed_mutation_active_for(&plan.table)
                || idx_store.has_pending_insert_publications(&plan.table))
        {
            return None;
        }
        if idx_store.indexed_mutation_generation_for(&plan.table) != gen_before {
            return None;
        }

        Some(Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "runtime-table",
            result: crate::storage::query::unified::UnifiedResult {
                columns: plan.out_columns.clone(),
                records,
                stats: crate::storage::query::unified::QueryStats {
                    rows_scanned: scanned,
                    ..Default::default()
                },
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }))
    }

    fn resolve_fast_range_limit_plan(&self, template: &str) -> Option<Arc<FastRangeLimitPlan>> {
        let epoch = self.ddl_epoch();
        {
            let cache = self.inner.fast_range_limit_cache.read();
            if let Some(entry) = cache.get(template) {
                if entry.epoch == epoch {
                    return entry.plan.clone();
                }
            }
        }
        enum CompileOutcome {
            Eligible(Arc<FastRangeLimitPlan>),
            Ineligible,
            RetryLater,
        }
        let outcome = match self.compile_fast_range_limit_plan(template) {
            Some(Ok(plan)) => CompileOutcome::Eligible(plan),
            Some(Err(())) => CompileOutcome::RetryLater,
            None => CompileOutcome::Ineligible,
        };
        match outcome {
            CompileOutcome::RetryLater => None,
            CompileOutcome::Eligible(plan) => {
                let mut cache = self.inner.fast_range_limit_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
                    cache.clear();
                }
                cache.insert(
                    template.to_string(),
                    FastRangeLimitCacheEntry {
                        epoch,
                        plan: Some(Arc::clone(&plan)),
                    },
                );
                Some(plan)
            }
            CompileOutcome::Ineligible => {
                let mut cache = self.inner.fast_range_limit_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
                    cache.clear();
                }
                cache.insert(
                    template.to_string(),
                    FastRangeLimitCacheEntry { epoch, plan: None },
                );
                None
            }
        }
    }

    fn compile_fast_range_limit_plan(
        &self,
        template: &str,
    ) -> Option<Result<Arc<FastRangeLimitPlan>, ()>> {
        let trimmed = template.trim();
        let head = trimmed.get(..6)?;
        if !head.eq_ignore_ascii_case("SELECT") {
            return None;
        }
        let parsed = reddb_rql::modes::parse_multi(template).ok()?;
        let QueryExpr::Table(tq) = parsed else {
            return None;
        };
        if !matches!(tq.source, None | Some(TableSource::Name(_))) {
            return None;
        }
        if tq.table.is_empty()
            || tq.table.eq_ignore_ascii_case("any")
            || tq.table.starts_with("red.")
            || tq.table.starts_with("information_schema.")
            || tq.table.starts_with("pg_")
        {
            return None;
        }
        if !tq.group_by.is_empty()
            || !tq.group_by_exprs.is_empty()
            || tq.having.is_some()
            || tq.having_expr.is_some()
            || tq.offset_param.is_some()
            || tq.limit_param.is_some()
            || tq.distinct
            || !tq.distinct_on.is_empty()
            || tq.expand.is_some()
            || tq.as_of.is_some()
            || tq.sessionize.is_some()
            || !tq.grouping_sets.is_empty()
        {
            return None;
        }
        let limit = usize::try_from(tq.limit?).ok()?;
        let offset = usize::try_from(tq.offset.unwrap_or(0)).ok()?;
        if limit == 0 || offset.saturating_add(limit) > FAST_RANGE_LIMIT_MAX_WINDOW {
            return None;
        }
        if self.inner.views.read().contains_key(&tq.table)
            || self.inner.foreign_tables.is_foreign_table(&tq.table)
            || self.is_rls_enabled(&tq.table)
            || self.vcs_is_versioned(&tq.table).unwrap_or(true)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(&tq.table)
        {
            return None;
        }

        let table_name = tq.table.as_str();
        let table_alias = tq.alias.as_deref();
        let matches_table = |qualifier: &str| -> bool {
            qualifier.is_empty() || qualifier == table_name || table_alias == Some(qualifier)
        };
        let extract_col = |expr: &Expr| -> Option<String> {
            match expr {
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                } if matches_table(table) && !column.contains('.') && !column.starts_with('_') => {
                    Some(column.clone())
                }
                _ => None,
            }
        };
        let extract_eq_param = |expr: &Expr| -> Option<(String, usize)> {
            let Expr::BinaryOp {
                op: BinOp::Eq,
                lhs,
                rhs,
                ..
            } = expr
            else {
                return None;
            };
            match (lhs.as_ref(), rhs.as_ref()) {
                (col_expr, Expr::Parameter { index, .. })
                | (Expr::Parameter { index, .. }, col_expr)
                    if *index < 3 =>
                {
                    Some((extract_col(col_expr)?, *index))
                }
                _ => None,
            }
        };
        let extract_between_params = |expr: &Expr| -> Option<(String, usize, usize)> {
            let inner = match expr {
                Expr::BinaryOp {
                    op: BinOp::Eq,
                    lhs,
                    rhs,
                    ..
                } => match (lhs.as_ref(), rhs.as_ref()) {
                    (
                        other,
                        Expr::Literal {
                            value: Value::Boolean(true),
                            ..
                        },
                    )
                    | (
                        Expr::Literal {
                            value: Value::Boolean(true),
                            ..
                        },
                        other,
                    ) => other,
                    _ => expr,
                },
                _ => expr,
            };
            let Expr::Between {
                target,
                low,
                high,
                negated: false,
                ..
            } = inner
            else {
                return None;
            };
            let col = extract_col(target)?;
            let (Expr::Parameter { index: lo_idx, .. }, Expr::Parameter { index: hi_idx, .. }) =
                (low.as_ref(), high.as_ref())
            else {
                return None;
            };
            if *lo_idx < 3 && *hi_idx < 3 {
                Some((col, *lo_idx, *hi_idx))
            } else {
                None
            }
        };

        let Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } = tq.where_expr.as_ref()?
        else {
            return None;
        };
        let ((eq_col, eq_param_idx), (range_col, lo_param_idx, hi_param_idx)) =
            if let (Some(eq), Some(bw)) = (extract_eq_param(lhs), extract_between_params(rhs)) {
                (eq, bw)
            } else if let (Some(bw), Some(eq)) =
                (extract_between_params(lhs), extract_eq_param(rhs))
            {
                (eq, bw)
            } else {
                return None;
            };
        if eq_param_idx == lo_param_idx
            || eq_param_idx == hi_param_idx
            || lo_param_idx == hi_param_idx
        {
            return None;
        }

        // Validate ORDER BY: empty, `<range_col> [ASC|DESC]`, or
        // `<range_col> [ASC|DESC], <tie_col> [ASC|DESC]`.
        // Note: `BETWEEN $lo AND $hi` guarantees `range_col IS NOT NULL`, so
        // `primary.nulls_first` (which defaults to `true` for `DESC`) cannot
        // affect ordering; for `secondary`, NULL tie-break values fall back at
        // execution time so both `NULLS FIRST` and `NULLS LAST` stay exact.
        let (descending, tie_break_col) = match tq.order_by.as_slice() {
            [] => (false, None),
            [primary] => {
                if primary.expr.is_some() {
                    return None;
                }
                let FieldRef::TableColumn { table, column } = &primary.field else {
                    return None;
                };
                if !matches_table(table) || column != &range_col {
                    return None;
                }
                (!primary.ascending, None)
            }
            [primary, secondary] => {
                if primary.expr.is_some() || secondary.expr.is_some() {
                    return None;
                }
                let FieldRef::TableColumn {
                    table: t1,
                    column: c1,
                } = &primary.field
                else {
                    return None;
                };
                let FieldRef::TableColumn {
                    table: t2,
                    column: c2,
                } = &secondary.field
                else {
                    return None;
                };
                if !matches_table(t1)
                    || c1 != &range_col
                    || !matches_table(t2)
                    || c2.contains('.')
                    || c2.starts_with('_')
                {
                    return None;
                }
                (!primary.ascending, Some((c2.clone(), secondary.ascending)))
            }
            _ => return None,
        };

        if tq
            .select_items
            .iter()
            .any(|item| matches!(item, reddb_rql::ast::SelectItem::Expr { expr, .. } if reddb_rql::sql_lowering::expr_contains_parameter(expr)))
        {
            return None;
        }

        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&tq.table)?;
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.declared_columns.is_empty()
            || contract.declared_columns.iter().any(|c| {
                c.data_type.eq_ignore_ascii_case("secret")
                    || c.generated.as_ref().is_some_and(|expr| expr.is_virtual())
            })
        {
            return None;
        }
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(&tq.table) else {
            return Some(Err(()));
        };
        if manager.has_backing() {
            return None;
        }
        let row_schema = manager.column_schema().unwrap_or_else(|| {
            Arc::new(
                contract
                    .declared_columns
                    .iter()
                    .map(|c| c.name.clone())
                    .collect(),
            )
        });
        let eq_col_idx = row_schema.iter().position(|c| c == &eq_col)?;
        let range_col_idx = row_schema.iter().position(|c| c == &range_col)?;
        let tie_break = match tie_break_col {
            Some((col, asc)) => Some((row_schema.iter().position(|c| c == &col)?, asc)),
            None => None,
        };
        let resolve_col_type = |col_name: &str| {
            contract
                .declared_columns
                .iter()
                .find(|c| c.name == col_name)
                .and_then(|c| {
                    DataType::from_sql_name(&c.data_type)
                        .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
                })
        };
        let eq_col_type = resolve_col_type(&eq_col);
        let range_col_type = resolve_col_type(&range_col);
        if !matches!(
            range_col_type,
            Some(
                DataType::Float | DataType::Integer | DataType::BigInt | DataType::UnsignedInteger
            )
        ) {
            return None;
        }

        let idx_store = self.index_store_ref();
        let comp_cols = [eq_col.clone(), range_col.clone()];
        let access = if idx_store.sorted.has_composite_index(&tq.table, &comp_cols) {
            RangeAccessPlan::CompositeBTree {
                columns: comp_cols,
                descending,
            }
        } else if let Some(idx) = idx_store.find_hash_index_for_column(&tq.table, &eq_col) {
            RangeAccessPlan::EqHashTopK {
                hash_index_name: Arc::from(idx.hash_lookup_name().as_ref()),
                descending,
            }
        } else {
            return None;
        };

        let projections = effective_table_projections(&tq);
        if projections.is_empty() {
            return None;
        }
        let mut out_columns = Vec::with_capacity(projections.len());
        let mut out_col_indices = Vec::with_capacity(projections.len());
        for proj in &projections {
            match proj {
                Projection::All => {
                    for (si, col_name) in row_schema.iter().enumerate() {
                        out_columns.push(col_name.clone());
                        out_col_indices.push(FastTableOutColumn::RowCol(si));
                    }
                }
                Projection::Column(col)
                    if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
                {
                    let out_col = resolve_fast_table_out_column(&row_schema, col)?;
                    out_columns.push(col.clone());
                    out_col_indices.push(out_col);
                }
                Projection::Alias(col, alias)
                    if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
                {
                    let out_col = resolve_fast_table_out_column(&row_schema, col)?;
                    out_columns.push(alias.clone());
                    out_col_indices.push(out_col);
                }
                Projection::Field(FieldRef::TableColumn { table, column }, alias)
                    if matches_table(table)
                        && !column.contains('.')
                        && !column.starts_with('_') =>
                {
                    let out_col = resolve_fast_table_out_column(&row_schema, column)?;
                    let label = alias
                        .clone()
                        .unwrap_or_else(|| reddb_engine::query::labels::projection_name(proj));
                    out_columns.push(label);
                    out_col_indices.push(out_col);
                }
                _ => return None,
            }
        }
        let (out_schema, out_has_rid_column) =
            fast_output_schema(&projections, &mut out_columns, |idx| {
                matches!(out_col_indices.get(idx), Some(FastTableOutColumn::Rid))
            })?;
        let projects_all = matches!(projections.as_slice(), [Projection::All]);

        Some(Ok(Arc::new(FastRangeLimitPlan {
            table: tq.table,
            access,
            eq_col_idx,
            eq_col_type,
            eq_param_idx,
            range_col_idx,
            range_col_type,
            lo_param_idx,
            hi_param_idx,
            tie_break,
            out_columns,
            out_schema,
            out_has_rid_column,
            out_col_indices,
            expected_row_schema: row_schema,
            projects_all,
            limit,
            offset,
        })))
    }

    fn execute_fast_range_limit_plan(
        &self,
        query: &str,
        plan: &FastRangeLimitPlan,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if self.is_rls_enabled(&plan.table)
            || self.has_active_masking_for(&plan.table)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(&plan.table)
        {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table) {
            return None;
        }
        let eq_val = coerce_range_param(&params[plan.eq_param_idx], plan.eq_col_type)?;
        let lo_val = coerce_range_param(&params[plan.lo_param_idx], plan.range_col_type)?;
        let hi_val = coerce_range_param(&params[plan.hi_param_idx], plan.range_col_type)?;

        let store = self.inner.db.snapshot().store();
        let manager = store.get_collection(&plan.table)?;
        if manager.has_backing() {
            return None;
        }
        if let Some(current_schema) = manager.column_schema() {
            if !Arc::ptr_eq(&current_schema, &plan.expected_row_schema)
                && current_schema.as_slice() != plan.expected_row_schema.as_slice()
            {
                return None;
            }
        }

        let snap_mgr = self.snapshot_manager();
        if !snap_mgr.is_idle_for_point_read()
            || idx_store.indexed_mutation_active_for(&plan.table)
            || idx_store.has_pending_insert_publications(&plan.table)
        {
            return None;
        }
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);

        // Empty range (`lo > hi`) returns 0 rows immediately.
        if compare_values_ordering(lo_val.as_ref(), hi_val.as_ref()) == std::cmp::Ordering::Greater
        {
            return Some(Ok(RuntimeQueryResult {
                query: query.to_string(),
                mode: reddb_rql::modes::QueryMode::Sql,
                statement: "select",
                engine: "runtime-table",
                result: crate::storage::query::unified::UnifiedResult {
                    columns: plan.out_columns.clone(),
                    records: Vec::new(),
                    stats: crate::storage::query::unified::QueryStats::default(),
                    pre_serialized_json: None,
                },
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            }));
        }

        let need = plan.offset.saturating_add(plan.limit);
        let mut scanned = 0u64;
        let mut fallback = false;
        let mut records: Vec<crate::storage::query::unified::UnifiedRecord> =
            Vec::with_capacity(plan.limit);

        match &plan.access {
            RangeAccessPlan::CompositeBTree {
                columns,
                descending,
            } => {
                let eq_key = crate::runtime::index_store::value_to_sorted_key(eq_val.as_ref())?;
                let lo_key = crate::runtime::index_store::value_to_sorted_key(lo_val.as_ref())?;
                let hi_key = crate::runtime::index_store::value_to_sorted_key(hi_val.as_ref())?;
                let prefix = [eq_key];

                // Collect visible matching `(range_val, optional_tie_val, EntityId)`
                // stopping as soon as we have `need` rows AND have finished any
                // tie group at the boundary (so `ORDER BY score DESC, id ASC` is
                // 100% exact even when multiple rows share the boundary score).
                let mut winners: Vec<(Value, Option<Value>, crate::storage::unified::EntityId)> =
                    Vec::with_capacity(need.min(64) + 8);
                let mut seen_logical: Vec<crate::storage::unified::EntityId> =
                    Vec::with_capacity(need.min(64) + 8);
                let mut boundary_val: Option<Value> = None;
                let mut skip = 0usize;
                let mut batch = [crate::storage::unified::EntityId::new(0); 64];
                let mut batch_hits: Vec<(
                    usize,
                    Value,
                    Option<Value>,
                    crate::storage::unified::EntityId,
                    crate::storage::unified::EntityId,
                )> = Vec::with_capacity(64);

                'scan: loop {
                    let window_len = if boundary_val.is_some() {
                        16
                    } else {
                        (need.saturating_sub(winners.len()).saturating_add(8)).clamp(16, 64)
                    };
                    let (copied, exhausted) = idx_store.sorted.composite_prefix_range_window(
                        &plan.table,
                        columns,
                        &prefix,
                        lo_key.clone(),
                        hi_key.clone(),
                        *descending,
                        skip,
                        &mut batch[..window_len],
                    )?;
                    if copied == 0 {
                        break;
                    }
                    skip += copied;
                    batch_hits.clear();

                    manager.for_each_id(&batch[..copied], |pos, entity| {
                        if fallback {
                            return;
                        }
                        scanned += 1;
                        let Some(visible) =
                            snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax)
                        else {
                            fallback = true;
                            return;
                        };
                        if !visible
                            || !self
                                .inner
                                .db
                                .snapshot()
                                .entity_visible_at_read(&plan.table, entity)
                        {
                            return;
                        }
                        let Some(row) = entity.data.as_row() else {
                            fallback = true;
                            return;
                        };
                        let Some(eq_field) =
                            row_col_val(row, &plan.expected_row_schema, plan.eq_col_idx)
                        else {
                            fallback = true;
                            return;
                        };
                        if !crate::runtime::join_filter::compare_runtime_values(
                            eq_field,
                            eq_val.as_ref(),
                            CompareOp::Eq,
                        ) {
                            return;
                        }
                        let Some(rv) =
                            row_col_val(row, &plan.expected_row_schema, plan.range_col_idx)
                        else {
                            fallback = true;
                            return;
                        };
                        if rv.is_null()
                            || compare_values_ordering(rv, lo_val.as_ref())
                                == std::cmp::Ordering::Less
                            || compare_values_ordering(rv, hi_val.as_ref())
                                == std::cmp::Ordering::Greater
                        {
                            return;
                        }
                        let tie = match plan.tie_break {
                            Some((ci, _)) => {
                                let Some(tv) = row_col_val(row, &plan.expected_row_schema, ci)
                                else {
                                    fallback = true;
                                    return;
                                };
                                if tv.is_null() {
                                    fallback = true;
                                    return;
                                }
                                Some(tv.clone())
                            }
                            None => None,
                        };
                        batch_hits.push((pos, rv.clone(), tie, entity.logical_id(), entity.id));
                    });
                    if fallback {
                        return None;
                    }
                    batch_hits.sort_unstable_by_key(|(pos, _, _, _, _)| *pos);

                    for (_, rv, tie, logical, eid) in batch_hits.drain(..) {
                        if seen_logical.contains(&logical) {
                            continue;
                        }
                        if let Some(ref bval) = boundary_val {
                            if compare_values_ordering(&rv, bval) != std::cmp::Ordering::Equal {
                                break 'scan;
                            }
                            seen_logical.push(logical);
                            winners.push((rv, tie, eid));
                        } else {
                            seen_logical.push(logical);
                            if winners.len() + 1 >= need {
                                if plan.tie_break.is_some() {
                                    boundary_val = Some(rv.clone());
                                    winners.push((rv, tie, eid));
                                } else {
                                    winners.push((rv, tie, eid));
                                    break 'scan;
                                }
                            } else {
                                winners.push((rv, tie, eid));
                            }
                        }
                    }
                    if exhausted {
                        break;
                    }
                }

                if let Some((_, tie_asc)) = plan.tie_break {
                    if winners.len() > 1 {
                        let desc = *descending;
                        winners.sort_by(|a, b| {
                            let primary = compare_values_ordering(&a.0, &b.0);
                            let primary = if desc { primary.reverse() } else { primary };
                            if primary != std::cmp::Ordering::Equal {
                                return primary;
                            }
                            match (&a.1, &b.1) {
                                (Some(ta), Some(tb)) => {
                                    let ord = compare_values_ordering(ta, tb);
                                    if tie_asc {
                                        ord
                                    } else {
                                        ord.reverse()
                                    }
                                }
                                _ => std::cmp::Ordering::Equal,
                            }
                        });
                    }
                }

                let start = plan.offset.min(winners.len());
                let end = need.min(winners.len());
                let chosen_ids: Vec<crate::storage::unified::EntityId> =
                    winners[start..end].iter().map(|(_, _, id)| *id).collect();
                let mut materialized: Vec<(usize, crate::storage::query::unified::UnifiedRecord)> =
                    Vec::with_capacity(chosen_ids.len());
                manager.for_each_id(&chosen_ids, |pos, entity| {
                    if fallback {
                        return;
                    }
                    let Some(row) = entity.data.as_row() else {
                        fallback = true;
                        return;
                    };
                    if plan.projects_all
                        && row_has_extra_named_fields(row, &plan.expected_row_schema)
                    {
                        fallback = true;
                        return;
                    }
                    let mut values = Vec::with_capacity(plan.out_schema.len());
                    for &out_col in &plan.out_col_indices {
                        let Some(v) = read_fast_table_out_column(
                            entity,
                            row,
                            &plan.expected_row_schema,
                            out_col,
                        ) else {
                            fallback = true;
                            return;
                        };
                        values.push(v);
                    }
                    materialized.push((
                        pos,
                        fast_projected_table_row(
                            entity,
                            row,
                            Arc::clone(&plan.out_schema),
                            values,
                            plan.out_has_rid_column,
                        ),
                    ));
                });
                if fallback || materialized.len() != chosen_ids.len() {
                    return None;
                }
                materialized.sort_unstable_by_key(|(pos, _)| *pos);
                records.extend(materialized.into_iter().map(|(_, rec)| rec));
            }
            RangeAccessPlan::EqHashTopK {
                hash_index_name,
                descending,
            } => {
                let eq_hash_key = encode_stack_hash_key(eq_val.as_ref())?;
                let mut candidates = Vec::new();
                let resident_ok = idx_store
                    .hash
                    .lookup_resident_with(
                        &plan.table,
                        hash_index_name,
                        eq_hash_key.as_bytes(),
                        |slice| candidates.extend_from_slice(slice),
                    )
                    .ok()?;
                resident_ok?;

                let mut matched: Vec<(Value, Option<Value>, crate::storage::unified::EntityId)> =
                    Vec::with_capacity(candidates.len().min(need * 2));
                let mut seen_logical: Vec<crate::storage::unified::EntityId> =
                    Vec::with_capacity(candidates.len().min(need * 2));
                manager.for_each_id(&candidates, |_, entity| {
                    if fallback {
                        return;
                    }
                    scanned += 1;
                    let Some(visible) =
                        snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax)
                    else {
                        fallback = true;
                        return;
                    };
                    if !visible
                        || !self
                            .inner
                            .db
                            .snapshot()
                            .entity_visible_at_read(&plan.table, entity)
                    {
                        return;
                    }
                    let Some(row) = entity.data.as_row() else {
                        fallback = true;
                        return;
                    };
                    let Some(eq_field) =
                        row_col_val(row, &plan.expected_row_schema, plan.eq_col_idx)
                    else {
                        fallback = true;
                        return;
                    };
                    if !crate::runtime::join_filter::compare_runtime_values(
                        eq_field,
                        eq_val.as_ref(),
                        CompareOp::Eq,
                    ) {
                        return;
                    }
                    let Some(rv) = row_col_val(row, &plan.expected_row_schema, plan.range_col_idx)
                    else {
                        fallback = true;
                        return;
                    };
                    if rv.is_null()
                        || compare_values_ordering(rv, lo_val.as_ref()) == std::cmp::Ordering::Less
                        || compare_values_ordering(rv, hi_val.as_ref())
                            == std::cmp::Ordering::Greater
                    {
                        return;
                    }
                    let logical = entity.logical_id();
                    if seen_logical.contains(&logical) {
                        return;
                    }
                    seen_logical.push(logical);
                    let tie = match plan.tie_break {
                        Some((ci, _)) => {
                            let Some(tv) = row_col_val(row, &plan.expected_row_schema, ci) else {
                                fallback = true;
                                return;
                            };
                            if tv.is_null() {
                                fallback = true;
                                return;
                            }
                            Some(tv.clone())
                        }
                        None => None,
                    };
                    matched.push((rv.clone(), tie, entity.id));
                });
                if fallback {
                    return None;
                }
                let desc = *descending;
                let tie_asc = plan.tie_break.map(|(_, asc)| asc).unwrap_or(true);
                let cmp = |a: &(Value, Option<Value>, crate::storage::unified::EntityId),
                           b: &(Value, Option<Value>, crate::storage::unified::EntityId)| {
                    let primary = compare_values_ordering(&a.0, &b.0);
                    let primary = if desc { primary.reverse() } else { primary };
                    if primary != std::cmp::Ordering::Equal {
                        return primary;
                    }
                    match (&a.1, &b.1) {
                        (Some(ta), Some(tb)) => {
                            let ord = compare_values_ordering(ta, tb);
                            if tie_asc { ord } else { ord.reverse() }
                        }
                        _ => std::cmp::Ordering::Equal,
                    }
                };
                if matched.len() > need {
                    matched.select_nth_unstable_by(need, cmp);
                    matched.truncate(need);
                }
                matched.sort_by(cmp);

                let start = plan.offset.min(matched.len());
                let end = need.min(matched.len());
                let chosen_ids: Vec<crate::storage::unified::EntityId> =
                    matched[start..end].iter().map(|(_, _, id)| *id).collect();
                let mut materialized: Vec<(usize, crate::storage::query::unified::UnifiedRecord)> =
                    Vec::with_capacity(chosen_ids.len());
                manager.for_each_id(&chosen_ids, |pos, entity| {
                    if fallback {
                        return;
                    }
                    let Some(row) = entity.data.as_row() else {
                        fallback = true;
                        return;
                    };
                    if plan.projects_all
                        && row_has_extra_named_fields(row, &plan.expected_row_schema)
                    {
                        fallback = true;
                        return;
                    }
                    let mut values = Vec::with_capacity(plan.out_schema.len());
                    for &out_col in &plan.out_col_indices {
                        let Some(v) = read_fast_table_out_column(
                            entity,
                            row,
                            &plan.expected_row_schema,
                            out_col,
                        ) else {
                            fallback = true;
                            return;
                        };
                        values.push(v);
                    }
                    materialized.push((
                        pos,
                        fast_projected_table_row(
                            entity,
                            row,
                            Arc::clone(&plan.out_schema),
                            values,
                            plan.out_has_rid_column,
                        ),
                    ));
                });
                if fallback || materialized.len() != chosen_ids.len() {
                    return None;
                }
                materialized.sort_unstable_by_key(|(pos, _)| *pos);
                records.extend(materialized.into_iter().map(|(_, rec)| rec));
            }
        }

        if manager.has_backing()
            || !snap_mgr.is_idle_for_point_read()
            || idx_store.indexed_mutation_active_for(&plan.table)
            || idx_store.has_pending_insert_publications(&plan.table)
            || idx_store.indexed_mutation_generation_for(&plan.table) != gen_before
        {
            return None;
        }

        Some(Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "runtime-table",
            result: crate::storage::query::unified::UnifiedResult {
                columns: plan.out_columns.clone(),
                records,
                stats: crate::storage::query::unified::QueryStats {
                    rows_scanned: scanned,
                    ..Default::default()
                },
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }))
    }

    /// Ultra-fast path: detect `SELECT * FROM table WHERE _entity_id = N` by string pattern
    /// and execute it without SQL parsing or planning. Returns None if pattern doesn't match.
    pub(crate) fn try_fast_entity_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let (head, table_name, entity_id) = parse_entity_lookup(query)?;
        if !selects_all_columns(head) || !self.entity_lookup_needs_no_check(table_name) {
            return None;
        }

        // Direct entity lookup — skips SQL parse, plan cache, result
        // cache, view rewriter and every permission check, so only a caller
        // whom no check applies to gets here. MVCC visibility is still
        // honoured against the current snapshot.
        let store = self.inner.db.snapshot().store();
        let entity = store
            .get(
                table_name,
                crate::storage::unified::EntityId::new(entity_id),
            )
            .filter(entity_visible_under_current_snapshot)
            .filter(|entity| {
                self.inner
                    .db
                    .snapshot()
                    .entity_visible_at_read(table_name, entity)
            })
            .map(|entity| {
                super::record_search::StoredRows::of(&self.inner.db.snapshot(), table_name)
                    .read_owned(entity)
            });

        let count = if entity.is_some() { 1u64 } else { 0 };

        let records: Vec<crate::storage::query::unified::UnifiedRecord> = entity
            .and_then(runtime_table_record_from_entity)
            .into_iter()
            .collect();

        Some(Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "fast-entity-lookup",
            result: crate::storage::query::unified::UnifiedResult {
                columns: Vec::new(),
                records,
                stats: crate::storage::query::unified::QueryStats {
                    rows_scanned: count,
                    ..Default::default()
                },
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }))
    }

    /// `query` with `rid` in place of `_entity_id`, when it is a lookup that
    /// [`Self::try_fast_entity_lookup`] leaves to the full path. That path has
    /// all the checks and reads the select list, but knows the row ID only as `rid`.
    pub(super) fn checked_entity_lookup(&self, query: &str) -> Option<String> {
        let (head, table, entity_id) = parse_entity_lookup(query)?;
        (!selects_all_columns(head) || !self.entity_lookup_needs_no_check(table))
            .then(|| format!("{head}WHERE rid = {entity_id}"))
    }

    fn entity_lookup_needs_no_check(&self, table: &str) -> bool {
        self.fast_path_base_context_eligible(current_connection_id())
            && !super::rls_injection::rls_is_enabled(self, table)
    }

    pub(crate) fn clear_cached_query_plans(&self) {
        self.inner.query_cache.write().clear();
        self.inner.fast_point_lookup_cache.write().clear();
        self.inner.fast_range_limit_cache.write().clear();
        self.inner.fast_param_insert_cache.write().clear();
        self.inner.fast_param_update_cache.write().clear();
    }

    /// Compiled zero-parse fast path for single-PK autocommit relational
    /// `UPDATE <table> SET <non_indexed_cols> = <expr> WHERE <pk> = $p` (`M-14`).
    ///
    /// Also for a caller with a login (`caller_may_write`) and beside open
    /// transactions of other connections (`B-888`).
    ///
    /// Skips per-statement RQL lexing/parsing, `compile_update_plan`, `Snapshot`
    /// allocation, `DmlTargetScan`, and `RowPublicationQueue`, releasing
    /// `vault_publication_lock` BEFORE `fdatasync` so concurrent updates coalesce
    /// directly into `XLogFlushPipelined` while 75% point readers never stall.
    pub(crate) fn try_fast_param_update(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.is_empty() {
            return None;
        }
        let trimmed = query.trim_start();
        if trimmed.len() < 16 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"UPDATE") {
            return None;
        }
        if !self.fast_param_update_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let plan = self.resolve_fast_param_update_plan(query)?;
        if params.len() != plan.expected_param_count {
            return None;
        }
        self.execute_fast_param_update_plan(query, &plan, params)
    }

    /// Ad-hoc SQL companion to [`Self::try_fast_param_update`] for
    /// `UPDATE <table> SET <col> = <expr> WHERE <pk> = <integer>`.
    pub(crate) fn try_fast_literal_point_update(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let trimmed = query.trim_start();
        if trimmed.len() < 16 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"UPDATE") {
            return None;
        }
        if !self.fast_param_update_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let (template, literal_val) = split_trailing_int_eq_literal(query)?;
        let set_pos = template.to_ascii_uppercase().find(" SET ")?;
        let where_pos = template.to_ascii_uppercase().rfind(" WHERE ")?;
        let set_clause = template.get(set_pos + 5..where_pos)?;
        // The plan belongs to the text, so the values leave it: one plan for
        // `SET n = 5` and `SET n = 6`.
        if let Some((assignments, values)) = split_set_literals(set_clause) {
            let sql = format!(
                "{}{assignments}{}",
                &template[..set_pos + 5],
                &template[where_pos..]
            );
            let plan = self.resolve_fast_param_update_plan(&sql)?;
            let params: Vec<Value> = std::iter::once(literal_val).chain(values).collect();
            if plan.expected_param_count != params.len() {
                return None;
            }
            return self.execute_fast_param_update_plan(query, &plan, &params);
        }
        // Of the others only `col = col +/- k`. A plan for every other text
        // would push the useful ones out of the cache.
        if !set_clause.contains('+') && !set_clause.contains('-') {
            return None;
        }
        let plan = self.resolve_fast_param_update_plan(&template)?;
        if plan.expected_param_count != 1
            || !plan.assignments.iter().all(|a| {
                matches!(
                    a.rhs,
                    FastUpdateRhs::ColAddDelta {
                        delta_param: None,
                        ..
                    }
                )
            })
        {
            return None;
        }
        self.execute_fast_param_update_plan(query, &plan, &[literal_val])
    }

    fn resolve_fast_param_update_plan(&self, sql: &str) -> Option<Arc<FastParamUpdatePlan>> {
        let epoch = self.ddl_epoch();
        let rt_id = self.runtime_cache_id();
        if let Some(hit) = TLS_PARAM_UPDATE_PLANS.with(|c| c.borrow().get(rt_id, epoch, sql)) {
            return hit;
        }
        {
            let cache = self.inner.fast_param_update_cache.read();
            if let Some(entry) = cache.get(sql) {
                if entry.epoch == epoch {
                    let plan = entry.plan.clone();
                    TLS_PARAM_UPDATE_PLANS
                        .with(|c| c.borrow_mut().insert(rt_id, epoch, sql, plan.as_ref()));
                    return plan;
                }
            }
        }
        enum CompileOutcome {
            Eligible(Arc<FastParamUpdatePlan>),
            Ineligible,
            RetryLater,
        }
        let outcome = match self.compile_fast_param_update_plan(sql, epoch) {
            Some(Ok(plan)) => CompileOutcome::Eligible(plan),
            Some(Err(())) => CompileOutcome::RetryLater,
            None => CompileOutcome::Ineligible,
        };
        match outcome {
            CompileOutcome::RetryLater => None,
            CompileOutcome::Eligible(plan) => {
                let mut cache = self.inner.fast_param_update_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(sql) {
                    cache.clear();
                }
                cache.insert(
                    sql.to_string(),
                    FastParamUpdateCacheEntry {
                        epoch,
                        plan: Some(Arc::clone(&plan)),
                    },
                );
                TLS_PARAM_UPDATE_PLANS
                    .with(|c| c.borrow_mut().insert(rt_id, epoch, sql, Some(&plan)));
                Some(plan)
            }
            CompileOutcome::Ineligible => {
                let mut cache = self.inner.fast_param_update_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(sql) {
                    cache.clear();
                }
                cache.insert(
                    sql.to_string(),
                    FastParamUpdateCacheEntry { epoch, plan: None },
                );
                TLS_PARAM_UPDATE_PLANS.with(|c| c.borrow_mut().insert(rt_id, epoch, sql, None));
                None
            }
        }
    }

    fn compile_fast_param_update_plan(
        &self,
        sql: &str,
        ddl_epoch: u64,
    ) -> Option<Result<Arc<FastParamUpdatePlan>, ()>> {
        let statement = reddb_rql::modes::parse_multi(sql).ok()?;
        let QueryExpr::Update(uq) = statement.clone() else {
            return None;
        };
        if uq.target != reddb_rql::ast::UpdateTarget::Rows
            || uq.source.is_some()
            || uq.returning.is_some()
            || uq.claim_limit.is_some()
            || uq.limit.is_some()
            || !uq.order_by.is_empty()
            || uq.ttl_ms.is_some()
            || uq.expires_at_ms.is_some()
            || !uq.with_metadata.is_empty()
            || uq.assignment_exprs.is_empty()
            || uq.table.is_empty()
            || uq.table.starts_with("red.")
        {
            return None;
        }
        if self.inner.views.read().contains_key(&uq.table)
            || self.inner.foreign_tables.is_foreign_table(&uq.table)
            || self.is_rls_enabled(&uq.table)
            || self.tenant_column(&uq.table).is_some()
            || self
                .collection_moderate_policy(&uq.table)
                .is_some_and(|p| p.sync_gate)
            || self.vcs_is_versioned(&uq.table).unwrap_or(true)
            || self.needs_constraint_publication(&uq.table)
        {
            return None;
        }
        let db = self.inner.db.snapshot();
        if db.collection_has_timed_visibility(&uq.table) {
            return None;
        }
        let contract = db.collection_contract_arc(&uq.table)?;
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || !contract.subscriptions.is_empty()
            || contract.retention_column.is_some()
            || contract.declared_columns.is_empty()
        {
            return None;
        }
        let table_def = contract.table_def.as_ref()?;
        if table_def.primary_key.len() != 1
            || contract.timestamps_enabled
            || contract.is_ledger()
            || table_def.constraints.iter().any(|c| {
                matches!(
                    c.constraint_type,
                    reddb_types::table::ConstraintType::Check
                        | reddb_types::table::ConstraintType::ForeignKey
                )
            })
            || contract.declared_columns.iter().any(|c| {
                c.generated.is_some()
                    || c.check.is_some()
                    || c.data_type.eq_ignore_ascii_case("secret")
                    || c.data_type.eq_ignore_ascii_case("uuid")
            })
        {
            return None;
        }
        let pk_col = &table_def.primary_key[0];
        let Some(manager) = db.store().get_collection(&uq.table) else {
            return Some(Err(()));
        };
        let Some(row_schema) = manager.column_schema() else {
            return Some(Err(()));
        };
        let pk_col_idx = row_schema.iter().position(|c| c == pk_col)?;
        let pk_col_type = contract
            .declared_columns
            .iter()
            .find(|c| &c.name == pk_col)
            .and_then(|c| {
                DataType::from_sql_name(&c.data_type)
                    .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
            });

        // Verify WHERE is strictly `<pk_col> = $p` (or `$p = <pk_col>`).
        let matches_table = |q: &str| q.is_empty() || q.eq_ignore_ascii_case(&uq.table);
        let pk_param_idx: usize = match uq.where_expr.as_ref()? {
            Expr::BinaryOp {
                op: reddb_rql::ast::BinOp::Eq,
                lhs,
                rhs,
                ..
            } => match (lhs.as_ref(), rhs.as_ref()) {
                (
                    Expr::Column {
                        field: FieldRef::TableColumn { table, column },
                        ..
                    },
                    Expr::Parameter { index, .. },
                )
                | (
                    Expr::Parameter { index, .. },
                    Expr::Column {
                        field: FieldRef::TableColumn { table, column },
                        ..
                    },
                ) if matches_table(table) && column == pk_col => *index,
                _ => return None,
            },
            _ => return None,
        };

        let idx_store = self.index_store_ref();
        let pk_idx = idx_store.find_hash_index_for_column(&uq.table, pk_col)?;
        if !pk_idx.is_hash() {
            return None;
        }
        // Allow additional non-unique single-column Hash/BTree secondary
        // indexes on non-PK columns that are untouched by `assignments` (`B-35c`)
        // so MVCC version replacement stays on the lock-free-fdatasync fast path.
        let all_table_indices = idx_store.list_indices(&uq.table);
        let mut unmodified_secondary_cols: Vec<(String, usize)> = Vec::new();
        for idx in &all_table_indices {
            if idx.name == pk_idx.name {
                continue;
            }
            if idx.unique
                || idx.columns.len() != 1
                || !matches!(
                    idx.method,
                    crate::runtime::index_store::IndexMethodKind::Hash
                        | crate::runtime::index_store::IndexMethodKind::BTree
                )
            {
                return None;
            }
            let sec_col = &idx.columns[0];
            if sec_col == pk_col {
                return None;
            }
            let sec_slot = row_schema.iter().position(|c| c == sec_col)?;
            if !unmodified_secondary_cols
                .iter()
                .any(|(_, s)| *s == sec_slot)
            {
                unmodified_secondary_cols.push((sec_col.clone(), sec_slot));
            }
        }
        let pk_hash_name = pk_idx.hash_lookup_name();
        let pk_hash_index_gen = idx_store.hash.topology_generation();
        let Some(pk_hash_index) = idx_store
            .hash
            .index_handle(&uq.table, pk_hash_name.as_ref())
        else {
            return Some(Err(()));
        };
        let indexed_cols = idx_store.indexed_columns_set_with_parents(&uq.table);
        let unique_rules = reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract);

        let mut max_param_seen = pk_param_idx + 1;
        let mut assignments = Vec::with_capacity(uq.assignment_exprs.len());
        for (idx, (col_name, expr)) in uq.assignment_exprs.iter().enumerate() {
            if uq
                .compound_assignment_ops
                .get(idx)
                .and_then(|o| o.as_ref())
                .is_some()
            {
                return None;
            }
            if col_name == pk_col
                || indexed_cols.contains(col_name.as_str())
                || unique_rules
                    .iter()
                    .any(|r| r.columns.iter().any(|c| c == col_name))
            {
                return None;
            }
            let col_slot = row_schema.iter().position(|c| c == col_name)?;
            let col_meta = contract
                .declared_columns
                .iter()
                .find(|c| &c.name == col_name)?;
            let col_type = DataType::from_sql_name(&col_meta.data_type)
                .or_else(|| reddb_types::knowledge::resolve_type_name(&col_meta.data_type));
            let rhs = match expr {
                Expr::Parameter { index, .. } => {
                    max_param_seen = max_param_seen.max(index.checked_add(1)?);
                    FastUpdateRhs::Param(*index)
                }
                Expr::Literal { value, .. } => FastUpdateRhs::Literal(value.clone()),
                Expr::BinaryOp { op, lhs, rhs, .. }
                    if matches!(op, reddb_rql::ast::BinOp::Add | reddb_rql::ast::BinOp::Sub) =>
                {
                    let subtract = matches!(op, reddb_rql::ast::BinOp::Sub);
                    let Expr::Column {
                        field: FieldRef::TableColumn { table, column },
                        ..
                    } = lhs.as_ref()
                    else {
                        return None;
                    };
                    if !matches_table(table) {
                        return None;
                    }
                    let src_slot = row_schema.iter().position(|c| c == column)?;
                    match rhs.as_ref() {
                        Expr::Literal {
                            value: Value::Integer(d),
                            ..
                        } => FastUpdateRhs::ColAddDelta {
                            col_slot: src_slot,
                            delta_param: None,
                            delta_lit: *d,
                            subtract,
                        },
                        Expr::Literal {
                            value: Value::BigInt(d),
                            ..
                        } => FastUpdateRhs::ColAddDelta {
                            col_slot: src_slot,
                            delta_param: None,
                            delta_lit: *d,
                            subtract,
                        },
                        Expr::Parameter { index, .. } => {
                            max_param_seen = max_param_seen.max(index.checked_add(1)?);
                            FastUpdateRhs::ColAddDelta {
                                col_slot: src_slot,
                                delta_param: Some(*index),
                                delta_lit: 0,
                                subtract,
                            }
                        }
                        _ => return None,
                    }
                }
                _ => return None,
            };
            assignments.push(FastUpdateAssignment {
                col_slot,
                col_type,
                nullable: !col_meta.not_null,
                rhs,
            });
        }

        Some(Ok(Arc::new(FastParamUpdatePlan {
            table: uq.table,
            ddl_epoch,
            pk_col_idx,
            pk_col_type,
            pk_param_idx,
            expected_param_count: max_param_seen,
            assignments,
            expected_row_schema: row_schema,
            schema_epoch: manager.column_schema_epoch(),
            manager,
            pk_index_name: pk_idx.name,
            pk_hash_index,
            pk_hash_index_gen,
            unmodified_secondary_cols,
            statement,
        })))
    }

    fn execute_fast_param_update_plan(
        &self,
        query: &str,
        plan: &FastParamUpdatePlan,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let _statement_lock = self.try_fast_write_lock()?;
        if self.ddl_epoch() != plan.ddl_epoch
            || self.is_rls_enabled(&plan.table)
            || !plan.manager.metadata_expiry_projection_ready()
            || plan.manager.has_any_metadata_expiry_versions()
            || plan.manager.column_schema_epoch() != plan.schema_epoch
            || !self.inner.pending_claim_locks.read().is_empty()
            || !self.caller_may_write(&plan.table, Some(&plan.statement), params.iter())
        {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table)
            || idx_store.hash.topology_generation() != plan.pk_hash_index_gen
        {
            return None;
        }
        // A replica or a read-only server has no primary replication and no
        // caller identity, so nothing above refuses this write.
        if let Err(err) = self.check_write(crate::runtime::write_gate::WriteKind::Dml) {
            return Some(Err(err));
        }
        if let Err(err) = crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &plan.table,
            crate::runtime::collection_contract::MutationKind::Update,
        ) {
            return Some(Err(err));
        }
        if let Err(err) = self.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(&plan.table),
        ) {
            return Some(Err(err));
        }
        let raw_pk = params.get(plan.pk_param_idx)?;
        let coerced_pk = coerce_point_param(raw_pk, plan.pk_col_type)?;
        let pk_key = encode_stack_hash_key(coerced_pk.as_ref())?;

        let constraint_lock =
            crate::application::collection_contract_enforcer::row_constraint_lock_for_manager(
                &plan.manager,
            );
        let _point_guard = constraint_lock.lock_for_point_update()?;
        let topology_lock = idx_store.collection_topology_lock(&plan.table);
        let topology_guard = topology_lock.read();
        if self.ddl_epoch() != plan.ddl_epoch
            || idx_store.hash.topology_generation() != plan.pk_hash_index_gen
        {
            return None;
        }

        // Probe the cached PK hash index shard directly (zero global lock on
        // both in-memory indexes and pre-checkpoint persistent overlays, with
        // seamless unfenced fallback to `lookup_owned_direct` after checkpoint).
        enum PkCandidates {
            Stack([crate::storage::unified::EntityId; 4], usize),
            Owned(crate::storage::unified::hash_index::HashCandidates),
        }
        impl PkCandidates {
            #[inline]
            fn as_slice(&self) -> &[crate::storage::unified::EntityId] {
                match self {
                    Self::Stack(arr, len) => &arr[..*len],
                    Self::Owned(c) => c,
                }
            }
        }
        let probe_pk = || -> Option<PkCandidates> {
            let mut stack_ids = [crate::storage::unified::EntityId::new(0); 4];
            let mut stack_len = 0usize;
            let mut overflowed = false;
            if plan
                .pk_hash_index
                .lookup_resident_with(pk_key.as_bytes(), |slice| {
                    if slice.len() <= stack_ids.len() {
                        stack_ids[..slice.len()].copy_from_slice(slice);
                        stack_len = slice.len();
                    } else {
                        overflowed = true;
                    }
                })
                .is_some()
                && !overflowed
            {
                return Some(PkCandidates::Stack(stack_ids, stack_len));
            }
            let owned = plan
                .pk_hash_index
                .lookup_owned_direct(pk_key.as_bytes())
                .ok()?;
            Some(PkCandidates::Owned(owned))
        };

        let pk_gen_before = idx_store.indexed_mutation_generation_for(&plan.table);
        let pk_active_before = idx_store.indexed_mutation_active_for(&plan.table);
        let first_cands = probe_pk()?;
        if first_cands.as_slice().is_empty() {
            return None;
        }

        // Resolve logical_id for per-row RMW serialization. For cold (backed)
        // rows, retain the decoded `(entity, metadata, backing_revision)` from
        // this single B-tree lookup so the locked re-check, version builder,
        // and publication-lock install avoid 3 redundant B-tree lookups + decodes
        // (`B-35c`).
        let mut target_logical: Option<crate::storage::unified::EntityId> = None;
        let mut cached_cold: Option<(
            crate::storage::unified::EntityId,
            crate::storage::UnifiedEntity,
            Option<crate::storage::Metadata>,
            u64,
        )> = None;
        let snap_mgr = self.snapshot_manager();
        for &cand_id in first_cands.as_slice() {
            let check = |e: &crate::storage::UnifiedEntity| {
                if snap_mgr.try_autocommit_point_visible(e.xmin, e.xmax) == Some(true) {
                    Some(e.logical_id())
                } else {
                    None
                }
            };
            let found = match plan.manager.get_with(cand_id, check) {
                Some(lid) => lid,
                None => match plan
                    .manager
                    .try_get_cold_with_metadata(cand_id, usize::MAX)
                    .ok()
                    .flatten()
                {
                    Some((entity, meta, rev)) => {
                        let lid = check(&entity);
                        if lid.is_some() {
                            cached_cold = Some((cand_id, entity, meta, rev));
                        }
                        lid
                    }
                    None => None,
                },
            };
            if let Some(lid) = found {
                target_logical = Some(lid);
                break;
            }
        }
        let logical_id = target_logical?;
        // Waits for a transaction that locked the row with `FOR UPDATE`, and
        // makes such a read wait for this statement.
        let _row_reservation =
            match self.reserve_table_rows(&plan.table, vec![logical_id], false, false) {
                Ok(rows) => rows,
                Err(error) => return Some(Err(error)),
            };
        let rmw_lock = self.inner.rmw_locks.lock_row(&plan.table, logical_id);
        let _rmw_guard = rmw_lock.lock();

        // Re-read the live physical head under the per-row RMW lock so
        // concurrent same-PK updates are strictly serialized. If no index
        // mutation ran on this table while acquiring `_rmw_guard`, reuse
        // `first_cands` to avoid a second paged PK-hash B-tree probe (`B-35c`).
        let live_cands = if !pk_active_before
            && !idx_store.indexed_mutation_active_for(&plan.table)
            && idx_store.indexed_mutation_generation_for(&plan.table) == pk_gen_before
        {
            first_cands
        } else {
            probe_pk()?
        };
        if live_cands.as_slice().is_empty() {
            return None;
        }
        let mut live_id = None;
        for &id in live_cands.as_slice() {
            let is_live = |e: &crate::storage::UnifiedEntity| {
                e.logical_id() == logical_id && e.xmax == 0 && e.branch_version().is_none()
            };
            let matched = match plan.manager.get_with(id, is_live) {
                Some(ok) => {
                    if ok {
                        cached_cold = None;
                    }
                    ok
                }
                None => {
                    if let Some((cached_id, ref cached_entity, _, cached_rev)) = cached_cold {
                        if cached_id == id && plan.manager.is_cold_unchanged(id, cached_rev) {
                            is_live(cached_entity)
                        } else {
                            cached_cold = None;
                            match plan
                                .manager
                                .try_get_cold_with_metadata(id, usize::MAX)
                                .ok()
                                .flatten()
                            {
                                Some((entity, meta, rev)) => {
                                    let ok = is_live(&entity);
                                    if ok {
                                        cached_cold = Some((id, entity, meta, rev));
                                    }
                                    ok
                                }
                                None => false,
                            }
                        }
                    } else {
                        match plan
                            .manager
                            .try_get_cold_with_metadata(id, usize::MAX)
                            .ok()
                            .flatten()
                        {
                            Some((entity, meta, rev)) => {
                                let ok = is_live(&entity);
                                if ok {
                                    cached_cold = Some((id, entity, meta, rev));
                                }
                                ok
                            }
                            None => false,
                        }
                    }
                }
            };
            if matched {
                live_id = Some(id);
                break;
            }
        }
        let old_id = live_id?;
        let store = self.inner.db.snapshot().store();

        let build_next =
            |entity: &crate::storage::UnifiedEntity| -> Option<crate::storage::UnifiedEntity> {
                if entity.xmax != 0 || entity.branch_version().is_some() {
                    return None;
                }
                let row = entity.data.as_row()?;
                let filter_val = row_col_val(row, &plan.expected_row_schema, plan.pk_col_idx)?;
                if !crate::runtime::join_filter::compare_runtime_values(
                    filter_val,
                    coerced_pk.as_ref(),
                    CompareOp::Eq,
                ) {
                    return None;
                }
                let mut next = entity.clone();
                let next_row = match &mut next.data {
                    EntityData::Row(r) => r,
                    _ => return None,
                };
                if let Some(mut named) = next_row.named.take() {
                    if named.len() != plan.expected_row_schema.len()
                        || plan
                            .expected_row_schema
                            .iter()
                            .any(|c| !named.contains_key(c))
                    {
                        return None;
                    }
                    next_row.columns = plan
                        .expected_row_schema
                        .iter()
                        .map(|c| named.remove(c).expect("validated schema column"))
                        .collect();
                    next_row.schema = Some(Arc::clone(&plan.expected_row_schema));
                } else if next_row.columns.len() != plan.expected_row_schema.len()
                    || !next_row.schema.as_ref().is_none_or(|s| {
                        Arc::ptr_eq(s, &plan.expected_row_schema)
                            || s.as_slice() == plan.expected_row_schema.as_slice()
                    })
                {
                    return None;
                }
                for assign in &plan.assignments {
                    let computed = match &assign.rhs {
                        FastUpdateRhs::Param(pi) => {
                            let raw = params.get(*pi)?;
                            coerce_point_param(raw, assign.col_type)?.into_owned()
                        }
                        FastUpdateRhs::Literal(v) => {
                            coerce_point_param(v, assign.col_type)?.into_owned()
                        }
                        FastUpdateRhs::ColAddDelta {
                            col_slot,
                            delta_param,
                            delta_lit,
                            subtract,
                        } => {
                            let delta: i64 = match delta_param {
                                Some(pi) => match params.get(*pi)? {
                                    Value::Integer(d) => *d,
                                    Value::BigInt(d) => *d,
                                    _ => return None,
                                },
                                None => *delta_lit,
                            };
                            let signed_delta = if *subtract {
                                delta.checked_neg()?
                            } else {
                                delta
                            };
                            match row_col_val(row, &plan.expected_row_schema, *col_slot)? {
                                Value::BigInt(v) => Value::BigInt(v.checked_add(signed_delta)?),
                                Value::Integer(v) => Value::Integer(v.checked_add(signed_delta)?),
                                _ => return None,
                            }
                        }
                    };
                    if matches!(computed, Value::Null) && !assign.nullable {
                        return None;
                    }
                    *next_row.columns.get_mut(assign.col_slot)? = computed;
                }
                Some(next)
            };
        let (mut old_version, mut new_version, cold_old_hint) =
            match plan.manager.get_with(old_id, |entity| {
                build_next(entity).map(|next| (entity.clone(), next))
            }) {
                Some(pair) => {
                    let (old, next) = pair?;
                    (old, next, None)
                }
                None => {
                    let (cold_entity, cold_meta, cold_rev) = match cached_cold {
                        Some((id, entity, meta, rev))
                            if id == old_id && plan.manager.is_cold_unchanged(old_id, rev) =>
                        {
                            (entity, meta, rev)
                        }
                        _ => plan
                            .manager
                            .try_get_cold_with_metadata(old_id, usize::MAX)
                            .ok()
                            .flatten()?,
                    };
                    let next = build_next(&cold_entity)?;
                    (cold_entity, next, Some((cold_meta, cold_rev)))
                }
            };

        if let Err(error) = store.ensure_entity_replicable(&new_version) {
            return Some(Err(error.into()));
        }
        // A primary and a server without a data file keep every version in
        // memory, so the budget is asked before one is added. Held until the
        // version is in place.
        let _memory = if self.primary_replication().is_some() || self.keeps_rows_in_memory() {
            Some(self.try_reserve_new_version(&plan.table, &new_version)?)
        } else {
            None
        };

        let xid = snap_mgr.begin_listed_in(&plan.table);
        let closes = crate::storage::transaction::snapshot::ClosedVersion {
            id: old_id,
            row: Some(logical_id),
        };
        snap_mgr.will_close(xid, &plan.table, Some(closes));
        let new_id = store.next_entity_id();
        old_version.set_xmax(xid);
        new_version.id = new_id;
        new_version.set_xmin(xid);
        new_version.set_xmax(0);
        new_version.set_logical_id(logical_id);

        // Extract only the unmodified secondary-index column values (if any)
        // before moving `new_version` into the segment/WAL installer.
        let secondary_fields: Vec<(String, Value)> = if plan.unmodified_secondary_cols.is_empty() {
            Vec::new()
        } else {
            let mut fields = Vec::with_capacity(plan.unmodified_secondary_cols.len());
            let new_row = new_version.data.as_row()?;
            for (col_name, col_slot) in &plan.unmodified_secondary_cols {
                if let Some(val) = new_row.columns.get(*col_slot) {
                    fields.push((col_name.clone(), val.clone()));
                }
            }
            fields
        };

        plan.pk_hash_index
            .adopt_for_update(pk_key.as_bytes(), old_id);
        if !secondary_fields.is_empty() {
            idx_store
                .hash
                .paged_overlay_adopt(&plan.table, old_id, &secondary_fields);
        }

        // Install into SegmentManager & enqueue into WAL under `vault_publication_lock`,
        // then IMMEDIATELY drop `vault_publication_lock` BEFORE waiting on `fdatasync`
        // so concurrent writers coalesce into `XLogFlushPipelined` (`M-14`).
        #[cfg(test)]
        if let Some(pause) = FAST_UPDATE_READ.take() {
            pause();
        }
        let mut records = self.statement_records(1);
        let persist_res = if let Some(records) = &mut records {
            let logged = self.log_point_update_with_record(
                plan,
                old_version,
                new_version,
                cold_old_hint,
                coerced_pk.as_ref(),
                xid,
            );
            let Some(logged) = logged else {
                snap_mgr.rollback(xid);
                return None;
            };
            logged.map(|last_lsn| records.last_lsn = last_lsn)
        } else {
            let publication = store.lock_publication_for_collection(&plan.table);
            if !plan.is_still_current(old_id, &cold_old_hint) {
                drop(publication);
                snap_mgr.rollback(xid);
                return None;
            }
            match store.install_versioned_table_row_update_enqueued_with_cold_hint(
                &plan.table,
                old_version,
                new_version,
                None,
                cold_old_hint,
            ) {
                Ok(logged) => {
                    snap_mgr.note_logged(xid);
                    drop(publication);
                    match logged {
                        Some((mut pending, actions)) => {
                            store.complete_grouped_actions(&mut pending, &actions)
                        }
                        None => Ok(()),
                    }
                }
                Err(error) => Err(error),
            }
            .map_err(|error| RedDBError::Internal(error.to_string()))
        };
        if let Err(error) = persist_res {
            let _ = self.revive_versioned_update(
                &plan.table,
                old_id,
                new_id,
                xid,
                0,
                topology_lock.read(),
            );
            snap_mgr.rollback(xid);
            return Some(Err(error));
        }

        #[cfg(test)]
        if let Some(pause) = FAST_UPDATE_LOGGED.take() {
            pause();
        }

        // Hold `begin_indexed_mutation` ONLY across the ~0.5us publish-new ->
        // commit -> retire-old sequence (never across the 500us fdatasync!).
        // Inserting `new_id` BEFORE `snap_mgr.commit(xid)` and removing `old_id`
        // AFTER guarantees readers never observe an empty candidate window.
        {
            let _idx_mut = self.begin_row_mutation(&plan.table);
            let _ = plan
                .pk_hash_index
                .insert_for_update(pk_key.as_bytes(), new_id);
            if !secondary_fields.is_empty() {
                let _ = idx_store.insert_unmodified_secondary_version(
                    &plan.table,
                    &plan.pk_index_name,
                    new_id,
                    &secondary_fields,
                );
            }
            snap_mgr.commit(xid);
            plan.pk_hash_index
                .remove_for_update(pk_key.as_bytes(), old_id);
            if !secondary_fields.is_empty() {
                let _ = idx_store.remove_unmodified_secondary_version(
                    &plan.table,
                    &plan.pk_index_name,
                    old_id,
                    &secondary_fields,
                );
            }
        }
        drop(topology_guard);

        // The same event as the full executor.
        self.inner.cdc.emit_with_columns(
            crate::replication::cdc::ChangeOperation::Update,
            &plan.table,
            logical_id.raw(),
            "row",
            None,
        );
        self.note_table_write_with_ranges(&plan.table, true);
        // Last: the row is stored, also when no replica answers in time.
        if let Some(records) = records {
            if let Err(error) = records.send() {
                return Some(Err(error));
            }
        }
        #[cfg(test)]
        FAST_PARAM_UPDATE_HITS.with(|hits| hits.set(hits.get() + 1));

        #[cfg(test)]
        self.inner
            .short_ways
            .updates
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(Ok(RuntimeQueryResult::dml_result(
            query.to_string(),
            1,
            "update",
            "runtime-dml-fast",
        )))
    }

    /// On a primary: stores the new version of a row and logs what the replicas
    /// get for it in the same batch, so a crash keeps both or neither (B-452).
    ///
    /// Returns the position of the record when the batch is on disk. After an
    /// error the caller takes the row back. `None`: another writer has replaced
    /// the old version since it was read, and nothing was changed here.
    fn log_point_update_with_record(
        &self,
        plan: &FastParamUpdatePlan,
        old_version: crate::storage::UnifiedEntity,
        new_version: crate::storage::UnifiedEntity,
        cold_old_hint: Option<(Option<crate::storage::Metadata>, u64)>,
        key: &Value,
        xid: u64,
    ) -> Option<RedDBResult<u64>> {
        let store = self.inner.db.snapshot().store();
        let (old_id, new_id) = (old_version.id, new_version.id);
        let mut replaced = false;
        let install = || {
            if !plan.is_still_current(old_id, &cold_old_hint) {
                replaced = true;
                return Err(RedDBError::Internal("the row was replaced".into()));
            }
            store
                .install_versioned_table_row_update_enqueued_with_cold_hint(
                    &plan.table,
                    old_version,
                    new_version,
                    None,
                    cold_old_hint,
                )
                .map(drop)
                .map_err(|error| RedDBError::Internal(error.to_string()))
        };
        let record = |_: &()| -> RedDBResult<Vec<crate::replication::cdc::ChangeRecord>> {
            let row = plan
                .manager
                .get(new_id)
                .ok_or_else(|| RedDBError::Internal("the updated row is missing".into()))?;
            // An UPDATE with an assignment to the key does not come here, so
            // the key of the old version is the one of the statement.
            let previous_key = [(
                plan.expected_row_schema[plan.pk_col_idx].clone(),
                key.clone(),
            )];
            let mut record = self.prebuilt_record(
                0,
                crate::replication::cdc::ChangeOperation::Update,
                &plan.table,
                &row,
                "row",
                None,
                &previous_key,
            )?;
            self.capture_publication(&mut record);
            Ok(vec![record])
        };
        let logged = self
            .change_rows_with_records(xid, None, install, record)
            .and_then(|((), last_lsn)| last_lsn);
        (!replaced).then_some(logged)
    }

    /// Compiled zero-parse fast path for parameterized relational
    /// `INSERT INTO <table> (<c1>, ..., <ck>) VALUES ($1, ..., $k)` in both
    /// autocommit and explicit read-write `BEGIN ... COMMIT` transactions.
    ///
    /// Validated once per `(sql, ddl_epoch)` by the real RQL parser and routed
    /// directly onto the typed columnar insert path, preserving 100% of
    /// transaction read-only / write-gate, collection-contract, RBAC/privilege,
    /// MVCC `xmin` stamping, uniqueness, secondary index, savepoint/rollback,
    /// deferred transactional WAL capture, CDC, and durable WAL invariants
    /// while skipping per-statement SQL lexing, AST cloning, `StatementExecutionFrame`
    /// setup, and named-row conversion.
    pub(crate) fn try_fast_param_insert(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.is_empty() {
            return None;
        }
        let trimmed = query.trim_start();
        if trimmed.len() < 12 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"INSERT") {
            return None;
        }
        if !self.fast_param_insert_context_eligible() {
            return None;
        }
        let plan = self.resolve_fast_param_insert_plan(query)?;
        match self.execute_fast_param_insert_plan_count(&plan, params)? {
            Ok(inserted) => Some(Ok(RuntimeQueryResult::dml_result(
                query.to_string(),
                inserted,
                "insert",
                "runtime-dml-fast",
            ))),
            Err(err) => Some(Err(err)),
        }
    }

    /// Resolve and cache a DDL-epoch-pinned opaque fast-insert token for a
    /// prepared SQL statement. Returns `Some((ddl_epoch, token))` when the SQL
    /// statement is eligible for the typed columnar fast path; returns `None`
    /// when execution must use the full SQL pipeline.
    pub fn resolve_prepared_fast_insert_token(
        &self,
        sql: &str,
    ) -> Option<(u64, Arc<dyn std::any::Any + Send + Sync>)> {
        let trimmed = sql.trim_start();
        if trimmed.len() < 12 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"INSERT") {
            return None;
        }
        let plan = self.resolve_fast_param_insert_plan(sql)?;
        let epoch = plan.ddl_epoch;
        let token: Arc<dyn std::any::Any + Send + Sync> = plan;
        Some((epoch, token))
    }

    /// Execute a prepared fast-insert token returned by
    /// [`Self::resolve_prepared_fast_insert_token`] directly on the typed
    /// columnar fast path (in both autocommit and explicit read-write
    /// transactions), returning `Some(Ok(inserted_rows))` without allocating a
    /// [`RuntimeQueryResult`] or cloning the SQL string.
    ///
    /// Returns `None` if the token is stale (`ddl_epoch` or runtime mismatch),
    /// parameter count mismatches, or the active execution context requires the
    /// general SQL executor.
    pub fn try_execute_prepared_fast_insert_token(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        params: &[Value],
    ) -> Option<RedDBResult<u64>> {
        if params.is_empty() || !self.fast_param_insert_context_eligible() {
            return None;
        }
        let plan = token.downcast_ref::<FastParamInsertPlan>()?;
        self.execute_fast_param_insert_plan_count(plan, params)
    }

    fn execute_fast_param_insert_plan_count(
        &self,
        plan: &FastParamInsertPlan,
        params: &[Value],
    ) -> Option<RedDBResult<u64>> {
        let _statement_lock = self.try_fast_write_lock()?;
        if plan.runtime_id != self.runtime_cache_id() || plan.ddl_epoch != self.ddl_epoch() {
            return None;
        }
        // A plan or a token can come from another caller.
        let literals = plan.cells.iter().filter_map(|cell| match cell {
            FastInsertCell::Literal(value) => Some(value),
            FastInsertCell::Param(_) => None,
        });
        let values = params.iter().chain(literals);
        if !self.caller_may_write(&plan.table, plan.statement.as_ref(), values) {
            return None;
        }
        if params.len() != plan.expected_param_count {
            // Fall back to standard binder so canonical INVALID_PARAMS error fires.
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        if let Err(err) = self.check_transaction_write() {
            return Some(Err(err));
        }
        if let Err(err) = self.check_write(crate::runtime::write_gate::WriteKind::Dml) {
            return Some(Err(err));
        }
        if let Err(err) = crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &plan.table,
            crate::runtime::collection_contract::MutationKind::Insert,
        ) {
            return Some(Err(err));
        }

        let in_tx = self
            .inner
            .transaction_state
            .in_transaction(current_connection_id());
        let _write = (!in_tx
            && plan.row_count > crate::storage::unified::store::ROWS_NOT_ANNOUNCED)
            .then(|| self.begin_active_write(&plan.table, plan.row_count));
        if !in_tx {
            if let Err(err) = self.checkpoint_before_statement_for(
                super::memory_admission::WritePaceScope::Collection(&plan.table),
            ) {
                return Some(Err(err));
            }
        }

        // Neither plan is built for a ledger or a table with signed rows.
        let _sql_insert = super::execution_context::SqlInsertScope::enter(&plan.table);
        let _table_lock = InsertTableLock::because(plan.table_lock);
        let inserted_res = if plan.row_count == 1 {
            let mut row = Vec::with_capacity(plan.cells.len());
            for cell in &plan.cells {
                match cell {
                    FastInsertCell::Param(idx) => {
                        let val = params.get(*idx)?;
                        row.push(val.clone());
                    }
                    FastInsertCell::Literal(val) => row.push(val.clone()),
                }
            }
            if in_tx {
                self.with_deferred_store_wal_if_transaction(|| {
                    self.create_single_row_columnar_fast(plan, row, false)
                })
            } else {
                self.create_single_row_columnar_fast(plan, row, false)
            }
            .map(|(inserted, _)| inserted)
        } else {
            let col_count = plan.given_columns.len();
            let mut rows = Vec::with_capacity(plan.row_count);
            for chunk in plan.cells.chunks_exact(col_count) {
                let mut row = Vec::with_capacity(col_count);
                for cell in chunk {
                    match cell {
                        FastInsertCell::Param(idx) => {
                            let val = params.get(*idx)?;
                            row.push(val.clone());
                        }
                        FastInsertCell::Literal(val) => row.push(val.clone()),
                    }
                }
                rows.push(row);
            }
            if in_tx {
                self.with_deferred_store_wal_if_transaction(|| {
                    self.create_rows_batch_columnar_count(
                        plan.table.clone(),
                        Arc::clone(&plan.given_columns),
                        rows,
                        plan.suppress_events,
                    )
                })
            } else {
                self.create_rows_batch_columnar_count(
                    plan.table.clone(),
                    Arc::clone(&plan.given_columns),
                    rows,
                    plan.suppress_events,
                )
            }
        };

        #[cfg(test)]
        {
            FAST_PARAM_INSERT_HITS.with(|c| c.set(c.get() + 1));
            let inserts = &self.inner.short_ways.inserts;
            inserts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if in_tx {
                FAST_PARAM_INSERT_TX_HITS.with(|c| c.set(c.get() + 1));
            }
        }

        match inserted_res {
            Ok(inserted) => {
                if inserted > 0 {
                    self.note_table_write(&plan.table);
                }
                Some(Ok(inserted as u64))
            }
            Err(err) => Some(Err(err)),
        }
    }

    /// Zero-AST single-pass literal fast path for autocommit relational
    /// `INSERT INTO <table> (<c1>, ..., <ck>) VALUES (<lit>, ...), (<lit>, ...)[;]`.
    ///
    /// Eliminates RQL lexing, `Expr::Literal` AST construction, and 2× `Value`
    /// cloning on multi-row literal batches (e.g. 100-row batch INSERTs),
    /// routing straight onto `create_rows_batch_columnar_count` while enforcing
    /// identical write-gate, collection-contract, uniqueness, secondary-index,
    /// Cheap context check mirroring [`try_fast_literal_batch_insert`], used by
    /// `QueryRequestExecutor::bind` to avoid speculatively parsing row values
    /// when a transaction, IAM, tenant, audit, or cluster context will defer
    /// execution to the full planner.
    #[inline]
    pub(super) fn can_preparse_fast_literal_batch_insert(&self) -> bool {
        if !self.fast_point_lookup_context_eligible()
            || super::execution_context::VisitorInsert::active()
        {
            return false;
        }
        #[cfg(test)]
        if self.index_store_ref().mutation_hook.lock().is_some() {
            return false;
        }
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some()
            && !crate::cluster::live_coordinator::in_cluster_local_exec()
        {
            return false;
        }
        true
    }

    /// CDC, and WAL invariants. Any non-literal expression, backslash escape,
    /// subset column list, `ON CONFLICT`, `RETURNING`, or special table trait
    /// falls back cleanly (`None`) to the full RQL parser.
    pub(crate) fn try_fast_literal_batch_insert(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let trimmed = query.trim();
        if trimmed.len() < 24 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"INSERT") {
            return None;
        }
        if !self.can_preparse_fast_literal_batch_insert() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }

        let FastLiteralBatchInsert {
            table,
            columns,
            mut rows,
        } = match take_preparsed_fast_literal_batch_insert(query) {
            Some(parsed) => {
                #[cfg(test)]
                TEST_B114A_PREPARSED_BATCH_INSERT_HITS.with(|c| c.set(c.get() + 1));
                parsed
            }
            None => {
                #[cfg(test)]
                TEST_B114A_REPARSE_BATCH_INSERT_HITS.with(|c| c.set(c.get() + 1));
                parse_fast_literal_batch_insert(trimmed)?
            }
        };
        if super::red_schema::is_virtual_table(&table)
            || super::is_system_schema_name(&table)
            || columns
                .iter()
                .any(|col| super::impl_dml::resolve_sql_ttl_metadata_key(col).is_some())
        {
            return None;
        }

        let _statement_lock = self.try_fast_write_lock()?;
        let db = self.inner.db.snapshot();
        let contract = db.collection_contract_arc(&table)?;
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.is_ledger()
            || contract.timestamps_enabled
            || contract.default_ttl_ms.is_some()
            || !contract.subscriptions.is_empty()
            || self.tenant_column(&table).is_some()
            || crate::runtime::rls_injection::rls_is_enabled(self, &table)
            || self
                .collection_moderate_policy(&table)
                .is_some_and(|p| p.sync_gate)
            || self.vcs_is_versioned(&table).unwrap_or(true)
            || crate::runtime::signed_writes_kind::try_is_signed(&db.store(), &table)
                .unwrap_or(true)
        {
            return None;
        }
        if contract.declared_columns.len() != columns.len()
            || !contract
                .declared_columns
                .iter()
                .zip(&columns)
                .all(|(declared, col)| {
                    declared.name == *col
                        && declared.generated.is_none()
                        && declared.check.is_none()
                        && !declared.data_type.eq_ignore_ascii_case("secret")
                })
        {
            return None;
        }
        if contract.table_def.as_ref().is_some_and(|td| {
            td.columns
                .iter()
                .any(|c| c.metadata.contains_key("identity_generation"))
        }) {
            return None;
        }

        if let Err(err) = self.check_write(crate::runtime::write_gate::WriteKind::Dml) {
            return Some(Err(err));
        }
        if let Err(err) = crate::runtime::collection_contract::CollectionContractGate::check(
            self,
            &table,
            crate::runtime::collection_contract::MutationKind::Insert,
        ) {
            return Some(Err(err));
        }

        let _write = (rows.len() > crate::storage::unified::store::ROWS_NOT_ANNOUNCED)
            .then(|| self.begin_active_write(&table, rows.len()));
        if let Err(err) = self.checkpoint_before_statement_for(
            super::memory_admission::WritePaceScope::Collection(&table),
        ) {
            return Some(Err(err));
        }

        let column_names = db
            .store()
            .get_collection(&table)
            .and_then(|mgr| mgr.column_schema())
            .filter(|existing| existing.as_slice() == columns.as_slice())
            .unwrap_or_else(|| Arc::new(columns));
        let _sql_insert = super::execution_context::SqlInsertScope::enter(&table);
        // One row locks its key and not the table.
        let plan = (rows.len() == 1)
            .then(|| self.plain_insert_plan(&table, &column_names, 1, false, self.ddl_epoch()))
            .and_then(Result::ok);
        let stored = match plan {
            Some(plan) => {
                let row = rows.pop().expect("one row");
                self.create_single_row_columnar_fast(&plan, row, false)
                    .map(|(inserted, _)| inserted)
            }
            None => self.create_rows_batch_columnar_count(table.clone(), column_names, rows, false),
        };
        match stored {
            Ok(inserted) => {
                #[cfg(test)]
                self.inner
                    .short_ways
                    .inserts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if inserted > 0 {
                    self.note_table_write(&table);
                }
                Some(Ok(RuntimeQueryResult::dml_result(
                    query.to_string(),
                    inserted as u64,
                    "insert",
                    "runtime-dml-fast",
                )))
            }
            Err(err) => Some(Err(err)),
        }
    }

    fn resolve_fast_param_insert_plan(&self, sql: &str) -> Option<Arc<FastParamInsertPlan>> {
        let epoch = self.ddl_epoch();
        let rt_id = self.runtime_cache_id();
        if let Some(hit) = TLS_PARAM_INSERT_PLANS.with(|c| c.borrow().get(rt_id, epoch, sql)) {
            return hit;
        }
        {
            let cache = self.inner.fast_param_insert_cache.read();
            if let Some(entry) = cache.get(sql) {
                if entry.epoch == epoch {
                    let plan = entry.plan.clone();
                    TLS_PARAM_INSERT_PLANS
                        .with(|c| c.borrow_mut().insert(rt_id, epoch, sql, plan.as_ref()));
                    return plan;
                }
            }
        }
        enum CompileOutcome {
            Eligible(Arc<FastParamInsertPlan>),
            Ineligible,
            RetryLater,
        }
        let outcome = match self.compile_fast_param_insert_plan(sql, epoch) {
            Some(Ok(plan)) => CompileOutcome::Eligible(plan),
            Some(Err(())) => CompileOutcome::RetryLater,
            None => CompileOutcome::Ineligible,
        };
        match outcome {
            CompileOutcome::RetryLater => None,
            CompileOutcome::Eligible(plan) => {
                let mut cache = self.inner.fast_param_insert_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(sql) {
                    cache.clear();
                }
                cache.insert(
                    sql.to_string(),
                    FastParamInsertCacheEntry {
                        epoch,
                        plan: Some(Arc::clone(&plan)),
                    },
                );
                drop(cache);
                TLS_PARAM_INSERT_PLANS
                    .with(|c| c.borrow_mut().insert(rt_id, epoch, sql, Some(&plan)));
                Some(plan)
            }
            CompileOutcome::Ineligible => {
                let mut cache = self.inner.fast_param_insert_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(sql) {
                    cache.clear();
                }
                cache.insert(
                    sql.to_string(),
                    FastParamInsertCacheEntry { epoch, plan: None },
                );
                drop(cache);
                TLS_PARAM_INSERT_PLANS.with(|c| c.borrow_mut().insert(rt_id, epoch, sql, None));
                None
            }
        }
    }

    fn compile_fast_param_insert_plan(
        &self,
        sql: &str,
        ddl_epoch: u64,
    ) -> Option<Result<Arc<FastParamInsertPlan>, ()>> {
        // The rights are asked for the columns under their declared names, as
        // the full executor does.
        let mut statement = self.resolve_keyword_columns(reddb_rql::modes::parse_multi(sql).ok()?);
        let QueryExpr::Insert(insert) = statement.clone() else {
            return None;
        };
        // The rights depend on the table and the columns, not on the rows.
        if let QueryExpr::Insert(kept) = &mut statement {
            kept.value_exprs.truncate(1);
            kept.values.truncate(1);
        }
        if !is_plain_row_insert(&insert) || insert.returning.is_some() {
            return None;
        }
        let col_count = insert.columns.len();
        let row_count = insert.value_exprs.len();

        let mut cells = Vec::with_capacity(row_count.saturating_mul(col_count));
        let mut max_param_idx: Option<usize> = None;
        for row_exprs in &insert.value_exprs {
            for expr in row_exprs {
                match expr {
                    Expr::Parameter { index, .. } => {
                        max_param_idx = Some(max_param_idx.map_or(*index, |m| m.max(*index)));
                        cells.push(FastInsertCell::Param(*index));
                    }
                    // The full executor encrypts or hashes these. A plan would
                    // also repeat one hash for every row it inserts.
                    Expr::Literal { value, .. }
                        if crate::storage::unified::store::secret_guard::has_plaintext_marker(
                            value,
                        ) =>
                    {
                        return None;
                    }
                    Expr::Literal { value, .. } => {
                        cells.push(FastInsertCell::Literal(value.clone()));
                    }
                    _ => return None,
                }
            }
        }
        let expected_param_count = max_param_idx?.checked_add(1)?;
        let plan = match self.plain_insert_plan(
            &insert.table,
            &insert.columns,
            row_count,
            insert.suppress_events,
            ddl_epoch,
        ) {
            Ok(plan) => Ok(plan),
            Err(None) => Err(()),
            Err(Some(_)) => return None,
        };
        Some(plan.map(|plan| {
            Arc::new(FastParamInsertPlan {
                cells,
                expected_param_count,
                statement: Some(statement),
                ..plan
            })
        }))
    }

    /// The plan of a one-row `INSERT` whose values are already known, if its
    /// key alone can be locked. The caller checks the rights first.
    pub(super) fn bound_row_insert_plan(
        &self,
        insert: &reddb_rql::ast::InsertQuery,
    ) -> Result<FastParamInsertPlan, TableLockReason> {
        if insert.on_conflict.is_some() {
            return Err(TableLockReason::OnConflict);
        }
        if !is_plain_row_insert(insert) {
            return Err(TableLockReason::Other);
        }
        let plan = self
            .plain_insert_plan(
                &insert.table,
                &insert.columns,
                insert.value_exprs.len(),
                insert.suppress_events,
                self.ddl_epoch(),
            )
            .map_err(|reason| reason.unwrap_or(TableLockReason::Other))?;
        if plan.single_pk_stripe.is_none() {
            Err(plan.table_lock)
        } else if insert.value_exprs.len() != 1 {
            Err(TableLockReason::SeveralRows)
        } else {
            Ok(plan)
        }
    }

    /// What the table says about a plain `INSERT`. The plan has no cells.
    /// `Err(None)` when the table may change right now, otherwise the error
    /// says what the short way does not do.
    fn plain_insert_plan(
        &self,
        table: &str,
        columns: &[String],
        rows: usize,
        suppress_events: bool,
        ddl_epoch: u64,
    ) -> Result<FastParamInsertPlan, Option<TableLockReason>> {
        // Check target table contract — if table hasn't been created yet, wait (`RetryLater`).
        let db = self.inner.db.snapshot();
        let Some(contract) = db.collection_contract_arc(table) else {
            return Err(None);
        };
        if !contract.subscriptions.is_empty() {
            return Err(Some(TableLockReason::Events));
        }
        if self.tenant_column(table).is_some()
            || crate::runtime::rls_injection::rls_is_enabled(self, table)
        {
            return Err(Some(TableLockReason::Policy));
        }
        if self.vcs_is_versioned(table).unwrap_or(true) {
            return Err(Some(TableLockReason::Versioned));
        }
        let declared_columns = &contract.declared_columns;
        if declared_columns.iter().any(|column| column.check.is_some()) {
            return Err(Some(TableLockReason::Check));
        }
        if contract.table_def.as_ref().is_some_and(|definition| {
            definition
                .columns
                .iter()
                .any(|c| c.metadata.contains_key("identity_generation"))
        }) {
            return Err(Some(TableLockReason::Identity));
        }
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.is_ledger()
            || contract.timestamps_enabled
            || contract.default_ttl_ms.is_some()
            || self
                .collection_moderate_policy(table)
                .is_some_and(|p| p.sync_gate)
            || crate::runtime::signed_writes_kind::try_is_signed(&db.store(), table).unwrap_or(true)
            || declared_columns.iter().any(|column| {
                column.generated.is_some() || column.data_type.eq_ignore_ascii_case("secret")
            })
        {
            return Err(Some(TableLockReason::Other));
        }
        let given_columns = Arc::new(columns.to_vec());
        let column_names = if declared_columns
            .iter()
            .map(|column| &column.name)
            .eq(given_columns.iter())
        {
            Arc::clone(&given_columns)
        } else {
            // Without a list: an unknown or repeated name, or a value is missing.
            let stored =
                reddb_engine::catalog::enforcement::InsertNormalizer::new(&contract, table, 0, 0)
                    .ok()
                    .flatten()
                    .and_then(|normalizer| normalizer.stored_column_names(&given_columns))
                    .ok_or(Some(TableLockReason::Other))?;
            if stored == *given_columns {
                Arc::clone(&given_columns)
            } else {
                Arc::new(stored)
            }
        };

        let idx_store = self.index_store_ref();
        let rules = reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract);
        let unique_indexes = idx_store.unique_indexes(table);
        let table_lock = self.insert_table_lock_reason(table, &rules, rows);
        let single_pk_stripe = if rules.len() == 1
            && rules[0].columns.len() == 1
            && unique_indexes.len() == 1
            && unique_indexes[0].columns.len() == 1
            && unique_indexes[0].columns[0].eq_ignore_ascii_case(&rules[0].columns[0])
            && !self.needs_constraint_publication(table)
        {
            let col_slot = column_names.iter().rposition(|c| c == &rules[0].columns[0]);
            let pocket = unique_indexes[0].hash_lookup_name();
            col_slot.map(|col_slot| SinglePkStripePlan {
                col_slot,
                rule: rules.into_iter().next().expect("single rule"),
                pk_hash_pocket: pocket.into_owned(),
            })
        } else {
            None
        };

        let needs_auto_id = idx_store.needs_auto_id_index_for_schema(
            table,
            &column_names,
            db.store().config().auto_index_id,
        );
        let (indexed_schema, indexed_slots, has_cached_indexed_slots) = if !needs_auto_id {
            let indexed_cols = idx_store.indexed_columns_set(table);
            if indexed_cols.is_empty() {
                (Vec::new(), Vec::new(), true)
            } else {
                let mut s = Vec::with_capacity(indexed_cols.len());
                let mut slots = Vec::with_capacity(indexed_cols.len());
                for (idx, name) in column_names.iter().enumerate() {
                    if indexed_cols.contains(name) {
                        s.push(name.clone());
                        slots.push(idx);
                    }
                }
                if s.len() < indexed_cols.len() {
                    (
                        column_names.as_ref().clone(),
                        (0..column_names.len()).collect(),
                        true,
                    )
                } else {
                    (s, slots, true)
                }
            }
        } else {
            (Vec::new(), Vec::new(), false)
        };

        if self.ddl_epoch() != ddl_epoch {
            return Err(None);
        }
        let table_arc: Arc<str> = Arc::from(table);
        Ok(FastParamInsertPlan {
            runtime_id: self.runtime_cache_id(),
            table: table.to_string(),
            table_arc,
            ddl_epoch,
            given_columns,
            column_names,
            row_count: rows,
            cells: Vec::new(),
            expected_param_count: 0,
            suppress_events,
            single_pk_stripe,
            table_lock,
            indexed_schema,
            indexed_slots,
            has_cached_indexed_slots,
            statement: None,
        })
    }

    pub(crate) fn invalidate_plan_cache(&self) {
        self.clear_cached_query_plans();
        self.inner
            .ddl_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Read the monotonic DDL epoch counter. Bumped by every
    /// `invalidate_plan_cache` call so prepared-statement holders can
    /// detect schema drift between PREPARE and EXECUTE.
    pub fn ddl_epoch(&self) -> u64 {
        self.inner
            .ddl_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn clear_table_planner_stats(&self, table: &str) {
        let store = self.inner.db.snapshot().store();
        crate::storage::query::planner::stats_catalog::clear_table_stats(store.as_ref(), table);
        self.invalidate_plan_cache();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_indexed_point_lookup_honors_mvcc_ddl_null_and_cancellation() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE fp_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, title TEXT NOT NULL, payload TEXT NOT NULL)",
        )
        .expect("create");
        // Querying before first insert must not negatively cache the plan.
        let empty = rt
            .execute_query_with_params(
                "SELECT id, title FROM fp_items WHERE id = $1",
                &[Value::BigInt(1)],
            )
            .expect("empty lookup");
        assert!(empty.result.records.is_empty());

        rt.execute_query(
            "INSERT INTO fp_items (id, org_id, title, payload) VALUES \
             (1, 10, 'alpha', 'p1'), (2, 10, 'beta', 'p2'), (3, 20, 'gamma', 'p3')",
        )
        .expect("seed");

        // Parameterized lookup (both BigInt and coerced Integer).
        let sql = "SELECT id, title FROM fp_items WHERE id = $1";
        let r1 = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("param bigint");
        assert_eq!(r1.result.columns, vec!["id", "title"]);
        assert_eq!(r1.result.records.len(), 1);
        assert_eq!(r1.result.records[0].get("id"), Some(&Value::BigInt(2)));
        assert_eq!(
            r1.result.records[0].get("title"),
            Some(&Value::text("beta"))
        );
        let star = rt
            .execute_query("SELECT * FROM fp_items WHERE id = 2")
            .expect("wildcard point lookup");
        assert_eq!(star.result.records.len(), 1);
        for key in [
            "rid",
            "rtenant",
            "collection",
            "kind",
            "created_at",
            "updated_at",
        ] {
            assert!(star.result.columns.iter().any(|name| name == key), "{key}");
            let value = star.result.records[0].get(key).expect("public field");
            assert_eq!(r1.result.records[0].get(key), Some(value), "{key}");
        }
        let r2 = rt
            .execute_query_with_params(sql, &[Value::Integer(3)])
            .expect("param integer coerced");
        assert_eq!(
            r2.result.records[0].get("title"),
            Some(&Value::text("gamma"))
        );

        // Literal ad-hoc lookup reuses the compiled fast point plan.
        let lit = rt
            .execute_query("SELECT id, title FROM fp_items WHERE id = 1")
            .expect("literal lookup");
        assert_eq!(lit.result.records.len(), 1);
        assert_eq!(
            lit.result.records[0].get("title"),
            Some(&Value::text("alpha"))
        );

        // NULL parameter must never match.
        let null_res = rt
            .execute_query_with_params(sql, &[Value::Null])
            .expect("null param");
        assert!(null_res.result.records.is_empty());

        // Missing key returns 0 rows.
        let miss = rt
            .execute_query_with_params(sql, &[Value::BigInt(999)])
            .expect("miss");
        assert!(miss.result.records.is_empty());

        // Active uncommitted transaction on another connection must not leak
        // uncommitted changes to autocommit reads, and must be visible to itself.
        crate::runtime::mvcc::set_current_connection_id(910_001);
        rt.execute_query("BEGIN").expect("begin");
        rt.execute_query("UPDATE fp_items SET title = 'beta-tx' WHERE id = 2")
            .expect("tx update");
        let own = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("own tx read");
        assert_eq!(
            own.result.records[0].get("title"),
            Some(&Value::text("beta-tx"))
        );

        crate::runtime::mvcc::set_current_connection_id(910_002);
        let other = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("other read");
        assert_eq!(
            other.result.records[0].get("title"),
            Some(&Value::text("beta"))
        );

        crate::runtime::mvcc::set_current_connection_id(910_001);
        rt.execute_query("ROLLBACK").expect("rollback");
        crate::runtime::mvcc::clear_current_connection_id();

        // DELETE immediately hides the row.
        rt.execute_query("DELETE FROM fp_items WHERE id = 1")
            .expect("delete");
        let after_del = rt
            .execute_query("SELECT id, title FROM fp_items WHERE id = 1")
            .expect("after delete");
        assert!(after_del.result.records.is_empty());

        // Cancelled RequestCancellation must abort the fast point lookup.
        let cancel = crate::runtime::query_budget::RequestCancellation::new();
        cancel.cancel();
        let _scope = cancel.install();
        let err = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect_err("cancelled fast point lookup must fail");
        assert!(matches!(
            err,
            RedDBError::QuotaExceeded(ref msg) if msg.contains("query_cancelled")
        ));
    }

    #[test]
    fn hoisted_bulk_insert_uniqueness_and_medium_group_by_parity() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE gb_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)",
        )
        .expect("create");

        // Duplicate PK inside the same batch must fail cleanly.
        let dup_batch = rt
            .execute_query(
                "INSERT INTO gb_items (id, org_id, score) VALUES (1, 1, 10.0), (1, 2, 20.0)",
            )
            .expect_err("duplicate in batch must fail");
        assert!(
            dup_batch
                .to_string()
                .contains("batch insert violates uniqueness rule"),
            "unexpected error: {dup_batch}"
        );

        for base in (1..=2_000i64).step_by(500) {
            let mut vals = Vec::with_capacity(500);
            for i in base..=(base + 499).min(2_000) {
                let org_id = (i % 50) + 1;
                let score = (i % 100) as f64;
                vals.push(format!("({i}, {org_id}, {score:.1})"));
            }
            rt.execute_query(&format!(
                "INSERT INTO gb_items (id, org_id, score) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed 500");
        }

        // Duplicate PK against existing row must fail cleanly.
        let dup_existing = rt
            .execute_query("INSERT INTO gb_items (id, org_id, score) VALUES (500, 1, 99.0)")
            .expect_err("duplicate against existing must fail");
        assert!(
            dup_existing.to_string().to_lowercase().contains("unique")
                || dup_existing.to_string().to_lowercase().contains("primary"),
            "unexpected error: {dup_existing}"
        );

        // Single-pass L1 GROUP BY must match exact oracle (50 groups, 40 rows each).
        let res = rt
            .execute_query(
                "SELECT org_id, COUNT(*) AS cnt, SUM(score) AS sum_s, AVG(score) AS avg_s \
                 FROM gb_items GROUP BY org_id",
            )
            .expect("group by");
        assert_eq!(res.result.records.len(), 50);
        let total_cnt: i64 = res
            .result
            .records
            .iter()
            .map(|r| match r.get("cnt") {
                Some(Value::Integer(n)) => *n,
                other => panic!("unexpected cnt: {other:?}"),
            })
            .sum();
        assert_eq!(total_cnt, 2_000);
    }

    #[test]
    fn sql_table_update_preserves_columnar_schema_and_direct_join_fast_path() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE upd_orgs (id BIGINT PRIMARY KEY, plan VARCHAR(32) NOT NULL)",
        )
        .expect("create orgs");
        rt.execute_query(
            "CREATE TABLE upd_items (\
                id BIGINT PRIMARY KEY, \
                org_id BIGINT NOT NULL, \
                score DOUBLE PRECISION NOT NULL, \
                title VARCHAR(128) NOT NULL\
            )",
        )
        .expect("create items");
        rt.execute_query("INSERT INTO upd_orgs (id, plan) VALUES (1, 'pro'), (2, 'enterprise')")
            .expect("insert orgs");
        rt.execute_query(
            "INSERT INTO upd_items (id, org_id, score, title) VALUES \
             (1, 1, 100.0, 'a'), (2, 1, 600.0, 'b'), (3, 2, 700.0, 'c')",
        )
        .expect("insert items");

        // Perform SQL UPDATEs — previously `kv_key` injected a phantom `"key"`
        // field and downgraded `RowData` from shared `Arc<RowSchema>` to `HashMap`.
        rt.execute_query("UPDATE upd_items SET score = 800.0 WHERE id = 1")
            .expect("update id=1");
        rt.execute_query("UPDATE upd_items SET score = 900.0 WHERE id = 3")
            .expect("update id=3");

        let store = rt.db().store();
        let mgr = store.get_collection("upd_items").expect("upd_items mgr");
        let expected_schema = mgr.column_schema().expect("column schema");
        let mut live_checked = 0usize;
        mgr.scan_for_each(None, |entity| {
            if entity.xmax != 0 {
                return true;
            }
            let row = entity
                .data
                .as_row()
                .expect("SQL table row must remain EntityData::Row after UPDATE");
            assert!(
                row.named.is_none(),
                "UPDATE must not downgrade columnar RowData into row.named HashMap: {:?}",
                row.named
            );
            assert!(
                row.get_field("key").is_none(),
                "UPDATE must not inject synthetic 'key' column into SQL table"
            );
            assert!(
                row.schema
                    .as_ref()
                    .is_some_and(|s| Arc::ptr_eq(s, &expected_schema)),
                "UPDATE must preserve shared Arc<RowSchema>"
            );
            live_checked += 1;
            true
        });
        assert_eq!(live_checked, 3);

        // Updated row lookup must still hit the compiled fast path & return updated value.
        let fast = rt
            .try_fast_param_indexed_lookup(
                "SELECT id, score, title FROM upd_items WHERE id = $1",
                &[Value::BigInt(1)],
            )
            .expect("fast point lookup must stay eligible after UPDATE")
            .expect("lookup ok");
        assert_eq!(fast.result.records.len(), 1);
        assert_eq!(
            fast.result.records[0].get("score"),
            Some(&Value::Float(800.0))
        );

        // Direct INNER JOIN + WHERE + GROUP BY must return exact updated aggregates.
        let join = rt
            .execute_query(
                "SELECT o.plan AS plan, COUNT(*) AS cnt, AVG(i.score) AS avg_s \
                 FROM upd_items i INNER JOIN upd_orgs o ON i.org_id = o.id \
                 WHERE i.score > 500.0 GROUP BY o.plan",
            )
            .expect("join after update");
        assert_eq!(join.result.records.len(), 2);
        let mut by_plan = std::collections::HashMap::new();
        for rec in &join.result.records {
            let plan = match rec.get("plan") {
                Some(Value::Text(s)) => s.to_string(),
                other => panic!("unexpected plan: {other:?}"),
            };
            let cnt = match rec.get("cnt") {
                Some(Value::Integer(n)) => *n,
                Some(Value::BigInt(n)) => *n,
                other => panic!("unexpected cnt: {other:?}"),
            };
            by_plan.insert(plan, cnt);
        }
        assert_eq!(by_plan.get("pro"), Some(&2));
        assert_eq!(by_plan.get("enterprise"), Some(&1));
    }

    /// Writes of a table with a foreign key hold the publication fence before
    /// they come to the checkpoint gate. The checkpoint holds the gate and
    /// waits for the fence, so the write must not wait for the checkpoint.
    #[test]
    fn a_write_that_holds_the_publication_fence_does_not_wait_for_the_checkpoint() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("CREATE TABLE owners (id BIGINT PRIMARY KEY)")
            .expect("create owners");
        rt.execute_query(
            "CREATE TABLE pets (id BIGINT PRIMARY KEY, owner BIGINT, FOREIGN KEY (owner) REFERENCES owners (id))",
        )
        .expect("create pets");
        rt.execute_query("INSERT INTO owners (id) VALUES (1)")
            .expect("owner");
        assert!(rt.needs_constraint_publication("pets"));
        let index_store = rt.index_store_ref();
        let store = rt.db().store();
        let locks = rt.locks_to_change("pets");

        let (took, inserted) = std::thread::scope(|scope| {
            // The INSERT takes the same locks again below; this is its first part.
            let held = locks.lock();
            let checkpoint = scope.spawn(|| {
                let _gate = index_store.admit_checkpoint().expect("nobody is inside");
                let _fence = store.vault_publication_lock.lock();
            });
            let started = std::time::Instant::now();
            while !index_store.checkpoint_closed_the_gate() {
                assert!(started.elapsed() < std::time::Duration::from_secs(20));
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let started = std::time::Instant::now();
            let inserted = rt.execute_query("INSERT INTO pets (id, owner) VALUES (7, 1)");
            let took = started.elapsed();
            drop(held);
            checkpoint.join().expect("checkpoint");
            (took, inserted)
        });
        assert_eq!(inserted.expect("insert").affected_rows, 1);
        // Without the exception the INSERT waits five seconds at the gate.
        assert!(
            took < std::time::Duration::from_secs(3),
            "the INSERT waited {took:?} for a checkpoint that waited for it"
        );
    }

    #[test]
    fn fast_point_lookup_stays_lock_free_on_untouched_rows_under_active_writer() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("CREATE TABLE conc_pk (id BIGINT PRIMARY KEY, name TEXT)")
            .expect("create");
        rt.execute_query("INSERT INTO conc_pk (id, name) VALUES (1, 'one'), (2, 'two')")
            .expect("seed");

        // Warm fast path cache.
        let sql = "SELECT id, name FROM conc_pk WHERE id = $1";
        let warm = rt
            .try_fast_param_indexed_lookup(sql, &[Value::BigInt(2)])
            .expect("warm fast path")
            .expect("warm ok");
        assert_eq!(warm.result.records.len(), 1);

        // Simulate an active concurrent writer XID.
        let snap_mgr = rt.snapshot_manager();
        let active_xid = snap_mgr.begin();

        // Reading untouched row id=2 via unique PK fast path must succeed without
        // blocking or falling back even while `active_xid` is in flight.
        let hit = rt
            .try_fast_param_indexed_lookup(sql, &[Value::BigInt(2)])
            .expect("unique PK lookup of untouched row must stay on fast path under active writer")
            .expect("hit ok");
        assert_eq!(hit.result.records.len(), 1);
        assert_eq!(hit.result.records[0].get("name"), Some(&Value::text("two")));

        // `await_real_writers_of` must wake via Condvar promptly on commit.
        let snap_mgr_bg = Arc::clone(&snap_mgr);
        let t0 = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            snap_mgr_bg.commit(active_xid);
        });
        assert!(snap_mgr.await_real_writers_of("conc_pk", std::time::Duration::from_secs(2)));
        handle.join().expect("join writer");
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(500),
            "Condvar wakeup took unexpectedly long: {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn serverless_paged_vacuum_full_after_updates_and_80pct_delete_shrinks_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("svl_vac.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .expect("serverless profile");
        let rt = RedDBRuntime::with_options(opts).expect("open serverless");

        rt.execute_query(
            "CREATE TABLE sv_items (\
                id BIGINT PRIMARY KEY, \
                org_id BIGINT NOT NULL, \
                score DOUBLE PRECISION NOT NULL, \
                payload TEXT NOT NULL\
            )",
        )
        .expect("create");
        rt.execute_query("CREATE INDEX sv_items_org_score_idx ON sv_items (org_id, score)")
            .expect("index");

        for base in (1..=2_000i64).step_by(500) {
            let mut vals = Vec::with_capacity(500);
            for i in base..=(base + 499) {
                vals.push(format!(
                    "({i}, {}, {:.1}, 'payload-record-number-{i}-padding-for-multi-page-btree')",
                    (i % 50) + 1,
                    (i % 1000) as f64
                ));
            }
            rt.execute_query(&format!(
                "INSERT INTO sv_items (id, org_id, score, payload) VALUES {}",
                vals.join(", ")
            ))
            .expect("insert 500");
        }
        rt.execute_query("VACUUM FULL").expect("initial compact");
        let size_full = std::fs::metadata(&db_path).expect("meta full").len();

        for i in 1..=30i64 {
            rt.execute_query(&format!(
                "UPDATE sv_items SET score = {}.5 WHERE id = {i}",
                i * 10
            ))
            .expect("update");
        }
        rt.execute_query("DELETE FROM sv_items WHERE id > 400")
            .expect("delete 80%");
        rt.execute_query("VACUUM FULL").expect("vacuum full");

        let cnt = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM sv_items")
            .expect("count");
        assert_eq!(cnt.result.records[0].get("cnt"), Some(&Value::Integer(400)));

        let size_after = std::fs::metadata(&db_path).expect("meta after").len();
        assert!(
            size_after < size_full,
            "serverless VACUUM FULL after UPDATE + 80% DELETE must shrink .rdb \
             (before={size_full} bytes, after={size_after} bytes)"
        );
    }

    #[test]
    fn embedded_write_through_concurrent_point_updates_coalesce_and_survive_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("embedded_concurrent_upd.rdb");
        let opts = RedDBOptions::persistent(&db_path);

        {
            let rt = Arc::new(RedDBRuntime::with_options(opts.clone()).expect("open embedded"));
            rt.execute_query(
                "CREATE TABLE emb_items (\
                    id BIGINT PRIMARY KEY, \
                    org_id BIGINT NOT NULL, \
                    score DOUBLE PRECISION NOT NULL, \
                    note TEXT NOT NULL\
                )",
            )
            .expect("create");
            rt.execute_query("CREATE INDEX emb_items_org_idx ON emb_items (org_id)")
                .expect("idx");
            let mut vals = Vec::with_capacity(200);
            for i in 1..=200i64 {
                vals.push(format!("({i}, {}, {i}.0, 'init-{i}')", (i % 10) + 1));
            }
            rt.execute_query(&format!(
                "INSERT INTO emb_items (id, org_id, score, note) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed 200");

            // 2 concurrent writers updating disjoint PK ranges + 2 concurrent readers.
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut handles = Vec::new();
            for w in 0..2i64 {
                let rt = Arc::clone(&rt);
                handles.push(std::thread::spawn(move || {
                    let start = w * 100 + 1;
                    for id in start..(start + 100) {
                        rt.execute_query(&format!(
                            "UPDATE emb_items SET score = {}.5, note = 'upd-{id}' WHERE id = {id}",
                            id * 10
                        ))
                        .expect("concurrent embedded point update");
                    }
                }));
            }
            let mut reader_handles = Vec::new();
            for r in 0..2i64 {
                let rt = Arc::clone(&rt);
                let done = Arc::clone(&done);
                reader_handles.push(std::thread::spawn(move || {
                    let mut reads = 0usize;
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        let id = ((reads as i64 + r * 37) % 200) + 1;
                        let res = rt
                            .execute_query(&format!(
                                "SELECT id, score, note FROM emb_items WHERE id = {id}"
                            ))
                            .expect("concurrent embedded point read");
                        assert_eq!(res.result.records.len(), 1);
                        reads += 1;
                    }
                    assert!(reads > 0);
                }));
            }
            for h in handles {
                h.join().expect("writer join");
            }
            done.store(true, std::sync::atomic::Ordering::Release);
            for h in reader_handles {
                h.join().expect("reader join");
            }
        }

        // Cold reopen from disk (replays embedded WAL + snapshot) and verify 100% durability.
        let rt = RedDBRuntime::with_options(opts).expect("cold reopen embedded");
        for id in [1i64, 50, 100, 101, 150, 200] {
            let res = rt
                .execute_query(&format!(
                    "SELECT score, note FROM emb_items WHERE id = {id}"
                ))
                .expect("verify reopened row");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(
                res.result.records[0].get("score"),
                Some(&Value::Float((id * 10) as f64 + 0.5))
            );
            assert_eq!(
                res.result.records[0].get("note"),
                Some(&Value::text(format!("upd-{id}")))
            );
        }
    }

    #[test]
    fn batched_boot_seeding_preserves_configs_and_contracts_across_cold_reopen() {
        for (label, preset) in [
            ("embedded", None),
            (
                "serverless",
                Some(crate::storage::StorageDeployPreset::Serverless),
            ),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let db_path = dir.path().join(format!("boot_{label}.rdb"));
            let mut opts = RedDBOptions::persistent(&db_path);
            if let Some(p) = preset {
                opts = opts
                    .with_storage_profile(p.selection())
                    .expect("storage profile");
            }
            {
                let rt = RedDBRuntime::with_options(opts.clone()).expect("fresh boot");
                assert_eq!(
                    rt.db().store().get_config("storage.deploy.profile"),
                    Some(Value::text(label)),
                    "{label}: storage.deploy.profile must reflect active profile"
                );
                assert!(
                    rt.db()
                        .store()
                        .get_config("ai.max_embedding_inputs")
                        .is_some(),
                    "{label}: ai config must be seeded"
                );
                assert!(
                    rt.db().store().get_config("vcs.default_branch").is_some(),
                    "{label}: vcs config must be seeded"
                );
                assert!(
                    rt.db().store().get_config("durability.mode").is_some(),
                    "{label}: critical matrix keys must be healed"
                );
                for sys_col in ["red.config", "red.vault", "red.control_events"] {
                    assert!(
                        rt.db().collection_contract(sys_col).is_some(),
                        "{label}: system contract {sys_col} must be persisted"
                    );
                }
            }
            // Cold reopen and verify every seeded config and contract survived durably.
            let reopened = RedDBRuntime::with_options(opts).expect("cold reopen");
            assert_eq!(
                reopened.db().store().get_config("storage.deploy.profile"),
                Some(Value::text(label))
            );
            assert!(reopened
                .db()
                .store()
                .get_config("ai.max_embedding_inputs")
                .is_some());
            assert!(reopened
                .db()
                .store()
                .get_config("vcs.default_branch")
                .is_some());
            for sys_col in ["red.config", "red.vault", "red.control_events"] {
                assert!(
                    reopened.db().collection_contract(sys_col).is_some(),
                    "{label}: system contract {sys_col} must survive cold reopen"
                );
            }
        }
    }

    #[test]
    fn wave3_canonical_key_and_change_event_stay_compact() {
        assert!(
            std::mem::size_of::<reddb_types::CanonicalKey>() <= 32,
            "CanonicalKey regressed above 32B: {}",
            std::mem::size_of::<reddb_types::CanonicalKey>()
        );
        assert!(
            std::mem::size_of::<crate::replication::cdc::ChangeEvent>() <= 128,
            "ChangeEvent regressed above 128B: {}",
            std::mem::size_of::<crate::replication::cdc::ChangeEvent>()
        );
    }

    #[test]
    fn fast_range_limit_with_tie_breaker_matches_full_executor_after_updates() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, title TEXT NOT NULL)",
        )
        .expect("create table");
        rt.execute_query("CREATE INDEX items_org_score_idx ON items (org_id, score)")
            .expect("create composite index");

        // Insert 120 rows for org_id=7 with deliberate duplicate scores so
        // tie-breaking (`ORDER BY score DESC, id ASC`) across the LIMIT/OFFSET
        // boundary is thoroughly exercised.
        for i in 1..=120i64 {
            let score = ((i % 25) as f64) * 10.0 + 50.0; // 50.0..290.0 with 4-5 ties per score
            rt.execute_query(&format!(
                "INSERT INTO items (id, org_id, score, title) VALUES ({i}, 7, {score}, 'item-{i}')"
            ))
            .expect("insert");
        }
        // Perform real UPDATEs and DELETEs to generate MVCC versions and index updates.
        rt.execute_query("UPDATE items SET score = 260.0, title = 'updated-10' WHERE id = 10")
            .expect("update");
        rt.execute_query("DELETE FROM items WHERE id IN (2, 15, 25)")
            .expect("delete");

        let sql = "SELECT id, title, score FROM items WHERE org_id = $1 AND score BETWEEN $2 AND $3 ORDER BY score DESC, id ASC LIMIT 12 OFFSET 5";
        let params = [Value::BigInt(7), Value::Float(100.0), Value::Float(270.0)];
        let fast = rt
            .try_fast_param_range_limit_lookup(sql, &params)
            .expect("composite range fast path must fire")
            .expect("fast range ok");
        assert!(
            fast.result.stats.rows_scanned < 90,
            "composite .rev() scan must stop early (scanned={})",
            fast.result.stats.rows_scanned
        );

        let full = rt
            .execute_query(
                "SELECT id, title, score FROM items WHERE org_id = 7 AND score BETWEEN 100.0 AND 270.0 ORDER BY score DESC, id ASC LIMIT 12 OFFSET 5",
            )
            .expect("full sql");
        assert_eq!(fast.result.records.len(), full.result.records.len());
        assert_eq!(fast.result.records.len(), 12);
        for (idx, (f_rec, e_rec)) in fast
            .result
            .records
            .iter()
            .zip(full.result.records.iter())
            .enumerate()
        {
            for col in ["id", "title", "score"] {
                assert_eq!(
                    f_rec.get(col),
                    e_rec.get(col),
                    "row {idx} col {col} mismatch between fast range and full SQL"
                );
            }
        }

        // Inside an explicit transaction, the fast path must return None so
        // uncommitted writes are visible through the snapshot-retained executor.
        rt.execute_query("BEGIN").expect("begin");
        assert!(
            rt.try_fast_param_range_limit_lookup(sql, &params).is_none(),
            "fast range path must yield inside explicit transaction"
        );
        rt.execute_query("ROLLBACK").expect("rollback");
    }

    #[test]
    fn fast_literal_in_lookup_matches_full_executor_and_rejects_not_in() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, title TEXT NOT NULL, score DOUBLE PRECISION NOT NULL)",
        )
        .expect("create table");
        for i in 1..=50i64 {
            rt.execute_query(&format!(
                "INSERT INTO items (id, title, score) VALUES ({i}, 't-{i}', {}.5)",
                i * 2
            ))
            .expect("insert");
        }
        rt.execute_query("UPDATE items SET title = 'changed-12' WHERE id = 12")
            .expect("update");
        rt.execute_query("DELETE FROM items WHERE id = 20")
            .expect("delete");

        // Includes duplicates (12 twice) and missing IDs (20 deleted, 999 absent).
        let in_sql = "SELECT id, title FROM items WHERE id IN (3, 12, 12, 20, 35, 999, 1)";
        let fast = rt
            .try_fast_literal_in_lookup(in_sql)
            .expect("literal IN fast path must fire")
            .expect("fast IN ok");
        let mut fast_rows: Vec<(i64, String)> = fast
            .result
            .records
            .iter()
            .map(|r| {
                let id = extract_int_value(r.get("id").unwrap()).unwrap();
                let title = match r.get("title").unwrap() {
                    Value::Text(s) => s.to_string(),
                    other => panic!("expected text title, got {other:?}"),
                };
                (id, title)
            })
            .collect();
        fast_rows.sort_by_key(|(id, _)| *id);
        assert_eq!(
            fast_rows,
            vec![
                (1, "t-1".to_string()),
                (3, "t-3".to_string()),
                (12, "changed-12".to_string()),
                (35, "t-35".to_string()),
            ]
        );

        // `NOT IN` must never match the IN fast path.
        assert!(
            rt.try_fast_literal_in_lookup("SELECT id, title FROM items WHERE id NOT IN (1, 2, 3)")
                .is_none(),
            "NOT IN must fall back to the full SQL executor"
        );
        let not_in = rt
            .execute_query("SELECT id FROM items WHERE id NOT IN (1, 2, 3)")
            .expect("NOT IN full sql");
        assert_eq!(not_in.result.records.len(), 46); // 50 - 1 deleted (20) - 3 excluded
    }

    #[test]
    fn wave4_update_plan_cache_hits_and_bigint_point_update_preserves_columnar() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL)",
        )
        .expect("create table");
        for id in 1..=20i64 {
            rt.execute_query(&format!(
                "INSERT INTO accounts (id, balance, note) VALUES ({id}, {}, 'n-{id}')",
                id * 100
            ))
            .expect("insert");
        }
        // Single-row INSERTs should already be stored in columnar layout (named == None).
        let manager = rt
            .db()
            .store()
            .get_collection("accounts")
            .expect("accounts");
        let mut columnar_rows = 0usize;
        manager.for_each_entity(|e| {
            if let crate::storage::EntityData::Row(row) = &e.data {
                if row.named.is_none() && row.schema.is_some() {
                    columnar_rows += 1;
                }
            }
            true
        });
        assert_eq!(columnar_rows, 20, "single-row INSERT must stay columnar");

        // The short way does not need the shared plan. It does not read parentheses.
        // Repeated normalized UPDATEs with different BIGINT PK literals must populate
        // and reuse the normalized plan cache (`PlanCache::peek` on the read-lock hot
        // path does not mutate `hits`, so verify the normalized shape entry exists
        // and carries `parameter_count == 2` across all 10 varying literal updates).
        for id in 1..=10i64 {
            rt.execute_query(&format!(
                "UPDATE accounts SET balance = {} WHERE (id = {id})",
                id * 1000
            ))
            .expect("update");
        }
        let (shape, binds) = crate::storage::query::planner::cache_key::normalize_and_extract(
            "UPDATE accounts SET balance = 7000 WHERE (id = 7)",
        );
        assert_eq!(binds.len(), 2);
        let cache = rt.inner.query_cache.read();
        let cached = cache
            .peek(&shape)
            .expect("normalized UPDATE shape must be cached (not bypassed as volatile)");
        assert_eq!(cached.parameter_count, 2);
        drop(cache);
        let check = rt
            .execute_query("SELECT balance FROM accounts WHERE id = 7")
            .expect("select updated");
        assert_eq!(check.result.records.len(), 1);
        assert_eq!(
            check.result.records[0].get("balance"),
            Some(&Value::BigInt(7000))
        );
    }

    #[test]
    fn wave_1_fast_point_lookup_works_on_checkpointed_persistent_table() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("wave_1_backed.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("open persistent db");
        rt.execute_query(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, score INT NOT NULL)",
        )
        .expect("create table");
        // Multi-row SQL INSERT exercises the columnar batch fast path.
        let values = (1..=25i64)
            .map(|id| format!("({id}, 'u-{id}', {})", id * 10))
            .collect::<Vec<_>>()
            .join(", ");
        let inserted = rt
            .execute_query(&format!(
                "INSERT INTO users (id, name, score) VALUES {values}"
            ))
            .expect("batch insert");
        assert_eq!(inserted.affected_rows, 25);

        rt.checkpoint()
            .expect("checkpoint so table has paged backing");

        let mgr = rt.db().store().get_collection("users").expect("users");
        assert!(
            mgr.has_backing(),
            "checkpointed persistent table must have paged backing"
        );

        let hit = rt
            .try_fast_param_indexed_lookup(
                "SELECT id, name, score FROM users WHERE id = $1",
                &[Value::Integer(17)],
            )
            .expect("fast point lookup must run on backed table")
            .expect("query ok");
        assert_eq!(hit.result.records.len(), 1);
        assert_eq!(
            hit.result.records[0].get("name"),
            Some(&Value::text("u-17"))
        );

        rt.execute_query("UPDATE users SET score = 999 WHERE id = 17")
            .expect("update");
        rt.execute_query("DELETE FROM users WHERE id = 5")
            .expect("delete");

        let updated = rt
            .try_fast_param_indexed_lookup(
                "SELECT id, score FROM users WHERE id = $1",
                &[Value::Integer(17)],
            )
            .expect("fast lookup after update")
            .expect("ok");
        assert_eq!(
            updated.result.records[0].get("score"),
            Some(&Value::Integer(999))
        );

        let deleted = rt
            .try_fast_param_indexed_lookup(
                "SELECT id FROM users WHERE id = $1",
                &[Value::Integer(5)],
            )
            .expect("fast lookup after delete")
            .expect("ok");
        assert!(deleted.result.records.is_empty());
    }

    #[test]
    fn wave_1_concurrent_oltp_pk_reads_stay_linearizable_during_updates() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let rt = std::sync::Arc::new(RedDBRuntime::in_memory().expect("in_memory"));
        rt.execute_query(
            "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL)",
        )
        .expect("create table");
        let vals = (1..=64i64)
            .map(|id| format!("({id}, 100, 'init-{id}')"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!(
            "INSERT INTO accounts (id, balance, note) VALUES {vals}"
        ))
        .expect("seed");

        // Warm the compiled fast point-lookup plan.
        let warm = rt
            .try_fast_param_indexed_lookup(
                "SELECT id, balance FROM accounts WHERE id = $1",
                &[Value::Integer(1)],
            )
            .expect("warm fast lookup")
            .expect("ok");
        assert_eq!(warm.result.records.len(), 1);

        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let fast_hits = std::sync::Arc::new(AtomicUsize::new(0));

        let mut writers = Vec::new();
        for t in 0..2i64 {
            let rt_w = std::sync::Arc::clone(&rt);
            let stop_w = std::sync::Arc::clone(&stop);
            writers.push(std::thread::spawn(move || {
                let mut iter = 0i64;
                while !stop_w.load(Ordering::Relaxed) && iter < 150 {
                    let id = ((iter * 7 + t * 13) % 64) + 1;
                    let bal = 100 + iter + 1;
                    rt_w.execute_query(&format!(
                        "UPDATE accounts SET balance = {bal} WHERE id = {id}"
                    ))
                    .expect("concurrent update");
                    iter += 1;
                }
            }));
        }

        let mut readers = Vec::new();
        for t in 0..4i64 {
            let rt_r = std::sync::Arc::clone(&rt);
            let stop_r = std::sync::Arc::clone(&stop);
            let hits_r = std::sync::Arc::clone(&fast_hits);
            readers.push(std::thread::spawn(move || {
                for iter in 0..400i64 {
                    if stop_r.load(Ordering::Relaxed) {
                        break;
                    }
                    let id = ((iter * 11 + t * 5) % 64) + 1;
                    let res = match rt_r.try_fast_param_indexed_lookup(
                        "SELECT id, balance FROM accounts WHERE id = $1",
                        &[Value::Integer(id)],
                    ) {
                        Some(r) => {
                            hits_r.fetch_add(1, Ordering::Relaxed);
                            r.expect("fast read ok")
                        }
                        None => rt_r
                            .execute_query_with_params(
                                "SELECT id, balance FROM accounts WHERE id = $1",
                                &[Value::Integer(id)],
                            )
                            .expect("fallback read ok"),
                    };
                    assert_eq!(
                        res.result.records.len(),
                        1,
                        "existing PK row {id} must never disappear mid-update"
                    );
                    let got_id =
                        extract_int_value(res.result.records[0].get("id").unwrap()).unwrap();
                    let got_bal =
                        extract_int_value(res.result.records[0].get("balance").unwrap()).unwrap();
                    assert_eq!(got_id, id);
                    assert!(got_bal >= 100, "balance must be monotonic >= 100");
                }
            }));
        }

        for r in readers {
            r.join().expect("reader thread");
        }
        stop.store(true, Ordering::Relaxed);
        for w in writers {
            w.join().expect("writer thread");
        }
        assert!(
            fast_hits.load(Ordering::Relaxed) > 1000,
            "majority of concurrent PK reads must stay on fast path during updates, got {}",
            fast_hits.load(Ordering::Relaxed)
        );
    }

    #[test]
    fn wave_2_fast_kv_command_roundtrip_and_fallback() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("CREATE KV cache_kv").expect("create kv");

        // Plain non-keyword identifier key hits the Express KV fast path.
        let put_plain = rt
            .try_fast_kv_command("KV PUT cache_kv.user_42 = 'hello-plain'")
            .expect("plain KV PUT hits fast path")
            .expect("KV PUT succeeds");
        assert_eq!(put_plain.affected_rows, 1);

        let get_plain = rt
            .try_fast_kv_command("KV GET cache_kv.user_42")
            .expect("plain KV GET hits fast path")
            .expect("KV GET succeeds");
        assert_eq!(get_plain.result.records.len(), 1);
        assert_eq!(
            get_plain.result.records[0].get("value"),
            Some(&Value::text("hello-plain"))
        );

        // Single-quoted key with colon hits the Express KV fast path cleanly.
        let put_res = rt
            .try_fast_kv_command("KV PUT cache_kv.'user:42' = 'hello-world'")
            .expect("quoted KV PUT hits fast path")
            .expect("KV PUT succeeds");
        assert_eq!(put_res.affected_rows, 1);

        let get_res = rt
            .try_fast_kv_command("KV GET cache_kv.'user:42'")
            .expect("quoted KV GET hits fast path")
            .expect("KV GET succeeds");
        assert_eq!(get_res.result.records.len(), 1);
        assert_eq!(
            get_res.result.records[0].get("value"),
            Some(&Value::text("hello-world"))
        );

        // Unquoted colons and RQL keyword tokens (like bare `k` -> Token::K) must
        // fall back to the RQL parser so PUT/GET/DELETE normalize identically.
        assert!(rt
            .try_fast_kv_command("KV PUT cache_kv.user:42 = 'v'")
            .is_none());
        assert!(rt
            .try_fast_kv_command("KV PUT conf_kv_del.k = 'v'")
            .is_none());
        assert!(rt.try_fast_kv_command("KV GET conf_kv_del.k").is_none());

        rt.execute_query("KV PUT conf_kv_del.k = 'v'")
            .expect("keyword-key PUT");
        let del = rt
            .execute_query("KV DELETE conf_kv_del.k")
            .expect("keyword-key DELETE");
        assert_eq!(
            del.affected_rows, 1,
            "KV DELETE must match KV PUT for RQL keyword-token keys like `k`"
        );

        assert!(rt
            .try_fast_kv_command("KV PUT cache_kv.user_42 = 'v' TTL 60s")
            .is_none());
        assert!(rt
            .try_fast_kv_command("KV PUT cache_kv.user_42 = 'it\\'s'")
            .is_none());
        assert!(rt.try_fast_kv_command("KV GET a.b.c").is_none());
    }

    #[test]
    fn wave_4a_fast_param_insert_and_fallback() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE fast_orders (id BIGINT PRIMARY KEY, amount BIGINT, status TEXT)",
        )
        .expect("create table");

        let sql = "INSERT INTO fast_orders (id, amount, status) VALUES ($1, $2, $3)";
        let first = rt
            .execute_query_with_params(
                sql,
                &[Value::Integer(1), Value::Integer(500), Value::text("paid")],
            )
            .expect("first fast param insert");
        assert_eq!(first.affected_rows, 1);
        assert_eq!(first.engine, "runtime-dml-fast");

        // Second insert reuses the cached FastParamInsertPlan and enforces PK uniqueness.
        let dup = rt.execute_query_with_params(
            sql,
            &[Value::Integer(1), Value::Integer(900), Value::text("paid")],
        );
        assert!(dup.is_err(), "duplicate primary key must be rejected");

        let second = rt
            .execute_query_with_params(
                sql,
                &[Value::Integer(2), Value::Integer(750), Value::text("open")],
            )
            .expect("second fast param insert");
        assert_eq!(second.affected_rows, 1);
        assert_eq!(second.engine, "runtime-dml-fast");

        let read = rt
            .execute_query("SELECT id, amount, status FROM fast_orders WHERE id = 2")
            .expect("select inserted row");
        assert_eq!(read.result.records.len(), 1);
        assert_eq!(
            read.result.records[0].get("amount"),
            Some(&Value::BigInt(750))
        );
        assert_eq!(
            read.result.records[0].get("status"),
            Some(&Value::text("open"))
        );

        // Standalone UNIQUE index must still be enforced after contract-rule dedup.
        rt.execute_query("CREATE UNIQUE INDEX idx_fast_orders_status ON fast_orders (status)")
            .expect("create unique index");
        let dup_unique = rt.execute_query_with_params(
            sql,
            &[Value::Integer(3), Value::Integer(100), Value::text("open")],
        );
        assert!(
            dup_unique.is_err(),
            "standalone unique index conflict must still be rejected"
        );

        // Parameter count mismatch falls back cleanly to standard validation error.
        let bad_params = rt.execute_query_with_params(sql, &[Value::Integer(4)]);
        assert!(bad_params.is_err());

        // RETURNING falls back to full DML path.
        let with_ret = rt
            .execute_query_with_params(
                "INSERT INTO fast_orders (id, amount, status) VALUES ($1, $2, $3) RETURNING id",
                &[Value::Integer(4), Value::Integer(123), Value::text("new")],
            )
            .expect("returning insert");
        assert_eq!(with_ret.engine, "runtime-dml");
        assert_eq!(with_ret.result.records.len(), 1);
    }

    #[test]
    fn fast_param_insert_coalesces_concurrent_wal_durable_grouped_commits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("fast_param_grouped.rdb");
        let options = crate::RedDBOptions::persistent(&db_path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_group_commit_window_ms(5)
            .with_group_commit_max_statements(32);
        let rt = std::sync::Arc::new(RedDBRuntime::with_options(options).expect("open runtime"));
        rt.execute_query(
            "CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT, payload TEXT)",
        )
        .expect("create table");

        // Warm FastParamInsertPlan once so all 8 workers hit the compiled path.
        let sql = "INSERT INTO accounts (id, tenant, balance, payload) VALUES ($1, $2, $3, $4)";
        let warm = rt
            .execute_query_with_params(
                sql,
                &[
                    Value::Integer(0),
                    Value::text("t0"),
                    Value::Integer(100),
                    Value::text("seed"),
                ],
            )
            .expect("warm insert");
        assert_eq!(warm.engine, "runtime-dml-fast");
        let fsyncs_before = rt.db().store().wal_fsync_count();

        const WORKERS: usize = 8;
        const ROWS_PER_WORKER: usize = 16;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(WORKERS));
        let mut handles = Vec::with_capacity(WORKERS);
        for w in 0..WORKERS {
            let rt_w = std::sync::Arc::clone(&rt);
            let barrier_w = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_w.wait();
                for i in 0..ROWS_PER_WORKER {
                    let id = (w * 1000 + i + 1) as i64;
                    let res = rt_w
                        .execute_query_with_params(
                            sql,
                            &[
                                Value::Integer(id),
                                Value::text(format!("tenant-{w}")),
                                Value::Integer(id * 10),
                                Value::text("x".repeat(64)),
                            ],
                        )
                        .expect("concurrent fast param insert");
                    assert_eq!(res.affected_rows, 1);
                    assert_eq!(res.engine, "runtime-dml-fast");
                }
            }));
        }
        for h in handles {
            h.join().expect("worker join");
        }
        // Snapshot burst fsyncs before `SELECT COUNT(*)` triggers any L2 result-cache write.
        let burst_fsyncs = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(fsyncs_before);

        let count_res = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM accounts")
            .expect("count accounts");
        assert_eq!(
            count_res.result.records[0].get("cnt"),
            Some(&Value::Integer((1 + WORKERS * ROWS_PER_WORKER) as i64))
        );

        // Verify WAL coalescing occurred during the concurrent burst (fewer
        // fsyncs than total concurrent writes) when the paged WAL coordinator
        // is active.
        let total_writes = (WORKERS * ROWS_PER_WORKER) as u64;
        if burst_fsyncs > 0 {
            assert!(
                burst_fsyncs < total_writes,
                "expected FastParamInsertPlan to coalesce grouped WAL fsyncs across 8 writers (burst_fsyncs={burst_fsyncs}, writes={total_writes})"
            );
        }
    }

    #[test]
    fn pk_striped_fast_param_insert_enforces_exact_single_winner_on_same_pk_race() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("race_items.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        let rt = std::sync::Arc::new(RedDBRuntime::with_options(options).expect("open runtime"));
        rt.execute_query(
            "CREATE TABLE race_items (id BIGINT PRIMARY KEY, worker TEXT, payload TEXT)",
        )
        .expect("create table");

        let sql = "INSERT INTO race_items (id, worker, payload) VALUES ($1, $2, $3)";
        let warm = rt
            .execute_query_with_params(
                sql,
                &[Value::Integer(0), Value::text("seed"), Value::text("ok")],
            )
            .expect("warm insert");
        assert_eq!(warm.engine, "runtime-dml-fast");

        const WORKERS: usize = 8;
        const ROUNDS: usize = 24;
        for round in 1..=ROUNDS {
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(WORKERS));
            let winners = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let losers = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut handles = Vec::with_capacity(WORKERS);
            for w in 0..WORKERS {
                let rt_w = std::sync::Arc::clone(&rt);
                let barrier_w = std::sync::Arc::clone(&barrier);
                let winners_w = std::sync::Arc::clone(&winners);
                let losers_w = std::sync::Arc::clone(&losers);
                handles.push(std::thread::spawn(move || {
                    barrier_w.wait();
                    match rt_w.execute_query_with_params(
                        sql,
                        &[
                            Value::Integer(round as i64),
                            Value::text(format!("r{round}-w{w}")),
                            Value::text("payload"),
                        ],
                    ) {
                        Ok(res) => {
                            assert_eq!(res.affected_rows, 1);
                            winners_w.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        }
                        Err(err) => {
                            let msg = err.to_string().to_ascii_lowercase();
                            assert!(
                                msg.contains("unique") || msg.contains("primary key"),
                                "expected uniqueness error on PK race, got: {err}"
                            );
                            losers_w.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                }));
            }
            for h in handles {
                h.join().expect("worker join");
            }
            assert_eq!(
                winners.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "round {round} must admit strictly 1 winner"
            );
            assert_eq!(
                losers.load(std::sync::atomic::Ordering::SeqCst),
                WORKERS - 1,
                "round {round} must reject strictly {} losers",
                WORKERS - 1
            );
        }

        let cnt = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM race_items")
            .expect("count");
        assert_eq!(
            cnt.result.records[0].get("cnt"),
            Some(&Value::Integer((1 + ROUNDS) as i64))
        );

        // Adding a standalone UNIQUE INDEX bumps ddl_epoch and must immediately
        // enforce uniqueness on the newly indexed column as well.
        rt.execute_query("CREATE UNIQUE INDEX idx_race_worker ON race_items (worker)")
            .expect("create unique index");
        let dup_worker = rt.execute_query_with_params(
            sql,
            &[
                Value::Integer(9999),
                Value::text("seed"),
                Value::text("dup"),
            ],
        );
        assert!(
            dup_worker.is_err(),
            "new standalone unique index must reject duplicate worker value"
        );
    }

    #[test]
    fn pk_striped_fast_param_insert_coalesces_under_caller_thread_xlog_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Explicit 0 µs window activates caller-thread XLogFlush leader election
        // + next_leader_cond handoff baton regardless of host disk probe tier.
        let mut options = crate::RedDBOptions::persistent(dir.path().join("race_items.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        options.group_commit.window_us_override = Some(0);
        let rt = std::sync::Arc::new(RedDBRuntime::with_options(options).expect("open runtime"));
        rt.execute_query(
            "CREATE TABLE ledger_items (id BIGINT PRIMARY KEY, acct TEXT, amount BIGINT, memo TEXT)",
        )
        .expect("create table");

        let sql = "INSERT INTO ledger_items (id, acct, amount, memo) VALUES ($1, $2, $3, $4)";
        rt.execute_query_with_params(
            sql,
            &[
                Value::Integer(0),
                Value::text("a0"),
                Value::Integer(1),
                Value::text("seed"),
            ],
        )
        .expect("warm insert");
        let fsyncs_before = rt.db().store().wal_fsync_count();

        const WORKERS: usize = 8;
        const ROWS_PER_WORKER: usize = 20;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(WORKERS));
        let mut handles = Vec::with_capacity(WORKERS);
        for w in 0..WORKERS {
            let rt_w = std::sync::Arc::clone(&rt);
            let barrier_w = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier_w.wait();
                for i in 0..ROWS_PER_WORKER {
                    let id = (w * 1000 + i + 1) as i64;
                    let res = rt_w
                        .execute_query_with_params(
                            sql,
                            &[
                                Value::Integer(id),
                                Value::text(format!("acct-{w}")),
                                Value::Integer(id * 7),
                                Value::text("memo-payload-data"),
                            ],
                        )
                        .expect("insert");
                    assert_eq!(res.affected_rows, 1);
                    assert_eq!(res.engine, "runtime-dml-fast");
                }
            }));
        }
        for h in handles {
            h.join().expect("join");
        }
        let burst_fsyncs = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(fsyncs_before);

        let cnt = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM ledger_items")
            .expect("count");
        assert_eq!(
            cnt.result.records[0].get("cnt"),
            Some(&Value::Integer((1 + WORKERS * ROWS_PER_WORKER) as i64))
        );
        let total_writes = (WORKERS * ROWS_PER_WORKER) as u64;
        // Under zero-linger caller-thread XLogFlush, natural piggybacking
        // coalesces whenever `fdatasync` exceeds the serialized enqueue window
        // (always true in release builds; in unoptimized debug builds on fast
        // idle NVMe a single flush can finish before the next thread exits
        // `vault_publication_lock`, so allow `<= total_writes` in debug).
        #[cfg(not(debug_assertions))]
        assert!(
            burst_fsyncs > 0 && burst_fsyncs < total_writes,
            "expected caller-thread XLogFlush leader election to coalesce fsyncs (burst_fsyncs={burst_fsyncs}, writes={total_writes})"
        );
        #[cfg(debug_assertions)]
        assert!(
            burst_fsyncs > 0 && burst_fsyncs <= total_writes,
            "expected caller-thread XLogFlush leader election to execute at most 1 fsync per write (burst_fsyncs={burst_fsyncs}, writes={total_writes})"
        );
    }

    #[test]
    fn fast_literal_batch_insert_handles_100_rows_types_escapes_and_clean_fallbacks() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE lit_batch (\
                id BIGINT PRIMARY KEY, \
                score DOUBLE PRECISION, \
                active BOOLEAN, \
                note TEXT\
            )",
        )
        .expect("create table");

        // 100-row batch exercising negative ints, floats, scientific notation,
        // NULL, booleans, doubled-quote escaping (`''`), UTF-8, and trailing `;`.
        let mut tuples = Vec::with_capacity(100);
        for i in 1..=100i64 {
            let note = if i == 1 {
                "'it''s fast 🚀'".to_string()
            } else if i == 2 {
                "NULL".to_string()
            } else {
                format!("'row-{i}-payload'")
            };
            let score = if i == 3 {
                "-1.25e2".to_string()
            } else {
                format!("{:.2}", (i as f64) * 1.5)
            };
            let active = if i % 2 == 0 { "TRUE" } else { "FALSE" };
            tuples.push(format!("({i}, {score}, {active}, {note})"));
        }
        let sql = format!(
            "INSERT INTO lit_batch (id, score, active, note) VALUES {};",
            tuples.join(", ")
        );
        let res = rt.execute_query(&sql).expect("fast literal 100-row batch");
        assert_eq!(res.affected_rows, 100);
        assert_eq!(res.engine, "runtime-dml-fast");

        let r1 = rt
            .execute_query("SELECT score, active, note FROM lit_batch WHERE id = 1")
            .expect("row 1");
        assert_eq!(
            r1.result.records[0].get("note"),
            Some(&Value::text("it's fast 🚀"))
        );
        assert_eq!(
            r1.result.records[0].get("active"),
            Some(&Value::Boolean(false))
        );

        let r2 = rt
            .execute_query("SELECT active, note FROM lit_batch WHERE id = 2")
            .expect("row 2");
        assert_eq!(r2.result.records[0].get("note"), Some(&Value::Null));
        assert_eq!(
            r2.result.records[0].get("active"),
            Some(&Value::Boolean(true))
        );

        let r3 = rt
            .execute_query("SELECT score FROM lit_batch WHERE id = 3")
            .expect("row 3");
        assert_eq!(
            r3.result.records[0].get("score"),
            Some(&Value::Float(-125.0))
        );

        // Duplicate PK against existing row must still fail cleanly.
        let dup = rt
            .execute_query(
                "INSERT INTO lit_batch (id, score, active, note) VALUES (50, 1.0, TRUE, 'dup')",
            )
            .expect_err("duplicate PK must fail");
        assert!(
            dup.to_string().to_lowercase().contains("unique")
                || dup.to_string().to_lowercase().contains("primary"),
            "unexpected dup err: {dup}"
        );

        // Backslash escapes, subset columns, RETURNING, ON CONFLICT, and
        // non-literal expressions must cleanly fall back to the full RQL parser.
        let esc_res = rt
            .execute_query(
                "INSERT INTO lit_batch (id, score, active, note) VALUES (101, 12.5, TRUE, 'a\\nb')",
            )
            .expect("fallback backslash escape");
        assert_eq!(esc_res.affected_rows, 1);
        assert_ne!(esc_res.engine, "runtime-dml-fast");

        let subset_res = rt
            .execute_query("INSERT INTO lit_batch (id, note) VALUES (103, 'subset')")
            .expect("fallback subset columns");
        assert_eq!(subset_res.affected_rows, 1);
        assert_ne!(subset_res.engine, "runtime-dml-fast");

        // Non-literal binary expression falls back to full RQL parser (which enforces
        // its canonical foldable-literal diagnostic).
        let expr_err = rt
            .execute_query(
                "INSERT INTO lit_batch (id, score, active, note) VALUES (104, 10.0 + 2.5, TRUE, 'x')",
            )
            .expect_err("non-literal expression falls back to RQL parser");
        assert!(
            expr_err.to_string().contains("Parse error"),
            "unexpected expr err: {expr_err}"
        );

        let ret_res = rt
            .execute_query(
                "INSERT INTO lit_batch (id, score, active, note) VALUES (102, 5.0, FALSE, 'ret') RETURNING id",
            )
            .expect("fallback returning");
        assert_eq!(ret_res.result.records.len(), 1);
        assert_ne!(ret_res.engine, "runtime-dml-fast");

        let upsert_res = rt
            .execute_query(
                "INSERT INTO lit_batch (id, score, active, note) VALUES (102, 9.0, TRUE, 'upserted') \
                 ON CONFLICT (id) DO UPDATE SET score = 9.0, note = 'upserted'",
            )
            .expect("fallback on conflict");
        assert_ne!(upsert_res.engine, "runtime-dml-fast");

        let cnt = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM lit_batch")
            .expect("count");
        assert_eq!(cnt.result.records[0].get("cnt"), Some(&Value::Integer(103)));
    }

    #[test]
    fn parallel_distinct_pk_autocommit_updates_coalesce_and_same_pk_increments_are_exact() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("parallel_pk_updates.rdb");
        let mut options = crate::RedDBOptions::persistent(&path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        options.group_commit.window_us_override = Some(0);
        let rt = std::sync::Arc::new(RedDBRuntime::with_options(options).expect("open runtime"));
        rt.execute_query("CREATE TABLE accounts (id BIGINT PRIMARY KEY, val BIGINT, note TEXT)")
            .expect("create table");
        for id in 1..=16_i64 {
            rt.execute_query_with_params(
                "INSERT INTO accounts (id, val, note) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::Integer(0),
                    Value::Text("seed".into()),
                ],
            )
            .expect("seed row");
        }

        // 1. 8 concurrent writers updating DISTINCT PKs must bypass the old
        //    table-wide mutex and coalesce fsyncs in `row_publication.rs`.
        let fsyncs_before = rt.db().store().wal_fsync_count();
        const WORKERS: usize = 8;
        const ROUNDS: usize = 12;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(WORKERS));
        let mut handles = Vec::with_capacity(WORKERS);
        for w in 0..WORKERS {
            let rt_c = std::sync::Arc::clone(&rt);
            let barrier_c = std::sync::Arc::clone(&barrier);
            let pk = (w + 1) as i64;
            handles.push(std::thread::spawn(move || {
                barrier_c.wait();
                for r in 1..=ROUNDS {
                    rt_c.execute_query_with_params(
                        "UPDATE accounts SET val = $1 WHERE id = $2",
                        &[Value::Integer(r as i64), Value::Integer(pk)],
                    )
                    .expect("distinct pk update");
                }
            }));
        }
        for h in handles {
            h.join().expect("distinct worker");
        }
        let burst_fsyncs = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(fsyncs_before);
        let total_updates = (WORKERS * ROUNDS) as u64;
        if burst_fsyncs > 0 {
            assert!(
                burst_fsyncs < total_updates,
                "expected distinct-PK updates to coalesce fsyncs (burst_fsyncs={burst_fsyncs}, updates={total_updates})"
            );
        }
        for w in 0..WORKERS {
            let pk = (w + 1) as i64;
            let res = rt
                .execute_query_with_params(
                    "SELECT val FROM accounts WHERE id = $1",
                    &[Value::Integer(pk)],
                )
                .expect("select updated row");
            assert_eq!(
                res.result.records[0].get("val"),
                Some(&Value::BigInt(ROUNDS as i64))
            );
        }

        // 2. 8 concurrent writers incrementing the EXACT SAME PK must remain
        //    100% serialized by per-row `lock_row` with zero lost updates.
        const INC_ROUNDS: usize = 8;
        let barrier2 = std::sync::Arc::new(std::sync::Barrier::new(WORKERS));
        let mut handles2 = Vec::with_capacity(WORKERS);
        for _ in 0..WORKERS {
            let rt_c = std::sync::Arc::clone(&rt);
            let barrier_c = std::sync::Arc::clone(&barrier2);
            handles2.push(std::thread::spawn(move || {
                barrier_c.wait();
                for _ in 0..INC_ROUNDS {
                    rt_c.execute_query("UPDATE accounts SET val = val + 1 WHERE id = 16")
                        .expect("same pk increment");
                }
            }));
        }
        for h in handles2 {
            h.join().expect("same pk worker");
        }
        let final_same = rt
            .execute_query("SELECT val FROM accounts WHERE id = 16")
            .expect("select incremented row");
        assert_eq!(
            final_same.result.records[0].get("val"),
            Some(&Value::BigInt((WORKERS * INC_ROUNDS) as i64)),
            "same-PK concurrent increments must never lose an update"
        );
    }

    #[test]
    fn b34_concurrent_32_writers_and_checkpoint_never_hides_committed_point_reads() {
        std::thread::Builder::new()
            .name("b34-main".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("b34_checkpoint_visibility.rdb");
                let mut options = crate::RedDBOptions::persistent(&path)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
                options.group_commit.window_us_override = Some(0);
                let rt =
                    std::sync::Arc::new(RedDBRuntime::with_options(options).expect("open runtime"));
                rt.execute_query(
                    "CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT)",
                )
                .expect("create accounts");

                // Seed 200 initial rows so concurrent point readers can hammer committed
                // rows from tick 0 across the first resident->backed checkpoint transition.
                let mut seed_vals = Vec::with_capacity(200);
                for id in 0..200_i64 {
                    seed_vals.push(format!("({id}, 't{}', {})", id % 10, id * 10));
                }
                rt.execute_query(&format!(
                    "INSERT INTO accounts (id, tenant, balance) VALUES {}",
                    seed_vals.join(", ")
                ))
                .expect("seed batch");

                const WRITERS: usize = 32;
                const SINGLE_PER_WRITER: usize = 32;
                let stop_readers = std::sync::Arc::new(AtomicBool::new(false));
                let reads_done = std::sync::Arc::new(AtomicU64::new(0));
                let barrier = std::sync::Arc::new(std::sync::Barrier::new(WRITERS + 5));

                // 4 concurrent point-reader threads continuously probing committed rows
                // across live resident -> backed checkpoint transitions.
                let mut reader_handles = Vec::new();
                for r_idx in 0..4_usize {
                    let rt_c = std::sync::Arc::clone(&rt);
                    let stop_c = std::sync::Arc::clone(&stop_readers);
                    let reads_c = std::sync::Arc::clone(&reads_done);
                    let barrier_c = std::sync::Arc::clone(&barrier);
                    reader_handles.push(
                        std::thread::Builder::new()
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                barrier_c.wait();
                                let mut i = r_idx as i64;
                                while !stop_c.load(std::sync::atomic::Ordering::Relaxed) {
                                    let target_id = i % 200;
                                    let res = rt_c
                                        .execute_query_with_params(
                                            "SELECT id, tenant, balance FROM accounts WHERE id = $1",
                                            &[Value::Integer(target_id)],
                                        )
                                        .expect("point read must succeed");
                                    assert_eq!(
                                        res.result.records.len(),
                                        1,
                                        "B-34: committed row id={target_id} vanished during concurrent checkpoint!"
                                    );
                                    reads_c.fetch_add(1, Ordering::Relaxed);
                                    i += 1;
                                }
                            })
                            .expect("spawn reader"),
                    );
                }

                // Dedicated background checkpoint thread forcing multiple resident -> backed
                // checkpoint transitions right in the middle of 32 concurrent writers.
                let ckpt_handle = {
                    let rt_c = std::sync::Arc::clone(&rt);
                    let stop_c = std::sync::Arc::clone(&stop_readers);
                    let barrier_c = std::sync::Arc::clone(&barrier);
                    std::thread::Builder::new()
                        .stack_size(8 * 1024 * 1024)
                        .spawn(move || {
                            barrier_c.wait();
                            for _ in 0..3 {
                                if stop_c.load(Ordering::Relaxed) {
                                    break;
                                }
                                rt_c.checkpoint().expect("concurrent checkpoint");
                                std::thread::sleep(std::time::Duration::from_millis(5));
                            }
                        })
                        .expect("spawn checkpoint")
                };

                // 32 concurrent writers inserting both single rows and 25-row batches.
                let mut writer_handles = Vec::with_capacity(WRITERS);
                for w in 0..WRITERS {
                    let rt_c = std::sync::Arc::clone(&rt);
                    let barrier_c = std::sync::Arc::clone(&barrier);
                    writer_handles.push(
                        std::thread::Builder::new()
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                barrier_c.wait();
                                let base_id = 1_000 + (w as i64) * 100;
                                for j in 0..SINGLE_PER_WRITER as i64 {
                                    let id = base_id + j;
                                    rt_c.execute_query_with_params(
                                        "INSERT INTO accounts (id, tenant, balance) VALUES ($1, $2, $3)",
                                        &[
                                            Value::Integer(id),
                                            Value::Text(format!("t{}", id % 10).into()),
                                            Value::Integer(id * 10),
                                        ],
                                    )
                                    .expect("single write");
                                }
                                let batch_base = base_id + SINGLE_PER_WRITER as i64;
                                let mut tuples = Vec::with_capacity(25);
                                for j in 0..25_i64 {
                                    let id = batch_base + j;
                                    tuples.push(format!("({id}, 't{}', {})", id % 10, id * 10));
                                }
                                rt_c.execute_query(&format!(
                                    "INSERT INTO accounts (id, tenant, balance) VALUES {}",
                                    tuples.join(", ")
                                ))
                                .expect("batch write");
                            })
                            .expect("spawn writer"),
                    );
                }

                for h in writer_handles {
                    h.join().expect("writer");
                }
                stop_readers.store(true, Ordering::Relaxed);
                ckpt_handle.join().expect("checkpoint thread");
                for h in reader_handles {
                    h.join().expect("reader");
                }

                // Final checkpoint + 100% point-read verification of EVERY committed row ID!
                rt.checkpoint().expect("final checkpoint");
                assert!(reads_done.load(Ordering::Relaxed) > 0);
                for id in 0..200_i64 {
                    let res = rt
                        .execute_query_with_params(
                            "SELECT id, tenant, balance FROM accounts WHERE id = $1",
                            &[Value::Integer(id)],
                        )
                        .expect("post-checkpoint read seed");
                    assert_eq!(res.result.records.len(), 1, "missing seed row id={id}");
                }
                for w in 0..WRITERS {
                    let base_id = 1_000 + (w as i64) * 100;
                    for j in 0..(SINGLE_PER_WRITER as i64 + 25) {
                        let id = base_id + j;
                        let res = rt
                            .execute_query_with_params(
                                "SELECT id, tenant, balance FROM accounts WHERE id = $1",
                                &[Value::Integer(id)],
                            )
                            .expect("post-checkpoint read writer row");
                        assert_eq!(res.result.records.len(), 1, "missing writer row id={id}");
                    }
                }
            })
            .expect("spawn b34 test")
            .join()
            .expect("b34 test thread");
    }

    #[test]
    fn fast_param_insert_supports_multi_row_parameterized_batches() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("multi_param_batch.rdb");
        let options = crate::RedDBOptions::persistent(&path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query("CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, note TEXT)")
                .expect("create");
            let mut placeholders = Vec::with_capacity(20);
            let mut params = Vec::with_capacity(60);
            for i in 0..20_i64 {
                let b = i * 3;
                placeholders.push(format!("(${}, ${}, ${})", b + 1, b + 2, b + 3));
                params.push(Value::Integer(i + 1));
                params.push(Value::Integer(i % 4));
                params.push(Value::Text(format!("row-{i}").into()));
            }
            let sql = format!(
                "INSERT INTO items (id, grp, note) VALUES {}",
                placeholders.join(", ")
            );
            let res = rt
                .execute_query_with_params(&sql, &params)
                .expect("multi-row param insert");
            assert_eq!(res.engine, "runtime-dml-fast");
            assert_eq!(res.affected_rows, 20);
        }
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        let cnt = reopened
            .execute_query("SELECT COUNT(*) AS cnt FROM items")
            .expect("count");
        assert_eq!(cnt.result.records[0].get("cnt"), Some(&Value::Integer(20)));
    }

    #[test]
    fn try_fast_point_select_inline_hits_for_point_lookup_and_skips_writes_or_scans() {
        let rt = RedDBRuntime::in_memory().expect("in-memory");
        rt.execute_query("CREATE TABLE kv_pts (id BIGINT PRIMARY KEY, val TEXT)")
            .expect("create");
        rt.execute_query("INSERT INTO kv_pts (id, val) VALUES (7, 'lucky')")
            .expect("insert");

        let hit = rt
            .try_fast_point_select_inline(
                "SELECT id, val FROM kv_pts WHERE id = $1",
                &[Value::Integer(7)],
            )
            .expect("point select must hit inline")
            .expect("point select ok");
        assert_eq!(hit.result.records.len(), 1);
        assert_eq!(
            hit.result.records[0].get("val"),
            Some(&Value::Text("lucky".into()))
        );

        assert!(
            rt.try_fast_point_select_inline("UPDATE kv_pts SET val = 'x' WHERE id = 7", &[])
                .is_none(),
            "writes must return None from inline point select"
        );
        assert!(
            rt.try_fast_point_select_inline("SELECT id, COUNT(*) FROM kv_pts GROUP BY id", &[])
                .is_none(),
            "GROUP BY scans must return None from inline point select"
        );
    }

    #[test]
    fn m14_fast_param_update_mixed_oltp_concurrent_readers_and_writers_are_exact() {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("m14_mixed_oltp.rdb");
                let options = crate::RedDBOptions::persistent(&path)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
                const ROWS: i64 = 64;
                const WRITERS: usize = 8;
                const UPDATES_PER_WRITER: usize = 25;
                const READERS: usize = 8;

                {
                    let rt = std::sync::Arc::new(
                        RedDBRuntime::with_options(options.clone()).expect("open"),
                    );
                    rt.execute_query(
                        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, balance BIGINT NOT NULL)",
                    )
                    .expect("create");
                    for id in 0..ROWS {
                        rt.execute_query_with_params(
                            "INSERT INTO accounts (id, tenant, balance) VALUES ($1, $2, $3)",
                            &[
                                Value::Integer(id),
                                Value::Text(format!("t{}", id % 8).into()),
                                Value::Integer(1_000),
                            ],
                        )
                        .expect("seed");
                    }

                    // Verify both parameterized and literal single-PK updates hit `runtime-dml-fast`.
                    assert!(
                        rt.resolve_fast_param_update_plan(
                            "UPDATE accounts SET balance = balance + $1 WHERE id = $2"
                        )
                        .is_some(),
                        "FastParamUpdatePlan must compile for accounts"
                    );
                    let param_probe = rt
                        .execute_query_with_params(
                            "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
                            &[Value::Integer(1), Value::Integer(0)],
                        )
                        .expect("param fast update");
                    assert_eq!(param_probe.engine, "runtime-dml-fast");
                    assert_eq!(param_probe.affected_rows, 1);

                    let lit_probe = rt
                        .execute_query("UPDATE accounts SET balance = balance + 1 WHERE id = 1")
                        .expect("literal fast update");
                    assert_eq!(lit_probe.engine, "runtime-dml-fast");
                    assert_eq!(lit_probe.affected_rows, 1);

                    let stop_readers = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let reads_done = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    let barrier = std::sync::Arc::new(std::sync::Barrier::new(WRITERS + READERS));

                    let mut reader_handles = Vec::with_capacity(READERS);
                    for r in 0..READERS {
                        let rt_c = std::sync::Arc::clone(&rt);
                        let stop_c = std::sync::Arc::clone(&stop_readers);
                        let done_c = std::sync::Arc::clone(&reads_done);
                        let barrier_c = std::sync::Arc::clone(&barrier);
                        reader_handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    barrier_c.wait();
                                    let mut i = r as i64;
                                    while !stop_c.load(std::sync::atomic::Ordering::Relaxed) {
                                        let id = i % ROWS;
                                        let res = rt_c
                                            .execute_query_with_params(
                                                "SELECT id, tenant, balance FROM accounts WHERE id = $1",
                                                &[Value::Integer(id)],
                                            )
                                            .expect("concurrent point read");
                                        assert_eq!(
                                            res.result.records.len(),
                                            1,
                                            "row id={id} vanished during concurrent fast updates"
                                        );
                                        match res.result.records[0].get("balance") {
                                            Some(Value::BigInt(b) | Value::Integer(b)) => {
                                                assert!(
                                                    *b >= 1_000,
                                                    "corrupt balance {b} for id={id}"
                                                );
                                            }
                                            other => panic!("unexpected balance {other:?}"),
                                        }
                                        done_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        i += 1;
                                    }
                                })
                                .expect("spawn reader"),
                        );
                    }

                    let mut writer_handles = Vec::with_capacity(WRITERS);
                    for w in 0..WRITERS {
                        let rt_c = std::sync::Arc::clone(&rt);
                        let barrier_c = std::sync::Arc::clone(&barrier);
                        writer_handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    barrier_c.wait();
                                    for step in 0..UPDATES_PER_WRITER {
                                        // Mix colliding hot keys (`step % 8`) and spread keys (`(w*8 + step) % ROWS`).
                                        let id = if step % 2 == 0 {
                                            (step as i64) % 8
                                        } else {
                                            ((w * 8 + step) as i64) % ROWS
                                        };
                                        if w % 2 == 0 {
                                            let res = rt_c
                                                .execute_query_with_params(
                                                    "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
                                                    &[Value::Integer(1), Value::Integer(id)],
                                                )
                                                .expect("concurrent param update");
                                            assert_eq!(res.affected_rows, 1);
                                        } else {
                                            let res = rt_c
                                                .execute_query(&format!(
                                                    "UPDATE accounts SET balance = balance + 1 WHERE id = {id}"
                                                ))
                                                .expect("concurrent literal update");
                                            assert_eq!(res.affected_rows, 1);
                                        }
                                    }
                                })
                                .expect("spawn writer"),
                        );
                    }

                    for h in writer_handles {
                        h.join().expect("writer");
                    }
                    stop_readers.store(true, std::sync::atomic::Ordering::Relaxed);
                    for h in reader_handles {
                        h.join().expect("reader");
                    }
                    assert!(reads_done.load(std::sync::atomic::Ordering::Relaxed) > 0);

                    let expected_sum =
                        ROWS * 1_000 + 2 + (WRITERS * UPDATES_PER_WRITER) as i64;
                    let sum_res = rt
                        .execute_query("SELECT SUM(balance) AS total FROM accounts")
                        .expect("sum");
                    let total = match sum_res.result.records[0].get("total") {
                        Some(Value::BigInt(v) | Value::Integer(v)) => *v,
                        Some(Value::Float(v)) => *v as i64,
                        other => panic!("unexpected SUM(balance): {other:?}"),
                    };
                    assert_eq!(total, expected_sum, "lost update detected under concurrency");

                    // Checkpoint mid-lifecycle and verify FastParamUpdatePlan +
                    // FastPointLookupPlan continue working on post-checkpoint
                    // paged hash indexes as well!
                    rt.checkpoint().expect("checkpoint");
                    let post_ckpt = rt
                        .execute_query_with_params(
                            "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
                            &[Value::Integer(10), Value::Integer(5)],
                        )
                        .expect("post-checkpoint fast update");
                    assert_eq!(post_ckpt.engine, "runtime-dml-fast");
                    assert_eq!(post_ckpt.affected_rows, 1);
                    let read_after = rt
                        .execute_query_with_params(
                            "SELECT id, balance FROM accounts WHERE id = $1",
                            &[Value::Integer(5)],
                        )
                        .expect("post-checkpoint point read");
                    assert_eq!(read_after.result.records.len(), 1);
                }

                // Cold reopen durability verification.
                let reopened = RedDBRuntime::with_options(options).expect("reopen");
                let expected_sum = ROWS * 1_000 + 2 + (WRITERS * UPDATES_PER_WRITER) as i64 + 10;
                let sum_res = reopened
                    .execute_query("SELECT SUM(balance) AS total FROM accounts")
                    .expect("reopen sum");
                let total = match sum_res.result.records[0].get("total") {
                    Some(Value::BigInt(v) | Value::Integer(v)) => *v,
                    Some(Value::Float(v)) => *v as i64,
                    other => panic!("unexpected reopen SUM(balance): {other:?}"),
                };
                assert_eq!(total, expected_sum, "durable sum mismatch after reopen");
            })
            .expect("spawn m14 mixed oltp test")
            .join()
            .expect("m14 mixed oltp thread");
    }

    #[test]
    fn m14_parallel_multi_row_batch_insert_enforces_pk_uniqueness_and_durability() {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("m14_parallel_batch.rdb");
                let options = crate::RedDBOptions::persistent(&path)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
                const THREADS: usize = 8;
                const BATCHES_PER_THREAD: usize = 4;
                const BATCH_SIZE: usize = 50;
                const EXPECTED_UNIQUE: i64 = (THREADS * BATCHES_PER_THREAD * BATCH_SIZE) as i64;

                {
                    let rt = std::sync::Arc::new(
                        RedDBRuntime::with_options(options.clone()).expect("open"),
                    );
                    rt.execute_query(
                        "CREATE TABLE events (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, amount BIGINT NOT NULL)",
                    )
                    .expect("create");

                    // 8 threads inserting 4x50-row batches in parallel (exercises lock-free
                    // normalization, WAL pre-serialization, and `FlatIdRun` out-of-order runs).
                    let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
                    let mut handles = Vec::with_capacity(THREADS);
                    for t in 0..THREADS {
                        let rt_c = std::sync::Arc::clone(&rt);
                        let barrier_c = std::sync::Arc::clone(&barrier);
                        handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    barrier_c.wait();
                                    for b in 0..BATCHES_PER_THREAD {
                                        let base = ((t * BATCHES_PER_THREAD + b) * BATCH_SIZE) as i64;
                                        if b % 2 == 0 {
                                            let mut tuples = Vec::with_capacity(BATCH_SIZE);
                                            for i in 0..BATCH_SIZE as i64 {
                                                let id = base + i;
                                                tuples.push(format!(
                                                    "({id}, 't{}', {})",
                                                    id % 10,
                                                    id * 3
                                                ));
                                            }
                                            let sql = format!(
                                                "INSERT INTO events (id, tenant, amount) VALUES {}",
                                                tuples.join(", ")
                                            );
                                            let res = rt_c.execute_query(&sql).expect("literal batch");
                                            assert_eq!(res.affected_rows, BATCH_SIZE as u64);
                                        } else {
                                            let mut placeholders = Vec::with_capacity(BATCH_SIZE);
                                            let mut params = Vec::with_capacity(BATCH_SIZE * 3);
                                            for i in 0..BATCH_SIZE as i64 {
                                                let id = base + i;
                                                let p = (i as usize) * 3;
                                                placeholders.push(format!(
                                                    "(${}, ${}, ${})",
                                                    p + 1,
                                                    p + 2,
                                                    p + 3
                                                ));
                                                params.push(Value::Integer(id));
                                                params.push(Value::Text(format!("t{}", id % 10).into()));
                                                params.push(Value::Integer(id * 3));
                                            }
                                            let sql = format!(
                                                "INSERT INTO events (id, tenant, amount) VALUES {}",
                                                placeholders.join(", ")
                                            );
                                            let res = rt_c
                                                .execute_query_with_params(&sql, &params)
                                                .expect("param batch");
                                            assert_eq!(res.affected_rows, BATCH_SIZE as u64);
                                        }
                                    }
                                })
                                .expect("spawn batch worker"),
                        );
                    }
                    for h in handles {
                        h.join().expect("batch worker");
                    }

                    // Intra-batch duplicate PK must fail cleanly without leaking any row.
                    assert!(
                        rt.execute_query(
                            "INSERT INTO events (id, tenant, amount) VALUES (90001, 't1', 10), (90001, 't2', 20)"
                        )
                        .is_err(),
                        "intra-batch duplicate PK must fail"
                    );
                    let leak = rt
                        .execute_query("SELECT id FROM events WHERE id = 90001")
                        .expect("check leak");
                    assert_eq!(leak.result.records.len(), 0);

                    // Cross-batch duplicate PK against existing committed rows must fail cleanly.
                    assert!(
                        rt.execute_query(
                            "INSERT INTO events (id, tenant, amount) VALUES (90002, 't1', 10), (0, 't0', 99)"
                        )
                        .is_err(),
                        "duplicate PK against committed row must fail"
                    );
                    let leak2 = rt
                        .execute_query("SELECT id FROM events WHERE id = 90002")
                        .expect("check leak2");
                    assert_eq!(leak2.result.records.len(), 0);

                    // 4 threads racing on the exact same 50-row PK batch: exactly 1 succeeds!
                    let race_barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
                    let wins = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    let mut race_handles = Vec::with_capacity(4);
                    for _ in 0..4 {
                        let rt_c = std::sync::Arc::clone(&rt);
                        let b_c = std::sync::Arc::clone(&race_barrier);
                        let w_c = std::sync::Arc::clone(&wins);
                        race_handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    let tuples: Vec<String> = (50_000..50_050_i64)
                                        .map(|id| format!("({id}, 'race', {id})"))
                                        .collect();
                                    let sql = format!(
                                        "INSERT INTO events (id, tenant, amount) VALUES {}",
                                        tuples.join(", ")
                                    );
                                    b_c.wait();
                                    if rt_c.execute_query(&sql).is_ok() {
                                        w_c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    }
                                })
                                .expect("spawn race"),
                        );
                    }
                    for h in race_handles {
                        h.join().expect("race thread");
                    }
                    assert_eq!(
                        wins.load(std::sync::atomic::Ordering::Relaxed),
                        1,
                        "exactly 1 competing duplicate batch must win"
                    );

                    rt.checkpoint().expect("checkpoint after parallel batches");
                    let cnt = rt
                        .execute_query("SELECT COUNT(*) AS cnt FROM events")
                        .expect("count");
                    assert_eq!(
                        cnt.result.records[0].get("cnt"),
                        Some(&Value::Integer(EXPECTED_UNIQUE + 50))
                    );
                    // Spot-check point reads across every worker's range.
                    for id in (0..EXPECTED_UNIQUE).step_by(17) {
                        let res = rt
                            .execute_query_with_params(
                                "SELECT id, amount FROM events WHERE id = $1",
                                &[Value::Integer(id)],
                            )
                            .expect("point read");
                        assert_eq!(res.result.records.len(), 1, "missing batch row id={id}");
                        assert_eq!(
                            res.result.records[0].get("amount"),
                            Some(&Value::BigInt(id * 3))
                        );
                    }
                }

                // Cold reopen verifies full WAL + checkpoint durability.
                let reopened = RedDBRuntime::with_options(options).expect("reopen");
                let cnt = reopened
                    .execute_query("SELECT COUNT(*) AS cnt FROM events")
                    .expect("reopen count");
                assert_eq!(
                    cnt.result.records[0].get("cnt"),
                    Some(&Value::Integer(EXPECTED_UNIQUE + 50))
                );
                let gb = reopened
                    .execute_query("SELECT tenant, COUNT(*) AS c FROM events GROUP BY tenant")
                    .expect("reopen group by");
                assert_eq!(gb.result.records.len(), 11); // t0..t9 + 'race'
            })
            .expect("spawn m14 parallel batch test")
            .join()
            .expect("m14 parallel batch thread");
    }

    #[test]
    fn m14_fast_param_update_fallbacks_preserve_semantics() {
        let rt = RedDBRuntime::in_memory().expect("in-memory");
        rt.execute_query(
            "CREATE TABLE acct (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, balance BIGINT NOT NULL)",
        )
        .expect("create");
        rt.execute_query("CREATE INDEX idx_acct_tenant ON acct (tenant)")
            .expect("create secondary index");
        rt.execute_query("INSERT INTO acct (id, tenant, balance) VALUES (1, 'alpha', 100)")
            .expect("seed");

        // 1. Updating a secondary-indexed column must fall back and keep index coherent.
        let upd_idx = rt
            .execute_query_with_params(
                "UPDATE acct SET tenant = $1 WHERE id = $2",
                &[Value::Text("beta".into()), Value::Integer(1)],
            )
            .expect("indexed col update");
        assert_eq!(upd_idx.affected_rows, 1);
        let by_old = rt
            .execute_query("SELECT id FROM acct WHERE tenant = 'alpha'")
            .expect("old tenant lookup");
        assert_eq!(by_old.result.records.len(), 0);
        let by_new = rt
            .execute_query("SELECT id FROM acct WHERE tenant = 'beta'")
            .expect("new tenant lookup");
        assert_eq!(by_new.result.records.len(), 1);

        // 2. Explicit BEGIN / UPDATE / ROLLBACK must roll back cleanly.
        rt.execute_query("BEGIN").expect("begin");
        rt.execute_query_with_params(
            "UPDATE acct SET balance = balance + $1 WHERE id = $2",
            &[Value::Integer(500), Value::Integer(1)],
        )
        .expect("tx update");
        rt.execute_query("ROLLBACK").expect("rollback");
        let after_rb = rt
            .execute_query_with_params(
                "SELECT balance FROM acct WHERE id = $1",
                &[Value::Integer(1)],
            )
            .expect("after rollback");
        assert_eq!(
            after_rb.result.records[0].get("balance"),
            Some(&Value::BigInt(100))
        );

        // 3. NOT NULL violation must return error (fallback catches constraint).
        assert!(
            rt.execute_query_with_params(
                "UPDATE acct SET balance = $1 WHERE id = $2",
                &[Value::Null, Value::Integer(1)],
            )
            .is_err(),
            "NOT NULL violation must fail"
        );

        // 4. RETURNING clause must fall back and return updated row.
        let ret = rt
            .execute_query_with_params(
                "UPDATE acct SET balance = balance + $1 WHERE id = $2 RETURNING id, balance",
                &[Value::Integer(25), Value::Integer(1)],
            )
            .expect("returning update");
        assert_eq!(ret.result.records.len(), 1);
        assert_eq!(
            ret.result.records[0].get("balance"),
            Some(&Value::BigInt(125))
        );

        // 5. Non-indexed fast update after DDL epoch bump still works cleanly.
        rt.execute_query("ALTER TABLE acct ADD COLUMN note TEXT")
            .expect("alter table");
        let after_ddl = rt
            .execute_query_with_params(
                "UPDATE acct SET balance = balance - $1 WHERE id = $2",
                &[Value::Integer(5), Value::Integer(1)],
            )
            .expect("post-ddl update");
        assert_eq!(after_ddl.affected_rows, 1);
        let final_row = rt
            .execute_query_with_params(
                "SELECT balance FROM acct WHERE id = $1",
                &[Value::Integer(1)],
            )
            .expect("final read");
        assert_eq!(
            final_row.result.records[0].get("balance"),
            Some(&Value::BigInt(120))
        );
    }

    #[cfg(not(target_family = "wasm"))]
    mod m18_b34 {
        use super::*;
        use crate::cluster::live_coordinator::deterministic_sim::{
            ChannelSimController, Decision, Point, ReplaySchedule, Schedule, SimConfig, Step,
        };
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use std::time::Duration;

        #[derive(Clone, Debug, Eq, PartialEq)]
        struct ReferenceRow {
            id: i64,
            tenant: String,
            balance: i64,
            version: i64,
            rid: u64,
            entity_id: crate::storage::EntityId,
            xmin: u64,
            xmax: u64,
        }

        fn as_i64(val: Option<&Value>) -> Result<i64, String> {
            match val {
                Some(Value::Integer(v) | Value::BigInt(v)) => Ok(*v),
                other => Err(format!("expected integer value, got {other:?}")),
            }
        }

        fn as_u64(val: Option<&Value>) -> Result<u64, String> {
            match val {
                Some(Value::UnsignedInteger(v)) => Ok(*v),
                Some(Value::Integer(v) | Value::BigInt(v)) if *v >= 0 => Ok(*v as u64),
                other => Err(format!("expected unsigned integer value, got {other:?}")),
            }
        }

        fn as_text(val: Option<&Value>) -> Result<String, String> {
            match val {
                Some(Value::Text(s)) => Ok(s.to_string()),
                other => Err(format!("expected text value, got {other:?}")),
            }
        }

        fn row_field<'a>(
            row: &'a crate::storage::unified::RowData,
            schema: Option<&[String]>,
            name: &str,
            fallback_idx: usize,
        ) -> Option<&'a Value> {
            row.get_field(name).or_else(|| {
                let pos = schema
                    .and_then(|cols| cols.iter().position(|c| c == name))
                    .unwrap_or(fallback_idx);
                row.columns.get(pos)
            })
        }

        /// Capture a full reference snapshot of every MVCC-visible row in `table`,
        /// including all column values AND logical/physical version identity.
        fn capture_reference_snapshot(
            rt: &RedDBRuntime,
            table: &str,
        ) -> BTreeMap<i64, ReferenceRow> {
            let (snap, guard) = rt.snapshot_manager().fresh_retained_snapshot();
            let store = rt.db().store();
            let manager = store.get_collection(table).expect("table exists");
            let schema = manager.column_schema();
            let schema_slice = schema.as_deref().map(Vec::as_slice);
            let mut out = BTreeMap::new();
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if !snap.sees(entity.xmin, entity.xmax) {
                        return true;
                    }
                    let row = entity.data.as_row().expect("table row");
                    let id = as_i64(row_field(row, schema_slice, "id", 0)).expect("id");
                    let tenant =
                        as_text(row_field(row, schema_slice, "tenant", 1)).expect("tenant");
                    let balance =
                        as_i64(row_field(row, schema_slice, "balance", 2)).expect("balance");
                    let version =
                        as_i64(row_field(row, schema_slice, "version", 3)).expect("version");
                    let prev = out.insert(
                        id,
                        ReferenceRow {
                            id,
                            tenant,
                            balance,
                            version,
                            rid: entity.logical_id().raw(),
                            entity_id: entity.id,
                            xmin: entity.xmin,
                            xmax: entity.xmax,
                        },
                    );
                    assert!(
                        prev.is_none(),
                        "duplicate visible PK id={id} in reference snapshot"
                    );
                    true
                })
                .expect("scan collection across resident + backing");
            drop(guard);
            out
        }

        struct B34PointLookupOracle;

        impl B34PointLookupOracle {
            /// Compare the FULL returned row (every column + logical `rid` +
            /// `version`) against one or more allowed linearization reference
            /// snapshots. Catches missing rows, swapped rows, stale versions,
            /// resurrected deletes, and phantom absent-key hits.
            fn check_lookup(
                key: i64,
                result: &RuntimeQueryResult,
                allowed_snapshots: &[&BTreeMap<i64, ReferenceRow>],
                context: &str,
            ) -> Result<(), String> {
                if result.engine != "runtime-table" {
                    return Err(format!(
                        "B-34 oracle [{context}]: unexpected engine {:?}",
                        result.engine
                    ));
                }
                let expected_cols = ["id", "tenant", "balance", "version"];
                let got_cols: Vec<&str> =
                    result.result.columns.iter().map(String::as_str).collect();
                if got_cols != expected_cols {
                    return Err(format!(
                        "B-34 oracle [{context}]: column mismatch got={got_cols:?} expected={expected_cols:?}"
                    ));
                }
                let records = &result.result.records;
                if records.len() > 1 {
                    return Err(format!(
                        "B-34 oracle [{context}]: unique key id={key} returned {} rows",
                        records.len()
                    ));
                }
                let got_row = if let Some(rec) = records.first() {
                    Some((
                        as_i64(rec.get("id"))?,
                        as_text(rec.get("tenant"))?,
                        as_i64(rec.get("balance"))?,
                        as_i64(rec.get("version"))?,
                        as_u64(rec.get("rid"))?,
                    ))
                } else {
                    None
                };

                let matches_any =
                    allowed_snapshots
                        .iter()
                        .any(|snap| match (snap.get(&key), &got_row) {
                            (None, None) => true,
                            (Some(want), Some((id, tenant, balance, version, rid))) => {
                                *id == want.id
                                    && *tenant == want.tenant
                                    && *balance == want.balance
                                    && *version == want.version
                                    && *rid == want.rid
                            }
                            _ => false,
                        });

                if !matches_any {
                    let expected_views: Vec<Option<&ReferenceRow>> =
                        allowed_snapshots.iter().map(|s| s.get(&key)).collect();
                    return Err(match &got_row {
                        None => format!(
                            "B-34 oracle [{context}]: missing committed row id={key} (expected one of {expected_views:?}, got None)"
                        ),
                        Some(actual) => format!(
                            "B-34 oracle [{context}]: row/version mismatch for id={key}: got={actual:?}, expected one of {expected_views:?}"
                        ),
                    });
                }
                Ok(())
            }
        }

        const LOOKUP_SQL: &str =
            "SELECT id, tenant, balance, version FROM b34_accounts WHERE id = $1";

        fn seed_b34_runtime(path: &std::path::Path) -> (RedDBRuntime, RedDBOptions) {
            let mut options = RedDBOptions::persistent(path)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
            options.group_commit.window_us_override = Some(0);
            let mut rt = RedDBRuntime::with_options(options.clone()).expect("open runtime");
            rt.stop_background_tasks_for_test();
            rt.execute_query(
                "CREATE TABLE b34_accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT, version BIGINT)",
            )
            .expect("create b34_accounts");
            let values = (1..=16i64)
                .map(|id| format!("({id}, 't{id}', {}, 1)", id * 10))
                .collect::<Vec<_>>()
                .join(", ");
            rt.execute_query(&format!(
                "INSERT INTO b34_accounts (id, tenant, balance, version) VALUES {values}"
            ))
            .expect("seed 16 rows");
            (rt, options)
        }

        #[test]
        fn m18_b34_lookup_across_checkpoint_resident_miss_update_delete_absent_and_reopen() {
            std::thread::Builder::new()
                .name("m18-b34-main".into())
                .stack_size(8 * 1024 * 1024)
                .spawn(|| {
                    let dir = tempfile::tempdir().expect("tempdir");
                    let path = dir.path().join("m18_b34.rdb");
                    let (rt, options) = seed_b34_runtime(&path);
                    let rt = Arc::new(rt);
                    let mgr = rt
                        .db()
                        .store()
                        .get_collection("b34_accounts")
                        .expect("b34_accounts");
                    assert!(
                        !mgr.has_backing(),
                        "table must start resident (no paged backing before first checkpoint)"
                    );

                    // Scenario D (pre-checkpoint): absent key returns 0 rows on fast path.
                    let snap_v1 = capture_reference_snapshot(&rt, "b34_accounts");
                    let absent_pre = rt
                        .try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(9999)])
                        .expect("absent pre-checkpoint lookup stays on fast path")
                        .expect("absent pre-checkpoint ok");
                    B34PointLookupOracle::check_lookup(
                        9999,
                        &absent_pre,
                        &[&snap_v1],
                        "absent key pre-checkpoint",
                    )
                    .expect("oracle: absent key pre-checkpoint");

                    // Scenario A: pause fast point lookup at CandidateReady (no locks held!),
                    // move committed candidate id=7 from growing/sealed into paged backing
                    // via a REAL checkpoint, then resume through ResidentMiss ->
                    // BeforeBackingRetry -> manager.try_get!
                    {
                        let row7_entity_id = snap_v1[&7].entity_id;
                        assert!(
                            mgr.get_with(row7_entity_id, |_| ()).is_some(),
                            "row 7 must start resident before checkpoint"
                        );

                        let cfg = SimConfig::new("b34_candidate_ready_ckpt", 3401, "id=7")
                            .with_deadline(Duration::from_secs(5));
                        let mut ctrl = ChannelSimController::new(cfg);
                        let reader_actor = ctrl.actor(0);
                        let ckpt_actor = ctrl.actor(1);
                        rt.install_fast_lookup_sim_hook(Some(reader_actor));

                        let rt_r = Arc::clone(&rt);
                        let reader_thread = std::thread::Builder::new()
                            .name("b34-reader-a".into())
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                rt_r.try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(7)])
                                    .expect("lookup id=7 must remain on fast path")
                                    .expect("lookup id=7 ok")
                            })
                            .expect("spawn reader");

                        let rt_c = Arc::clone(&rt);
                        let ckpt_thread = std::thread::Builder::new()
                            .name("b34-ckpt-a".into())
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                assert_eq!(
                                    ckpt_actor
                                        .arrive(Point::BeforeCutover)
                                        .expect("ckpt before cutover"),
                                    Decision::Continue
                                );
                                rt_c.checkpoint().expect("real checkpoint");
                                assert_eq!(
                                    ckpt_actor
                                        .arrive(Point::BeforeVisibility)
                                        .expect("ckpt finished"),
                                    Decision::Continue
                                );
                            })
                            .expect("spawn checkpointer");

                        // 1. Reader resolves candidate id=7 while has_backing==false and parks.
                        ctrl.wait_for_parked(Step::new(0, Point::CandidateReady, 0))
                            .expect("reader parked at CandidateReady");
                        // 2. Run REAL checkpoint while reader is parked (proves ZERO lock held!).
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeCutover, 0),
                            Decision::Continue,
                        )
                        .expect("start checkpoint");
                        ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
                            .expect("checkpoint completed");
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeVisibility, 0),
                            Decision::Continue,
                        )
                        .expect("finish checkpointer");

                        assert!(
                            mgr.has_backing(),
                            "checkpoint must have installed paged backing"
                        );
                        assert!(
                            mgr.get_with(row7_entity_id, |_| ()).is_none(),
                            "checkpoint must have drained row 7 from growing/sealed into backing"
                        );

                        // 3. Resume reader -> MUST hit ResidentMiss -> BeforeBackingRetry -> backing hit!
                        ctrl.expect_and_decide(
                            Step::new(0, Point::CandidateReady, 0),
                            Decision::Continue,
                        )
                        .expect("resume CandidateReady");
                        ctrl.expect_and_decide(
                            Step::new(0, Point::ResidentMiss, 0),
                            Decision::Continue,
                        )
                        .expect("observe ResidentMiss");
                        ctrl.expect_and_decide(
                            Step::new(0, Point::BeforeBackingRetry, 0),
                            Decision::Continue,
                        )
                        .expect("continue BeforeBackingRetry");

                        ckpt_thread.join().expect("join ckpt");
                        let res = reader_thread.join().expect("join reader");
                        rt.install_fast_lookup_sim_hook(None);

                        B34PointLookupOracle::check_lookup(
                            7,
                            &res,
                            &[&snap_v1],
                            "Scenario A: CandidateReady -> checkpoint -> ResidentMiss -> BeforeBackingRetry",
                        )
                        .expect("oracle: Scenario A");

                        // Authoritative replay of the recorded Scenario A trace.
                        let trace = ctrl.trace("b34_scenario_a_ok");
                        let replay = ReplaySchedule::from_trace(&trace);
                        for (step, decision) in &trace.decisions {
                            assert_eq!(replay.arrive(*step), *decision);
                        }
                        replay
                            .verify_complete()
                            .expect("Scenario A replay must pass");
                    }

                    // Scenario B: separate ResidentMiss interleaving with concurrent UPDATE +
                    // checkpoint. Reader resolves old candidate id=17 -> checkpoint moves it
                    // to backing -> reader parks at ResidentMiss -> Writer UPDATES id=17 to
                    // version=2 + checkpoints -> reader resumes through BeforeBackingRetry and
                    // MUST retry to observe exact version=2 (zero phantom miss!).
                    {
                        rt.execute_query(
                            "INSERT INTO b34_accounts (id, tenant, balance, version) VALUES (17, 't17', 170, 1)",
                        )
                        .expect("insert id=17");
                        let snap_before_upd = capture_reference_snapshot(&rt, "b34_accounts");
                        let old_eid_17 = snap_before_upd[&17].entity_id;

                        let cfg = SimConfig::new("b34_resident_miss_update", 3402, "id=17:v1->v2")
                            .with_deadline(Duration::from_secs(5));
                        let mut ctrl = ChannelSimController::new(cfg);
                        let reader_actor = ctrl.actor(0);
                        let mutator_actor = ctrl.actor(1);
                        rt.install_fast_lookup_sim_hook(Some(reader_actor));

                        let rt_r = Arc::clone(&rt);
                        let reader_thread = std::thread::Builder::new()
                            .name("b34-reader-b".into())
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                rt_r.try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(17)])
                                    .expect("updated-key lookup must stay on fast path")
                                    .expect("updated-key lookup ok")
                            })
                            .expect("spawn reader B");

                        let rt_w = Arc::clone(&rt);
                        let writer_thread = std::thread::Builder::new()
                            .name("b34-writer-b".into())
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                // Stage 1: checkpoint old v1 into backing while reader is at CandidateReady.
                                assert_eq!(
                                    mutator_actor
                                        .arrive(Point::BeforeCutover)
                                        .expect("w stage 1"),
                                    Decision::Continue
                                );
                                rt_w.checkpoint().expect("checkpoint v1");
                                // Stage 2: UPDATE id=17 -> v2 + checkpoint while reader is at ResidentMiss.
                                assert_eq!(
                                    mutator_actor
                                        .arrive(Point::BeforeCutover)
                                        .expect("w stage 2"),
                                    Decision::Continue
                                );
                                rt_w.execute_query(
                                    "UPDATE b34_accounts SET tenant = 'updated', balance = 999, version = 2 WHERE id = 17",
                                )
                                .expect("update id=17 to v2");
                                rt_w.checkpoint().expect("checkpoint v2");
                                assert_eq!(
                                    mutator_actor
                                        .arrive(Point::BeforeVisibility)
                                        .expect("w done"),
                                    Decision::Continue
                                );
                            })
                            .expect("spawn writer B");

                        // Pause reader at CandidateReady (occ 0), run Stage 1 checkpoint.
                        ctrl.wait_for_parked(Step::new(0, Point::CandidateReady, 0))
                            .expect("reader B parked at CandidateReady(0)");
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeCutover, 0),
                            Decision::Continue,
                        )
                        .expect("run stage 1 checkpoint");
                        ctrl.wait_for_parked(Step::new(1, Point::BeforeCutover, 1))
                            .expect("stage 1 checkpoint completed");
                        assert!(
                            mgr.get_with(old_eid_17, |_| ()).is_none(),
                            "old id=17 must have drained to backing"
                        );

                        // Advance reader into ResidentMiss(0) and park it there!
                        ctrl.expect_and_decide(
                            Step::new(0, Point::CandidateReady, 0),
                            Decision::Continue,
                        )
                        .expect("advance to ResidentMiss(0)");
                        ctrl.wait_for_parked(Step::new(0, Point::ResidentMiss, 0))
                            .expect("reader B parked at ResidentMiss(0)");

                        // Run concurrent UPDATE + checkpoint while reader is parked at ResidentMiss!
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeCutover, 1),
                            Decision::Continue,
                        )
                        .expect("run UPDATE + checkpoint");
                        ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
                            .expect("UPDATE + checkpoint completed");
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeVisibility, 0),
                            Decision::Continue,
                        )
                        .expect("finish writer B");
                        writer_thread.join().expect("join writer B");

                        let snap_after_upd = capture_reference_snapshot(&rt, "b34_accounts");
                        assert_eq!(snap_after_upd[&17].version, 2);
                        assert_ne!(snap_after_upd[&17].entity_id, old_eid_17);

                        // Resume attempt 0 (sees superseded old_eid_17 xmax -> retries attempt 1!)
                        ctrl.expect_and_decide(
                            Step::new(0, Point::ResidentMiss, 0),
                            Decision::Continue,
                        )
                        .expect("resume ResidentMiss(0)");
                        ctrl.expect_and_decide(
                            Step::new(0, Point::BeforeBackingRetry, 0),
                            Decision::Continue,
                        )
                        .expect("resume BeforeBackingRetry(0)");
                        // Attempt 1 resolves new_eid_17 from backing -> returns v2!
                        ctrl.expect_and_decide(
                            Step::new(0, Point::CandidateReady, 1),
                            Decision::Continue,
                        )
                        .expect("attempt 1 CandidateReady(1)");
                        ctrl.expect_and_decide(
                            Step::new(0, Point::ResidentMiss, 1),
                            Decision::Continue,
                        )
                        .expect("attempt 1 ResidentMiss(1)");
                        ctrl.expect_and_decide(
                            Step::new(0, Point::BeforeBackingRetry, 1),
                            Decision::Continue,
                        )
                        .expect("attempt 1 BeforeBackingRetry(1)");

                        let res_upd = reader_thread.join().expect("join reader B");
                        rt.install_fast_lookup_sim_hook(None);

                        B34PointLookupOracle::check_lookup(
                            17,
                            &res_upd,
                            &[&snap_after_upd],
                            "Scenario B: ResidentMiss -> concurrent UPDATE + checkpoint -> retry v2",
                        )
                        .expect("oracle: Scenario B updated key");
                    }

                    // Scenario C: separate BeforeBackingRetry interleaving with concurrent
                    // DELETE + checkpoint. Reader pauses right at BeforeBackingRetry ->
                    // Writer DELETES id=18 + checkpoints -> reader resumes into
                    // manager.try_get and MUST return 0 rows (zero resurrection!).
                    {
                        rt.execute_query(
                            "INSERT INTO b34_accounts (id, tenant, balance, version) VALUES (18, 't18', 180, 1)",
                        )
                        .expect("insert id=18");

                        let cfg = SimConfig::new("b34_backing_retry_delete", 3403, "id=18:del")
                            .with_deadline(Duration::from_secs(5));
                        let mut ctrl = ChannelSimController::new(cfg);
                        let reader_actor = ctrl.actor(0);
                        let mutator_actor = ctrl.actor(1);
                        rt.install_fast_lookup_sim_hook(Some(reader_actor));

                        let rt_r = Arc::clone(&rt);
                        let reader_thread = std::thread::Builder::new()
                            .name("b34-reader-c".into())
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                rt_r.try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(18)])
                                    .expect("deleted-key lookup must stay on fast path")
                                    .expect("deleted-key lookup ok")
                            })
                            .expect("spawn reader C");

                        let rt_w = Arc::clone(&rt);
                        let writer_thread = std::thread::Builder::new()
                            .name("b34-writer-c".into())
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                assert_eq!(
                                    mutator_actor
                                        .arrive(Point::BeforeCutover)
                                        .expect("c stage 1"),
                                    Decision::Continue
                                );
                                rt_w.checkpoint().expect("checkpoint id=18 to backing");
                                assert_eq!(
                                    mutator_actor
                                        .arrive(Point::BeforeCutover)
                                        .expect("c stage 2"),
                                    Decision::Continue
                                );
                                rt_w.execute_query("DELETE FROM b34_accounts WHERE id = 18")
                                    .expect("delete id=18");
                                rt_w.checkpoint().expect("checkpoint delete id=18");
                                assert_eq!(
                                    mutator_actor
                                        .arrive(Point::BeforeVisibility)
                                        .expect("c done"),
                                    Decision::Continue
                                );
                            })
                            .expect("spawn writer C");

                        // Move id=18 into backing while reader is parked at CandidateReady(0).
                        ctrl.wait_for_parked(Step::new(0, Point::CandidateReady, 0))
                            .expect("reader C parked CandidateReady");
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeCutover, 0),
                            Decision::Continue,
                        )
                        .expect("checkpoint id=18");
                        ctrl.wait_for_parked(Step::new(1, Point::BeforeCutover, 1))
                            .expect("checkpoint id=18 done");

                        // Advance reader past ResidentMiss(0) and park at BeforeBackingRetry(0)!
                        ctrl.expect_and_decide(
                            Step::new(0, Point::CandidateReady, 0),
                            Decision::Continue,
                        )
                        .expect("resume CandidateReady");
                        ctrl.expect_and_decide(
                            Step::new(0, Point::ResidentMiss, 0),
                            Decision::Continue,
                        )
                        .expect("pass ResidentMiss");
                        ctrl.wait_for_parked(Step::new(0, Point::BeforeBackingRetry, 0))
                            .expect("reader C parked at BeforeBackingRetry(0)");

                        // Execute DELETE + checkpoint while reader is parked at BeforeBackingRetry!
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeCutover, 1),
                            Decision::Continue,
                        )
                        .expect("run DELETE + checkpoint");
                        ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
                            .expect("DELETE + checkpoint done");
                        ctrl.expect_and_decide(
                            Step::new(1, Point::BeforeVisibility, 0),
                            Decision::Continue,
                        )
                        .expect("finish writer C");
                        writer_thread.join().expect("join writer C");

                        let snap_after_del = capture_reference_snapshot(&rt, "b34_accounts");
                        assert!(
                            !snap_after_del.contains_key(&18),
                            "id=18 must be absent from reference snapshot after DELETE"
                        );

                        ctrl.expect_and_decide(
                            Step::new(0, Point::BeforeBackingRetry, 0),
                            Decision::Continue,
                        )
                        .expect("resume BeforeBackingRetry(0)");

                        let res_del = reader_thread.join().expect("join reader C");
                        rt.install_fast_lookup_sim_hook(None);

                        B34PointLookupOracle::check_lookup(
                            18,
                            &res_del,
                            &[&snap_after_del],
                            "Scenario C: BeforeBackingRetry -> concurrent DELETE + checkpoint",
                        )
                        .expect("oracle: Scenario C deleted key");
                    }

                    // Scenario D (post-checkpoint): absent key returns 0 rows on backed fast path.
                    let snap_pre_reopen = capture_reference_snapshot(&rt, "b34_accounts");
                    let absent_post = rt
                        .try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(9999)])
                        .expect("absent post-checkpoint lookup stays on fast path")
                        .expect("absent post-checkpoint ok");
                    B34PointLookupOracle::check_lookup(
                        9999,
                        &absent_post,
                        &[&snap_pre_reopen],
                        "absent key post-checkpoint",
                    )
                    .expect("oracle: absent key post-checkpoint");

                    // Scenario E: cold reopen from disk — verify EVERY key (1..=18 + 9999)
                    // matches the full reference snapshot (columns + version + rid).
                    drop(mgr);
                    drop(rt);
                    let mut reopened =
                        RedDBRuntime::with_options(options).expect("reopen runtime");
                    reopened.stop_background_tasks_for_test();
                    let snap_reopen = capture_reference_snapshot(&reopened, "b34_accounts");
                    assert_eq!(snap_reopen.len(), 17, "expected 16 seeded + id=17 (id=18 deleted)");
                    assert_eq!(snap_reopen[&17].tenant, "updated");
                    assert_eq!(snap_reopen[&17].balance, 999);
                    assert_eq!(snap_reopen[&17].version, 2);
                    assert!(!snap_reopen.contains_key(&18));

                    for key in (1..=18i64).chain(std::iter::once(9999i64)) {
                        let res = reopened
                            .try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(key)])
                            .expect("reopen lookup stays on fast path")
                            .expect("reopen lookup ok");
                        B34PointLookupOracle::check_lookup(
                            key,
                            &res,
                            &[&snap_reopen],
                            &format!("Scenario E reopen id={key}"),
                        )
                        .expect("oracle: reopen full row & version parity");
                    }
                })
                .expect("spawn m18 b34 thread")
                .join()
                .expect("m18 b34 thread panicked");
        }

        #[test]
        fn m18_b34_negative_control_stale_pre_loop_has_backing_and_swapped_row_trip_oracle() {
            std::thread::Builder::new()
                .name("m18-b34-neg".into())
                .stack_size(8 * 1024 * 1024)
                .spawn(|| {
                    let dir = tempfile::tempdir().expect("tempdir");
                    let path = dir.path().join("m18_b34_neg.rdb");
                    let (rt, _options) = seed_b34_runtime(&path);
                    let rt = Arc::new(rt);
                    let snap_v1 = capture_reference_snapshot(&rt, "b34_accounts");

                    // 1. Stale pre-loop `has_backing == false` negative control:
                    //    Pause at CandidateReady -> run real checkpoint -> pass ResidentMiss ->
                    //    inject Decision::StopBeforeNextStage at BeforeBackingRetry (exact
                    //    pre-B-34 stale `continue`). MUST return 0 rows and TRIP the oracle!
                    let cfg = SimConfig::new("b34_neg_stale_backing", 3409, "id=7:stale")
                        .with_deadline(Duration::from_secs(5));
                    let mut ctrl = ChannelSimController::new(cfg);
                    let reader_actor = ctrl.actor(0);
                    let ckpt_actor = ctrl.actor(1);
                    rt.install_fast_lookup_sim_hook(Some(reader_actor));

                    let rt_r = Arc::clone(&rt);
                    let reader_thread = std::thread::Builder::new()
                        .name("b34-neg-reader".into())
                        .stack_size(8 * 1024 * 1024)
                        .spawn(move || {
                            rt_r.try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(7)])
                                .expect("stale negative control stays on fast path")
                                .expect("fast path returned Ok")
                        })
                        .expect("spawn neg reader");

                    let rt_c = Arc::clone(&rt);
                    let ckpt_thread = std::thread::Builder::new()
                        .name("b34-neg-ckpt".into())
                        .stack_size(8 * 1024 * 1024)
                        .spawn(move || {
                            assert_eq!(
                                ckpt_actor
                                    .arrive(Point::BeforeCutover)
                                    .expect("neg ckpt start"),
                                Decision::Continue
                            );
                            rt_c.checkpoint().expect("neg real checkpoint");
                            assert_eq!(
                                ckpt_actor
                                    .arrive(Point::BeforeVisibility)
                                    .expect("neg ckpt done"),
                                Decision::Continue
                            );
                        })
                        .expect("spawn neg ckpt");

                    ctrl.wait_for_parked(Step::new(0, Point::CandidateReady, 0))
                        .expect("neg reader parked CandidateReady");
                    ctrl.expect_and_decide(
                        Step::new(1, Point::BeforeCutover, 0),
                        Decision::Continue,
                    )
                    .expect("run neg checkpoint");
                    ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
                        .expect("neg checkpoint done");
                    ctrl.expect_and_decide(
                        Step::new(1, Point::BeforeVisibility, 0),
                        Decision::Continue,
                    )
                    .expect("finish neg ckpt");

                    ctrl.expect_and_decide(
                        Step::new(0, Point::CandidateReady, 0),
                        Decision::Continue,
                    )
                    .expect("resume neg CandidateReady");
                    ctrl.expect_and_decide(Step::new(0, Point::ResidentMiss, 0), Decision::Continue)
                        .expect("pass neg ResidentMiss");
                    ctrl.expect_and_decide(
                        Step::new(0, Point::BeforeBackingRetry, 0),
                        Decision::StopBeforeNextStage,
                    )
                    .expect("inject stale pre-loop has_backing skip");

                    ckpt_thread.join().expect("join neg ckpt");
                    let buggy_res = reader_thread.join().expect("join neg reader");
                    rt.install_fast_lookup_sim_hook(None);

                    assert!(
                        buggy_res.result.records.is_empty(),
                        "stale pre-loop has_backing negative control must reproduce empty 0-row miss"
                    );
                    let err = B34PointLookupOracle::check_lookup(
                        7,
                        &buggy_res,
                        &[&snap_v1],
                        "neg: stale pre-loop has_backing",
                    )
                    .expect_err("negative control: stale pre-loop has_backing MUST trip B-34 oracle");
                    assert!(
                        err.contains("missing committed row id=7"),
                        "unexpected oracle error: {err}"
                    );

                    // 2. Swapped-row negative control: querying id=7 but checking a result
                    //    containing id=8 MUST fail the oracle (whereas COUNT/SUM would not!).
                    let row8 = rt
                        .try_fast_param_indexed_lookup(LOOKUP_SQL, &[Value::Integer(8)])
                        .expect("read id=8")
                        .expect("ok");
                    let swap_err = B34PointLookupOracle::check_lookup(
                        7,
                        &row8,
                        &[&snap_v1],
                        "neg: swapped row 8 for key 7",
                    )
                    .expect_err("negative control: swapped row MUST trip B-34 oracle");
                    assert!(
                        swap_err.contains("row/version mismatch"),
                        "unexpected swapped-row oracle error: {swap_err}"
                    );
                })
                .expect("spawn m18 b34 neg thread")
                .join()
                .expect("m18 b34 neg thread panicked");
        }
    }

    #[test]
    fn b35a_paired_virgin_published_reopened_and_scale4_volume_checkpoints() {
        std::thread::Builder::new()
            .name("b35a-regression".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                use crate::storage::unified::hash_index::PublishedPackedPrecheck;
                use crate::storage::unified::store::take_republished_collections;
                use std::sync::Arc;
                use std::time::Instant;

                struct CaseSummary {
                    rows_per_s: f64,
                    p50_ms: f64,
                    ckpts: u64,
                    republished: Vec<String>,
                }

                fn run_case(
                    label: &str,
                    seed_batches: usize,
                    force_ckpt_after_seed: bool,
                    reopen_after_ckpt: bool,
                    total_batches: usize,
                    workers: usize,
                ) -> CaseSummary {
                    let dir = tempfile::tempdir().expect("tempdir");
                    let path = dir.path().join(format!("b35a_{label}.rdb"));
                    let mut options = RedDBOptions::persistent(&path)
                        .with_memory_budget(4096 * 1024 * 1024)
                        .with_bounded_disk_residency(true)
                        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
                    options.group_commit.window_us_override = Some(0);
                    let mut rt = RedDBRuntime::with_options(options.clone()).expect("open runtime");
                    rt.stop_background_tasks_for_test();
                    rt.execute_query(
                        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance INTEGER, payload TEXT)",
                    )
                    .expect("create accounts");
                    rt.execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
                        .expect("create idx_accounts_tenant");

                    let payload = "p".repeat(160);
                    for b in 0..seed_batches {
                        let lo = b * 100 + 1;
                        let hi = lo + 100;
                        let vals: Vec<String> = (lo..hi)
                            .map(|i| {
                                format!("({i},'t-{:02}',{},'{payload}')", i % 16, (i * 13) % 10000)
                            })
                            .collect();
                        rt.execute_query(&format!(
                            "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                            vals.join(",")
                        ))
                        .expect("seed batch");
                    }
                    if force_ckpt_after_seed {
                        rt.checkpoint().expect("forced baseline checkpoint");
                    }
                    if reopen_after_ckpt {
                        drop(rt);
                        rt = RedDBRuntime::with_options(options).expect("reopen runtime");
                        rt.stop_background_tasks_for_test();
                    }
                    let _ = take_republished_collections();
                    let ckpts_before = rt.checkpoints_completed_for_test();
                    let store = rt.db().store();
                    let mgr = store.get_collection("accounts").expect("accounts");
                    let backing_before = mgr.has_backing();

                    // Verify off-lock Phase-1 precheck soundness on both disjoint and
                    // colliding keys (live published bounds + cold-reopen SortedProbe).
                    let idx_store = rt.index_store_ref();
                    let pk_idx = idx_store.unique_indexes("accounts");
                    let pk_pocket = pk_idx[0].hash_lookup_name();
                    let pk_handle = idx_store.hash.index_handle("accounts", &pk_pocket).unwrap();
                    let disjoint_key = (999_999i64).to_le_bytes();
                    let pre_disjoint =
                        pk_handle.precheck_published_packed(&disjoint_key, &[(0, 8)]);
                    assert!(
                        matches!(pre_disjoint, PublishedPackedPrecheck::CleanAtGeneration(_)),
                        "{label}: expected CleanAtGeneration for disjoint PK, got {pre_disjoint:?}"
                    );
                    assert!(
                        !pk_handle.any_key_present_packed_with_precheck(
                            &disjoint_key,
                            &[(0, 8)],
                            pre_disjoint,
                        ),
                        "{label}: disjoint PK must not be reported present"
                    );
                    let existing_key = (42i64).to_le_bytes();
                    let pre_existing =
                        pk_handle.precheck_published_packed(&existing_key, &[(0, 8)]);
                    assert!(
                        pk_handle.any_key_present_packed_with_precheck(
                            &existing_key,
                            &[(0, 8)],
                            pre_existing,
                        ),
                        "{label}: existing PK id=42 must be reported present"
                    );

                    // Build batch SQLs outside timer.
                    let start_id = seed_batches * 100 + 1;
                    let mut sqls: Vec<String> = Vec::with_capacity(total_batches);
                    for b in 0..total_batches {
                        let lo = start_id + b * 100;
                        let hi = lo + 100;
                        let vals: Vec<String> = (lo..hi)
                            .map(|i| {
                                format!("({i},'t-{:02}',{},'{payload}')", i % 16, (i * 13) % 10000)
                            })
                            .collect();
                        sqls.push(format!(
                            "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                            vals.join(",")
                        ));
                    }

                    let rt = Arc::new(rt);
                    let sqls = Arc::new(sqls);
                    let started = Instant::now();
                    let mut handles = Vec::with_capacity(workers);
                    for w in 0..workers {
                        let rt_c = Arc::clone(&rt);
                        let sqls_c = Arc::clone(&sqls);
                        handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    let mut lats = Vec::new();
                                    let mut idx = w;
                                    while idx < sqls_c.len() {
                                        let st = Instant::now();
                                        rt_c.execute_query(&sqls_c[idx]).expect("batch insert");
                                        lats.push(st.elapsed().as_micros() as f64 / 1000.0);
                                        idx += workers;
                                    }
                                    lats
                                })
                                .expect("spawn"),
                        );
                    }
                    let mut all_lats = Vec::with_capacity(total_batches);
                    for h in handles {
                        all_lats.extend(h.join().expect("join"));
                    }
                    let elapsed = started.elapsed().as_secs_f64();
                    all_lats.sort_by(|a, b| a.partial_cmp(b).unwrap());
                    let p50 = all_lats[all_lats.len() / 2];
                    let p95 = all_lats[(all_lats.len() * 95) / 100];
                    let max = *all_lats.last().unwrap();
                    let ckpts = rt.checkpoints_completed_for_test() - ckpts_before;
                    let republished: Vec<String> = take_republished_collections()
                        .into_iter()
                        .filter(|entry| entry.starts_with("accounts:"))
                        .collect();
                    let backing_after = mgr.has_backing();
                    let rows_per_s = (total_batches * 100) as f64 / elapsed.max(0.0001);
                    let rdb_mb = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0) as f64
                        / (1024.0 * 1024.0);
                    eprintln!(
                        "[B35a {label}] batches={total_batches} w={workers} rows/s={rows_per_s:.0} elapsed={elapsed:.3}s p50={p50:.2}ms p95={p95:.2}ms max={max:.2}ms | backing={backing_before}->{backing_after} ckpts={ckpts} rdb={rdb_mb:.1}MB republished={republished:?}"
                    );

                    // Verify duplicate PK colliding with the published disk base is STILL rejected!
                    let dup_err = rt
                        .execute_query(&format!(
                            "INSERT INTO accounts (id, tenant, balance, payload) VALUES (42,'t-00',1,'{payload}'),(999998,'t-01',2,'{payload}')"
                        ))
                        .expect_err("duplicate PK against published base must fail");
                    assert!(
                        dup_err.to_string().to_lowercase().contains("duplicate")
                            || dup_err.to_string().to_lowercase().contains("unique")
                            || dup_err.to_string().to_lowercase().contains("primary key"),
                        "{label}: unexpected duplicate error: {dup_err}"
                    );

                    // Verify exact row count, secondary-index query, and point reads.
                    let expected_total = (seed_batches + total_batches) * 100;
                    let count_res = rt
                        .execute_query("SELECT COUNT(*) AS n FROM accounts")
                        .expect("count accounts");
                    assert_eq!(
                        count_res.result.records[0].get("n").unwrap().display_string(),
                        expected_total.to_string(),
                        "{label}: total row count mismatch"
                    );
                    let expected_t07 = (1..=expected_total).filter(|i| i % 16 == 7).count();
                    let tenant_res = rt
                        .execute_query("SELECT COUNT(*) AS n FROM accounts WHERE tenant = 't-07'")
                        .expect("count tenant");
                    assert_eq!(
                        tenant_res.result.records[0]
                            .get("n")
                            .unwrap()
                            .display_string(),
                        expected_t07.to_string(),
                        "{label}: secondary index idx_accounts_tenant count mismatch"
                    );
                    let last_id = expected_total as i64;
                    for check_id in [42i64, last_id] {
                        let pt = rt
                            .execute_query_with_params(
                                "SELECT id, tenant FROM accounts WHERE id = $1",
                                &[Value::Integer(check_id)],
                            )
                            .expect("point lookup");
                        assert_eq!(
                            pt.result.records.len(),
                            1,
                            "{label}: point lookup missing id={check_id}"
                        );
                    }

                    CaseSummary {
                        rows_per_s,
                        p50_ms: p50,
                        ckpts,
                        republished,
                    }
                }

                let virgin = run_case("virgin_50b_w4", 160, false, false, 50, 4);
                let published = run_case("published_50b_w4", 160, true, false, 50, 4);
                let reopened = run_case("reopened_50b_w4", 160, true, true, 50, 4);
                let scale4 = run_case("scale4_32800_post_pub_240b_w8", 328, true, false, 240, 8);

                // Post-publication median batch latency must not suffer the old
                // 5x-10x backing-lookup cliff (uses a generous p50 bound to stay
                // immune to shared CI host preemption jitter).
                assert!(
                    published.p50_ms <= virgin.p50_ms * 3.0 + 15.0,
                    "post-publication batch latency cliff: published p50={:.2}ms ({:.0}/s) vs virgin p50={:.2}ms ({:.0}/s)",
                    published.p50_ms,
                    published.rows_per_s,
                    virgin.p50_ms,
                    virgin.rows_per_s
                );
                assert!(
                    reopened.p50_ms <= virgin.p50_ms * 4.0 + 20.0,
                    "cold-reopen batch latency cliff: reopened p50={:.2}ms ({:.0}/s) vs virgin p50={:.2}ms",
                    reopened.p50_ms,
                    reopened.rows_per_s,
                    virgin.p50_ms
                );
                // Concurrent volume checkpoints across 24k post-pub rows must be
                // bounded (<= 2, down from 5) with zero full table republishes.
                assert!(
                    scale4.republished.is_empty(),
                    "scale4 post-publication load triggered full republishes: {:?}",
                    scale4.republished
                );
                assert!(
                    scale4.ckpts <= 2,
                    "expected <= 2 amortized volume checkpoints across 24k post-pub rows, got {}",
                    scale4.ckpts
                );
            })
            .expect("spawn b35a regression")
            .join()
            .expect("b35a regression panicked");
    }

    #[test]
    fn m15_slice2_preframed_parallel_batch_differential_checkpoint_and_reopen() {
        std::thread::Builder::new()
            .name("m15-slice2-diff".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                use crate::storage::unified::store::take_republished_collections;
                use std::sync::Arc;

                for mode in [
                    crate::api::DurabilityMode::WalDurableGrouped,
                    crate::api::DurabilityMode::Strict,
                ] {
                    let dir = tempfile::tempdir().expect("tempdir");
                    let path = dir.path().join(format!("m15_slice2_{mode:?}.rdb"));
                    let mut options = RedDBOptions::persistent(&path)
                        .with_memory_budget(256 * 1024 * 1024)
                        .with_bounded_disk_residency(true)
                        .with_durability_mode(mode);
                    options.group_commit.window_us_override = Some(0);

                    let expected_sum: i64 = (1..=3_200i64).map(|id| id * 7).sum();
                    {
                        let rt = Arc::new(
                            RedDBRuntime::with_options(options.clone()).expect("open runtime"),
                        );
                        rt.execute_query(
                            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, tenant TEXT, amount INTEGER, note TEXT)",
                        )
                        .expect("create ledger");
                        rt.execute_query("CREATE INDEX idx_ledger_tenant ON ledger (tenant)")
                            .expect("create idx_ledger_tenant");

                        // 1. Seed 1,600 rows and publish a baseline checkpoint so the
                        //    second wave exercises sparse checkpoint proofs built by
                        //    `PreparedBulkWalAction` + `CheckpointWalBatch::from_precomputed`.
                        let mut handles = Vec::new();
                        for w in 0..4usize {
                            let rt_c = Arc::clone(&rt);
                            handles.push(
                                std::thread::Builder::new()
                                    .stack_size(8 * 1024 * 1024)
                                    .spawn(move || {
                                        for b in 0..4usize {
                                            let base = (w * 4 + b) * 100 + 1;
                                            let vals: Vec<String> = (base..base + 100)
                                                .map(|id| {
                                                    format!(
                                                        "({id},'t-{}',{},'note-{id}')",
                                                        id % 8,
                                                        id * 7
                                                    )
                                                })
                                                .collect();
                                            let res = rt_c
                                                .execute_query(&format!(
                                                    "INSERT INTO ledger (id, tenant, amount, note) VALUES {}",
                                                    vals.join(",")
                                                ))
                                                .expect("wave1 batch");
                                            assert_eq!(res.affected_rows, 100);
                                        }
                                    })
                                    .expect("spawn wave1"),
                            );
                        }
                        for h in handles {
                            h.join().expect("join wave1");
                        }
                        rt.checkpoint().expect("baseline checkpoint");
                        let _ = take_republished_collections();

                        // 2. Second wave: 8 concurrent workers inserting 1,600 more rows
                        //    via both literal and parameterized 100-row batches.
                        let mut handles = Vec::new();
                        for w in 0..8usize {
                            let rt_c = Arc::clone(&rt);
                            handles.push(
                                std::thread::Builder::new()
                                    .stack_size(8 * 1024 * 1024)
                                    .spawn(move || {
                                        for b in 0..2usize {
                                            let base = 1_601 + (w * 2 + b) * 100;
                                            if b == 0 {
                                                let vals: Vec<String> = (base..base + 100)
                                                    .map(|id| {
                                                        format!(
                                                            "({id},'t-{}',{},'note-{id}')",
                                                            id % 8,
                                                            id * 7
                                                        )
                                                    })
                                                    .collect();
                                                let res = rt_c
                                                    .execute_query(&format!(
                                                        "INSERT INTO ledger (id, tenant, amount, note) VALUES {}",
                                                        vals.join(",")
                                                    ))
                                                    .expect("wave2 literal batch");
                                                assert_eq!(res.affected_rows, 100);
                                            } else {
                                                let mut placeholders = Vec::with_capacity(100);
                                                let mut params = Vec::with_capacity(400);
                                                for i in 0..100usize {
                                                    let id = (base + i) as i64;
                                                    let p = i * 4;
                                                    placeholders.push(format!(
                                                        "(${}, ${}, ${}, ${})",
                                                        p + 1,
                                                        p + 2,
                                                        p + 3,
                                                        p + 4
                                                    ));
                                                    params.push(Value::Integer(id));
                                                    params.push(Value::Text(
                                                        format!("t-{}", id % 8).into(),
                                                    ));
                                                    params.push(Value::Integer(id * 7));
                                                    params.push(Value::Text(
                                                        format!("note-{id}").into(),
                                                    ));
                                                }
                                                let sql = format!(
                                                    "INSERT INTO ledger (id, tenant, amount, note) VALUES {}",
                                                    placeholders.join(", ")
                                                );
                                                let res = rt_c
                                                    .execute_query_with_params(&sql, &params)
                                                    .expect("wave2 param batch");
                                                assert_eq!(res.affected_rows, 100);
                                            }
                                        }
                                    })
                                    .expect("spawn wave2"),
                            );
                        }
                        for h in handles {
                            h.join().expect("join wave2");
                        }

                        // 3. Differential error checks: intra-batch duplicate final row AND
                        //    duplicate colliding with published base must fail atomically.
                        assert!(
                            rt.execute_query(
                                "INSERT INTO ledger (id, tenant, amount, note) VALUES (9001,'t-1',1,'a'),(9002,'t-2',2,'b'),(9001,'t-1',3,'dup')"
                            )
                            .is_err(),
                            "intra-batch duplicate final row must be rejected"
                        );
                        assert!(
                            rt.execute_query(
                                "INSERT INTO ledger (id, tenant, amount, note) VALUES (9003,'t-1',1,'a'),(42,'t-2',2,'cold-dup')"
                            )
                            .is_err(),
                            "duplicate colliding with published base must be rejected"
                        );

                        // 4. Sparse checkpoint must accept EVERY precomputed WAL proof with
                        //    ZERO unintended full table republish!
                        rt.checkpoint().expect("post-wave2 sparse checkpoint");
                        let republished: Vec<String> = take_republished_collections()
                            .into_iter()
                            .filter(|entry| entry.starts_with("ledger:"))
                            .collect();
                        assert!(
                            republished.is_empty(),
                            "mode={mode:?}: preframed proofs triggered full republish: {republished:?}"
                        );
                    }

                    // 5. Cold reopen durability & secondary-index parity check.
                    let reopened = RedDBRuntime::with_options(options).expect("reopen");
                    let count = reopened
                        .execute_query("SELECT COUNT(*) AS n, SUM(amount) AS s FROM ledger")
                        .expect("reopen agg");
                    assert_eq!(
                        count.result.records[0].get("n").unwrap().display_string(),
                        "3200",
                        "mode={mode:?}: reopen COUNT(*) mismatch"
                    );
                    assert_eq!(
                        count.result.records[0].get("s").unwrap().display_string(),
                        expected_sum.to_string(),
                        "mode={mode:?}: reopen SUM(amount) mismatch"
                    );
                    let tenant_cnt = reopened
                        .execute_query("SELECT COUNT(*) AS n FROM ledger WHERE tenant = 't-3'")
                        .expect("reopen tenant count");
                    assert_eq!(
                        tenant_cnt.result.records[0]
                            .get("n")
                            .unwrap()
                            .display_string(),
                        "400",
                        "mode={mode:?}: reopen tenant index count mismatch"
                    );
                }
            })
            .expect("spawn m15 slice2 diff")
            .join()
            .expect("m15 slice2 diff panicked");
    }

    #[test]
    fn b44_reopen_preserves_fast_pk_lookup_and_declared_schema_alignment() {
        let dir = tempfile::tempdir().expect("tempdir");
        for (label, mode) in [
            ("embedded_no_ckpt", 0u8),
            ("embedded_with_ckpt", 1u8),
            ("persistent_no_ckpt", 2u8),
            ("persistent_with_ckpt", 3u8),
            ("bounded_with_ckpt", 4u8),
        ] {
            let path = dir.path().join(format!("{label}.rdb"));
            let open_opts = || -> crate::api::RedDBOptions {
                match mode {
                    0 | 1 => crate::api::RedDBOptions::embedded_single_file(&path).expect("opts"),
                    2 | 3 => crate::api::RedDBOptions::persistent(&path),
                    _ => {
                        let mut o = crate::api::RedDBOptions::persistent(&path)
                            .with_memory_budget(64 * 1024 * 1024);
                        o.bounded_disk_residency = true;
                        o
                    }
                }
            };
            let rt = RedDBRuntime::with_options(open_opts()).expect("open");
            // Non-alphabetical column order (`id`, `grp`, `val`, `payload`):
            // recovery compacts rows using sorted field names (`grp`, `id`,
            // `payload`, `val`) before declared schemas are rehydrated.
            rt.execute_query(
                "CREATE TABLE bench (id INTEGER PRIMARY KEY, grp INTEGER, val DOUBLE, payload TEXT)",
            )
            .expect("create");
            for batch in 0..20 {
                let mut rows = Vec::with_capacity(100);
                for j in 0..100 {
                    let id = batch * 100 + j + 1;
                    rows.push(format!("({id}, {}, {}.5, 'payload-{id}')", id % 32, id));
                }
                rt.execute_query(&format!(
                    "INSERT INTO bench (id, grp, val, payload) VALUES {}",
                    rows.join(", ")
                ))
                .expect("insert");
            }
            if matches!(mode, 1 | 3 | 4) {
                rt.checkpoint().expect("checkpoint");
            }
            let query = "SELECT id, grp, val, payload FROM bench WHERE id = $1";
            let verify = |phase: &str, runtime: &RedDBRuntime| -> f64 {
                let fast = runtime.try_fast_param_indexed_lookup(query, &[Value::Integer(42)]);
                let res = fast
                    .unwrap_or_else(|| {
                        panic!("B-44 regression [{label}:{phase}]: fast param PK lookup missed")
                    })
                    .expect("fast lookup ok");
                assert_eq!(res.result.records.len(), 1);
                let rec = &res.result.records[0];
                assert_eq!(rec.get("id"), Some(&Value::Integer(42)));
                assert_eq!(rec.get("grp"), Some(&Value::Integer(42 % 32)));
                assert_eq!(rec.get("val"), Some(&Value::Float(42.5)));
                assert_eq!(rec.get("payload"), Some(&Value::text("payload-42")));
                // Also verify literal point lookup, IN lookup, and fast UPDATE after reopen.
                let lit = runtime
                    .try_fast_literal_indexed_lookup(
                        "SELECT id, grp, val, payload FROM bench WHERE id = 77",
                    )
                    .unwrap_or_else(|| {
                        panic!("B-44 regression [{label}:{phase}]: fast literal PK lookup missed")
                    })
                    .expect("literal ok");
                assert_eq!(lit.result.records[0].get("id"), Some(&Value::Integer(77)));
                assert_eq!(
                    lit.result.records[0].get("grp"),
                    Some(&Value::Integer(77 % 32))
                );
                let t0 = std::time::Instant::now();
                for _ in 0..100 {
                    let r = runtime
                        .execute_query_with_params(query, &[Value::Integer(1)])
                        .expect("exec");
                    assert_eq!(r.result.records.len(), 1);
                    assert_eq!(r.result.records[0].get("id"), Some(&Value::Integer(1)));
                    assert_eq!(r.result.records[0].get("grp"), Some(&Value::Integer(1)));
                }
                let us = t0.elapsed().as_micros() as f64 / 100.0;
                eprintln!("B44 [{label}:{phase}] us={us:.1} fast_hit=true");
                us
            };
            let before_us = verify("before", &rt);
            drop(rt);
            let reopened = RedDBRuntime::with_options(open_opts()).expect("reopen");
            // Verify resident recovered rows share the authoritative declared schema Arc.
            if matches!(mode, 0 | 1 | 2) {
                let mgr = reopened
                    .db()
                    .store()
                    .get_collection("bench")
                    .expect("bench");
                let declared = mgr.column_schema().expect("declared schema");
                assert_eq!(declared.as_slice(), &["id", "grp", "val", "payload"]);
                let mut checked = 0usize;
                mgr.for_each_entity(|entity| {
                    if let Some(row) = entity.data.as_row() {
                        assert!(row.named.is_none());
                        assert!(
                            row.schema
                                .as_ref()
                                .is_some_and(|s| Arc::ptr_eq(s, &declared)),
                            "[{label}] recovered row schema must align with declared schema Arc"
                        );
                        checked += 1;
                    }
                    checked < 16
                });
                assert_eq!(checked, 16);
            }
            let after_us = verify("after", &reopened);
            // Verify fast-path UPDATE works and preserves exact column slots after reopen.
            let upd = reopened
                .try_fast_param_update(
                    "UPDATE bench SET grp = $1 WHERE id = $2",
                    &[Value::Integer(999), Value::Integer(42)],
                )
                .unwrap_or_else(|| panic!("B-44 [{label}]: fast param update missed after reopen"))
                .expect("fast update ok");
            assert_eq!(upd.affected_rows, 1);
            let after_upd = reopened
                .try_fast_param_indexed_lookup(query, &[Value::Integer(42)])
                .expect("fast hit after update")
                .expect("ok");
            assert_eq!(
                after_upd.result.records[0].get("grp"),
                Some(&Value::Integer(999))
            );
            assert_eq!(
                after_upd.result.records[0].get("val"),
                Some(&Value::Float(42.5))
            );
            assert_eq!(
                after_upd.result.records[0].get("payload"),
                Some(&Value::text("payload-42"))
            );
            eprintln!("B44 [{label}] before={before_us:.1}us after={after_us:.1}us");
        }
    }

    #[test]
    fn m14_published_single_pass_point_read_eliminates_duplicate_primary_btree_lookup() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m14_part2_published.rdb");
        let open_opts = || {
            let mut o =
                crate::api::RedDBOptions::persistent(&path).with_memory_budget(64 * 1024 * 1024);
            o.bounded_disk_residency = true;
            o
        };

        // 1. Seed 1,200 rows + unique PK (`id`) + non-unique HASH index (`grp`,
        //    with small buckets of 4 rows and one large bucket > 8 rows) + one
        //    oversized (> 64 KiB) row to exercise `ReadLimit` retry.
        {
            let rt = RedDBRuntime::with_options(open_opts()).expect("open");
            rt.execute_query(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, payload TEXT)",
            )
            .expect("create table");
            rt.execute_query("CREATE INDEX idx_items_grp ON items USING HASH (grp)")
                .expect("create hash idx");

            for batch in 0..12 {
                let mut rows = Vec::with_capacity(100);
                for j in 0..100 {
                    let id = batch * 100 + j + 1;
                    // grp = 9000 gets 12 rows (> 8 fallback); other groups get 4 rows (<= 8 inline).
                    let grp = if id <= 12 { 9000 } else { (id - 13) / 4 + 1 };
                    rows.push(format!("({id}, {grp}, 'item-payload-{id:04}')"));
                }
                rt.execute_query(&format!(
                    "INSERT INTO items (id, grp, payload) VALUES {}",
                    rows.join(", ")
                ))
                .expect("insert batch");
            }
            // Insert one > 64 KiB payload to verify `ReadLimit` retry on single-pass path.
            let big = "Z".repeat(80 * 1024);
            rt.execute_query_with_params(
                "INSERT INTO items (id, grp, payload) VALUES ($1, $2, $3)",
                &[Value::Integer(5000), Value::Integer(5000), Value::text(big)],
            )
            .expect("insert oversized");
            rt.checkpoint().expect("checkpoint");
        }

        let rt = std::sync::Arc::new(RedDBRuntime::with_options(open_opts()).expect("reopen"));
        let pk_sql = "SELECT id, grp, payload FROM items WHERE id = $1";
        let grp_sql = "SELECT id, grp, payload FROM items WHERE grp = $1";

        // Warm plan cache, page cache, and accounting fingerprint.
        let warm = rt
            .try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(420)])
            .expect("warm fast hit")
            .expect("warm ok");
        assert_eq!(warm.result.records.len(), 1);
        assert_eq!(warm.result.records[0].get("id"), Some(&Value::Integer(420)));

        // Measure logical page reads of ONE published PK lookup vs ONE raw
        // `lookup_owned_direct` + `manager.try_get` (pre-Part-2 double probe):
        // single-pass MUST perform strictly fewer logical page reads!
        let (fast_res, fast_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            rt.try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(420)])
                .expect("fast hit")
                .expect("fast ok")
        });
        assert_eq!(fast_res.result.records.len(), 1);
        assert_eq!(
            fast_res.result.records[0].get("payload"),
            Some(&Value::text("item-payload-0420"))
        );

        let manager = rt.db().store().get_collection("items").expect("items");
        let pk_idx_name = rt
            .index_store_ref()
            .find_hash_index_for_column("items", "id")
            .expect("pk hash idx")
            .hash_lookup_name()
            .to_string();
        let pk_handle = rt
            .index_store_ref()
            .hash
            .index_handle("items", &pk_idx_name)
            .expect("pk handle");
        let (_, double_probe_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            let ids = pk_handle
                .lookup_owned_direct(&420i64.to_le_bytes())
                .expect("legacy lookup_owned_direct");
            assert_eq!(ids.len(), 1);
            let row = manager
                .try_get(ids[0], usize::MAX)
                .expect("second try_get")
                .expect("row");
            assert_eq!(row.id, ids[0]);
        });
        eprintln!(
            "M-14 Part 2 published PK logical_page_reads: single_pass={} vs double_probe={}",
            fast_metrics.logical_page_reads, double_probe_metrics.logical_page_reads
        );
        assert!(
            fast_metrics.logical_page_reads < double_probe_metrics.logical_page_reads,
            "single-pass lookup ({}) must do strictly fewer page reads than double lookup ({})",
            fast_metrics.logical_page_reads,
            double_probe_metrics.logical_page_reads
        );

        // Oversized (> 64 KiB) row succeeds via `ReadLimit` retry.
        let big_res = rt
            .try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(5000)])
            .expect("oversized fast hit")
            .expect("oversized ok");
        assert_eq!(big_res.result.records.len(), 1);
        assert_eq!(
            big_res.result.records[0]
                .get("payload")
                .and_then(|v| match v {
                    Value::Text(s) => Some(s.len()),
                    _ => None,
                }),
            Some(80 * 1024)
        );

        // Missing key returns 0 rows cleanly.
        let miss = rt
            .try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(999_999)])
            .expect("miss fast hit")
            .expect("miss ok");
        assert!(miss.result.records.is_empty());

        // Non-unique small bucket (4 rows, inline multi-candidate) & large bucket
        // (12 rows, fallback) return exact sorted results.
        let small_grp = rt
            .try_fast_param_indexed_lookup(grp_sql, &[Value::Integer(10)])
            .expect("small grp fast hit")
            .expect("small grp ok");
        assert_eq!(small_grp.result.records.len(), 4);
        let large_grp = rt
            .try_fast_param_indexed_lookup(grp_sql, &[Value::Integer(9000)])
            .expect("large grp fast hit")
            .expect("large grp ok");
        assert_eq!(large_grp.result.records.len(), 12);

        // Overlay mutations (UPDATE, DELETE, INSERT) stay 100% consistent.
        rt.execute_query("UPDATE items SET payload = 'updated-420' WHERE id = 420")
            .expect("update 420");
        rt.execute_query("DELETE FROM items WHERE id = 421")
            .expect("delete 421");
        rt.execute_query("INSERT INTO items (id, grp, payload) VALUES (6000, 10, 'new-6000')")
            .expect("insert 6000");

        let upd_res = rt
            .try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(420)])
            .expect("updated fast hit")
            .expect("updated ok");
        assert_eq!(
            upd_res.result.records[0].get("payload"),
            Some(&Value::text("updated-420"))
        );
        let del_res = rt
            .try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(421)])
            .expect("deleted fast hit")
            .expect("deleted ok");
        assert!(del_res.result.records.is_empty());
        let new_grp = rt
            .try_fast_param_indexed_lookup(grp_sql, &[Value::Integer(10)])
            .expect("grp with overlay insert")
            .expect("grp ok");
        assert_eq!(new_grp.result.records.len(), 5);

        // 8-thread concurrent published point-read hammer.
        let handles: Vec<_> = (0..8usize)
            .map(|tid| {
                let rt = std::sync::Arc::clone(&rt);
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        for i in 0..200i64 {
                            let id = ((tid as i64 * 131 + i * 7) % 1000) + 1;
                            if id == 420 || id == 421 {
                                continue;
                            }
                            let res = rt
                                .try_fast_param_indexed_lookup(pk_sql, &[Value::Integer(id)])
                                .expect("concurrent fast hit")
                                .expect("concurrent ok");
                            assert_eq!(res.result.records.len(), 1);
                            assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(id)));
                        }
                    })
                    .expect("spawn reader")
            })
            .collect();
        for h in handles {
            h.join().expect("reader join");
        }
    }

    #[test]
    fn b72a_txn_prepared_insert_hits_fast_path_persists_and_enforces_mvcc() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b72a_txn_fast_insert.rdb");

        let rt = RedDBRuntime::with_options(
            crate::RedDBOptions::embedded_single_file(&db_path).expect("embedded options"),
        )
        .expect("runtime");
        rt.execute_query(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, val TEXT, n INTEGER NOT NULL)",
        )
        .expect("create table");

        let insert_sql = "INSERT INTO items (id, tag, val, n) VALUES ($1, $2, $3, $4)";

        // 1. BEGIN + 100x prepared INSERT ($1..$4) + read-your-writes + COMMIT
        //    must hit the compiled typed fast path on every single step (100/100).
        reset_fast_param_insert_test_counters();
        rt.execute_query("BEGIN").expect("begin tx 1");
        for i in 1..=100i64 {
            let res = rt
                .execute_query_with_params(
                    insert_sql,
                    &[
                        Value::Integer(i),
                        Value::text(format!("key-{i:03}")),
                        Value::text(format!("val-{i:03}")),
                        Value::Integer(i * 10),
                    ],
                )
                .expect("fast insert in tx");
            assert_eq!(res.affected_rows, 1);
            assert_eq!(res.engine, "runtime-dml-fast");
        }
        let (total_hits, tx_hits) = fast_param_insert_test_counters();
        assert_eq!(total_hits, 100, "all 100 rows must hit typed fast path");
        assert_eq!(tx_hits, 100, "all 100 rows must execute in tx fast path");

        // Read-your-writes BEFORE COMMIT: open transaction sees all 100 rows.
        let ryw_cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM items")
            .expect("ryw count");
        assert_eq!(
            ryw_cnt.result.records[0].get("n"),
            Some(&Value::Integer(100))
        );
        let ryw_row = rt
            .execute_query("SELECT tag, val, n FROM items WHERE id = 57")
            .expect("ryw point lookup");
        assert_eq!(ryw_row.result.records.len(), 1);
        assert_eq!(
            ryw_row.result.records[0].get("tag"),
            Some(&Value::text("key-057"))
        );
        assert_eq!(
            ryw_row.result.records[0].get("n"),
            Some(&Value::Integer(570))
        );

        // Concurrent connection snapshot MUST NOT see uncommitted rows before COMMIT.
        let prev_conn = super::mvcc::current_connection_id();
        super::mvcc::set_current_connection_id(prev_conn.wrapping_add(777));
        let other_cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM items")
            .expect("concurrent reader before commit");
        assert_eq!(
            other_cnt.result.records[0].get("n"),
            Some(&Value::Integer(0)),
            "uncommitted transactional fast inserts must stay invisible to other connections"
        );
        super::mvcc::set_current_connection_id(prev_conn);

        rt.execute_query("COMMIT").expect("commit tx 1");

        // Verify persistence across close & reopen (exercises cold-backed `has_backing() == true`).
        rt.checkpoint().expect("checkpoint after tx 1");
        drop(rt);

        let rt2 = RedDBRuntime::with_options(
            crate::RedDBOptions::embedded_single_file(&db_path).expect("reopen options"),
        )
        .expect("reopen runtime");
        let after_reopen = rt2
            .execute_query("SELECT COUNT(*) AS n, SUM(n) AS total FROM items")
            .expect("count after reopen");
        assert_eq!(
            after_reopen.result.records[0].get("n"),
            Some(&Value::Integer(100))
        );
        assert_eq!(
            after_reopen.result.records[0].get("total"),
            Some(&Value::Integer(50_500))
        );

        // 2. Post-reopen (cold-backed `has_backing() == true`) BEGIN + 100x prepared INSERT + COMMIT,
        //    plus PK collision against persisted row 10 from before reopen!
        reset_fast_param_insert_test_counters();
        rt2.execute_query("BEGIN").expect("begin tx 2");
        for i in 101..=200i64 {
            let res = rt2
                .execute_query_with_params(
                    insert_sql,
                    &[
                        Value::Integer(i),
                        Value::text(format!("key-{i:03}")),
                        Value::text(format!("val-{i:03}")),
                        Value::Integer(i * 10),
                    ],
                )
                .expect("post-reopen fast insert in tx");
            assert_eq!(res.affected_rows, 1);
            assert_eq!(res.engine, "runtime-dml-fast");
        }
        // Duplicate against pre-reopen committed row id=10 must fail cleanly.
        let dup_cold = rt2.execute_query_with_params(
            insert_sql,
            &[
                Value::Integer(10),
                Value::text("dup-cold"),
                Value::text("dup-cold"),
                Value::Integer(0),
            ],
        );
        assert!(
            dup_cold.is_err(),
            "duplicate against cold-backed PK must fail"
        );
        let (total2, tx2) = fast_param_insert_test_counters();
        assert_eq!(total2, 101);
        assert_eq!(tx2, 101);
        rt2.execute_query("COMMIT").expect("commit tx 2");

        let final_cnt = rt2
            .execute_query("SELECT COUNT(*) AS n FROM items")
            .expect("final count");
        assert_eq!(
            final_cnt.result.records[0].get("n"),
            Some(&Value::Integer(200))
        );
    }

    #[test]
    fn b72a_txn_prepared_insert_pk_conflict_rollback_savepoint_and_readonly() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE entries (id INTEGER PRIMARY KEY, code TEXT NOT NULL, val INTEGER NOT NULL)",
        )
        .expect("create table");
        let insert_sql = "INSERT INTO entries (id, code, val) VALUES ($1, $2, $3)";

        // 1. Mid-transaction PK violation at row 50 (duplicating uncommitted row 10)
        //    must fail at exact row 50 without corrupting rows 1..=49; ROLLBACK leaves 0 rows.
        reset_fast_param_insert_test_counters();
        rt.execute_query("BEGIN").expect("begin conflict tx");
        for i in 1..=49i64 {
            let res = rt
                .execute_query_with_params(
                    insert_sql,
                    &[
                        Value::Integer(i),
                        Value::text(format!("c-{i}")),
                        Value::Integer(i),
                    ],
                )
                .expect("insert 1..=49");
            assert_eq!(res.engine, "runtime-dml-fast");
        }
        let err = rt
            .execute_query_with_params(
                insert_sql,
                &[
                    Value::Integer(10),
                    Value::text("dup-10"),
                    Value::Integer(999),
                ],
            )
            .expect_err("row 50 duplicating uncommitted row 10 must fail");
        assert!(
            err.to_string().to_ascii_lowercase().contains("unique")
                || err.to_string().to_ascii_lowercase().contains("primary")
                || err.to_string().to_ascii_lowercase().contains("duplicate"),
            "unexpected constraint error: {err}"
        );
        // Prior 49 rows remain intact and uncorrupted inside the open transaction.
        let mid_cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM entries")
            .expect("mid count");
        assert_eq!(
            mid_cnt.result.records[0].get("n"),
            Some(&Value::Integer(49))
        );
        let row10 = rt
            .execute_query("SELECT code, val FROM entries WHERE id = 10")
            .expect("row 10 intact");
        assert_eq!(
            row10.result.records[0].get("code"),
            Some(&Value::text("c-10"))
        );
        assert_eq!(
            row10.result.records[0].get("val"),
            Some(&Value::Integer(10))
        );
        let (hits, tx_hits) = fast_param_insert_test_counters();
        assert_eq!(hits, 50);
        assert_eq!(tx_hits, 50);

        rt.execute_query("ROLLBACK").expect("rollback conflict tx");
        let after_rb = rt
            .execute_query("SELECT COUNT(*) AS n FROM entries")
            .expect("count after rollback");
        assert_eq!(
            after_rb.result.records[0].get("n"),
            Some(&Value::Integer(0)),
            "ROLLBACK must leave 0 rows"
        );

        // 2. Follow-up transaction can cleanly re-insert rolled-back PKs + SAVEPOINT rollback works.
        rt.execute_query("BEGIN").expect("begin savepoint tx");
        rt.execute_query_with_params(
            insert_sql,
            &[
                Value::Integer(10),
                Value::text("kept-10"),
                Value::Integer(100),
            ],
        )
        .expect("re-insert rolled-back PK 10");
        rt.execute_query("SAVEPOINT sp_a").expect("savepoint");
        rt.execute_query_with_params(
            insert_sql,
            &[
                Value::Integer(20),
                Value::text("discarded-20"),
                Value::Integer(200),
            ],
        )
        .expect("insert under savepoint");
        rt.execute_query("ROLLBACK TO SAVEPOINT sp_a")
            .expect("rollback to savepoint");
        rt.execute_query_with_params(
            insert_sql,
            &[
                Value::Integer(20),
                Value::text("kept-20"),
                Value::Integer(202),
            ],
        )
        .expect("re-insert after savepoint rollback");
        rt.execute_query("COMMIT").expect("commit savepoint tx");

        let rows = rt
            .execute_query("SELECT id, code, val FROM entries ORDER BY id")
            .expect("select after savepoint commit");
        assert_eq!(rows.result.records.len(), 2);
        assert_eq!(
            rows.result.records[0].get("code"),
            Some(&Value::text("kept-10"))
        );
        assert_eq!(
            rows.result.records[1].get("code"),
            Some(&Value::text("kept-20"))
        );
        assert_eq!(
            rows.result.records[1].get("val"),
            Some(&Value::Integer(202))
        );

        // 3. BEGIN READ ONLY negative control: fast insert path MUST reject writes!
        rt.execute_query("BEGIN READ ONLY")
            .expect("begin read only");
        let ro_err = rt
            .execute_query_with_params(
                insert_sql,
                &[Value::Integer(30), Value::text("ro"), Value::Integer(30)],
            )
            .expect_err("READ ONLY transaction must reject fast insert");
        assert!(
            matches!(ro_err, RedDBError::ReadOnly(_))
                || ro_err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("read-only"),
            "expected ReadOnly error, got: {ro_err}"
        );
        rt.execute_query("ROLLBACK").expect("end read only tx");
    }

    #[test]
    fn b72a_txn_prepared_insert_schema_change_invalidation_negative_control() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query("CREATE TABLE drift (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
            .expect("create drift");
        let insert_sql = "INSERT INTO drift (id, val) VALUES ($1, $2)";

        // Warm fast plan at initial ddl_epoch.
        reset_fast_param_insert_test_counters();
        rt.execute_query("BEGIN").expect("begin 1");
        let r1 = rt
            .execute_query_with_params(insert_sql, &[Value::Integer(1), Value::text("ok")])
            .expect("initial insert");
        assert_eq!(r1.engine, "runtime-dml-fast");
        rt.execute_query("COMMIT").expect("commit 1");
        assert_eq!(fast_param_insert_test_counters(), (1, 1));

        // 1. ALTER TABLE adds a column with DEFAULT 77: the 2-column INSERT must
        //    not use the plan from before, which does not know the default.
        rt.execute_query("ALTER TABLE drift ADD COLUMN extra INTEGER DEFAULT 77")
            .expect("alter table");
        reset_fast_param_insert_test_counters();
        rt.execute_query("BEGIN").expect("begin 2");
        let r2 = rt
            .execute_query_with_params(insert_sql, &[Value::Integer(2), Value::text("after-alter")])
            .expect("insert after alter");
        assert_eq!(r2.engine, "runtime-dml-fast");
        rt.execute_query("COMMIT").expect("commit 2");
        assert_eq!(fast_param_insert_test_counters(), (1, 1));

        let check = rt
            .execute_query("SELECT id, val, extra FROM drift WHERE id = 2")
            .expect("select after alter");
        assert_eq!(check.result.records.len(), 1);
        assert_eq!(
            check.result.records[0].get("val"),
            Some(&Value::text("after-alter"))
        );
        assert_eq!(
            check.result.records[0].get("extra"),
            Some(&Value::Integer(77))
        );

        // 2. DROP + CREATE with stricter INTEGER column type and UNIQUE index:
        //    cached token/plan MUST recompile and enforce both new type and new unique rule!
        rt.execute_query("DROP TABLE drift").expect("drop drift");
        rt.execute_query(
            "CREATE TABLE drift (id INTEGER PRIMARY KEY, val INTEGER NOT NULL UNIQUE)",
        )
        .expect("recreate drift");

        rt.execute_query("BEGIN").expect("begin 3");
        let type_err = rt.execute_query_with_params(
            insert_sql,
            &[Value::Integer(1), Value::text("not-an-integer")],
        );
        assert!(
            type_err.is_err(),
            "recreated table with INTEGER column must reject text"
        );
        rt.execute_query_with_params(insert_sql, &[Value::Integer(1), Value::Integer(42)])
            .expect("valid insert into recreated table");
        let uniq_err =
            rt.execute_query_with_params(insert_sql, &[Value::Integer(2), Value::Integer(42)]);
        assert!(
            uniq_err.is_err(),
            "recreated table UNIQUE(val) must reject duplicate val"
        );
        rt.execute_query("COMMIT").expect("commit 3");

        let recreated = rt
            .execute_query("SELECT id, val FROM drift")
            .expect("select recreated");
        assert_eq!(recreated.result.records.len(), 1);
        assert_eq!(
            recreated.result.records[0].get("val"),
            Some(&Value::Integer(42))
        );
    }

    #[test]
    fn b80a_document_fast_point_lookup_and_token_guards() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query("CREATE DOCUMENT items_doc")
            .expect("create doc collection");
        rt.execute_query(
            r#"INSERT INTO items_doc DOCUMENT VALUES ({"doc_id":"a1","region":"us","score":10,"meta":{"id":"m1","tier":"gold"}})"#,
        )
        .expect("insert doc 1");
        rt.execute_query(
            r#"INSERT INTO items_doc DOCUMENT VALUES ({"doc_id":"a2","region":"eu","score":20,"meta":{"id":"m2","tier":"silver"}})"#,
        )
        .expect("insert doc 2");
        rt.execute_query("CREATE INDEX idx_items_doc_id ON items_doc (doc_id) USING HASH")
            .expect("create hash index");
        rt.execute_query("CREATE INDEX idx_items_meta_id ON items_doc (meta.id)")
            .expect("create nested btree+hash index");

        // 1. Direct prepared fast-select token on top-level HASH index.
        reset_fast_point_lookup_test_counters();
        let sql =
            "SELECT doc_id, region, score, meta.tier, missing FROM items_doc WHERE doc_id = $1";
        let (epoch, token) = rt
            .resolve_prepared_fast_select_token(sql)
            .expect("no transient err")
            .expect("compiled doc token");
        assert_eq!(epoch, rt.ddl_epoch());
        let (cols, rows, is_doc) = rt
            .try_execute_prepared_fast_select_token(token.as_ref(), &[Value::text("a1")])
            .expect("fast path hit")
            .expect("ok");
        assert!(is_doc);
        let col_names: Vec<&str> = cols.iter().map(AsRef::as_ref).collect();
        assert_eq!(
            col_names,
            vec!["doc_id", "region", "score", "meta.tier", "missing"]
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::text("a1"));
        assert_eq!(rows[0][1], Value::text("us"));
        assert_eq!(rows[0][2], Value::Integer(10));
        assert_eq!(rows[0][3], Value::text("gold"));
        assert_eq!(rows[0][4], Value::Null);
        assert_eq!(fast_point_lookup_test_counters(), (1, 1));

        // 2. Nested dotted indexed field (`meta.id`) via BTREE companion `_hash` pocket.
        let nested_sql = "SELECT doc_id, meta.tier AS tier FROM items_doc WHERE meta.id = $1";
        let (_, nested_token) = rt
            .resolve_prepared_fast_select_token(nested_sql)
            .expect("no transient err")
            .expect("compiled nested doc token");
        let (ncols, nrows, nis_doc) = rt
            .try_execute_prepared_fast_select_token(nested_token.as_ref(), &[Value::text("m2")])
            .expect("nested fast path hit")
            .expect("ok");
        assert!(nis_doc);
        assert_eq!(ncols[0].as_ref(), "doc_id");
        assert_eq!(ncols[1].as_ref(), "tier");
        assert_eq!(nrows.len(), 1);
        assert_eq!(nrows[0][0], Value::text("a2"));
        assert_eq!(nrows[0][1], Value::text("silver"));
        assert_eq!(fast_point_lookup_test_counters(), (2, 2));

        // 3. `execute_query_with_params` also hits the DOCUMENT fast point lookup!
        let via_sql = rt
            .execute_query_with_params(sql, &[Value::text("a2")])
            .expect("sql param query");
        assert_eq!(via_sql.result.records.len(), 1);
        assert_eq!(
            via_sql.result.records[0].get("region"),
            Some(&Value::text("eu"))
        );
        assert_eq!(fast_point_lookup_test_counters(), (3, 3));

        // 4. Stale token after DROP INDEX returns None immediately.
        rt.execute_query("DROP INDEX idx_items_doc_id ON items_doc")
            .expect("drop index");
        assert!(
            rt.try_execute_prepared_fast_select_token(token.as_ref(), &[Value::text("a1")])
                .is_none(),
            "stale token after DROP INDEX must decline"
        );
        assert!(
            rt.resolve_prepared_fast_select_token(sql)
                .expect("ok")
                .is_none(),
            "unindexed DOCUMENT query must not compile fast token"
        );

        // 5. Masked table with anonymous / non-admin caller declines fast token and masks value.
        rt.execute_query(
            "CREATE TABLE pii_guard (id INTEGER PRIMARY KEY, email TEXT MASKED WITH EMAIL)",
        )
        .expect("create masked table");
        rt.execute_query("INSERT INTO pii_guard (id, email) VALUES (1, 'bob@example.com')")
            .expect("insert masked row");
        assert!(
            rt.resolve_prepared_fast_select_token("SELECT id, email FROM pii_guard WHERE id = $1")
                .expect("ok")
                .is_none(),
            "masked table must never compile fast-select token"
        );
        super::execution_context::set_anonymous_request(true);
        let masked_res = rt
            .execute_query_with_params(
                "SELECT id, email FROM pii_guard WHERE id = $1",
                &[Value::Integer(1)],
            )
            .expect("masked select");
        super::execution_context::set_anonymous_request(false);
        assert_ne!(
            masked_res.result.records[0].get("email"),
            Some(&Value::text("bob@example.com")),
            "anonymous caller must receive masked PII value"
        );
    }

    #[test]
    fn b114a_swar_literal_scan_matches_reference_across_720_cases() {
        fn ref_find_quote_or_backslash(bytes: &[u8], start: usize) -> Option<usize> {
            bytes[start..]
                .iter()
                .position(|&b| b == b'\'' || b == b'\\')
                .map(|off| start + off)
        }

        // Exhaustive SWAR index parity across lengths 0..=40 and every alignment 0..8.
        let mut swar_cases = 0usize;
        for len in 0..=40usize {
            for target_pos in 0..=len {
                for target_byte in [b'\'', b'\\'] {
                    let mut buf = vec![b'a'; len];
                    if target_pos < len {
                        buf[target_pos] = target_byte;
                    }
                    // Also place a second marker later to verify lowest-index tie breaking.
                    if target_pos + 3 < len {
                        buf[target_pos + 3] = if target_byte == b'\'' { b'\\' } else { b'\'' };
                    }
                    for start in 0..=len.min(9) {
                        assert_eq!(
                            find_quote_or_backslash_swar(&buf, start),
                            ref_find_quote_or_backslash(&buf, start),
                            "SWAR mismatch len={len} target_pos={target_pos} start={start}"
                        );
                        swar_cases += 1;
                    }
                }
            }
        }
        assert!(swar_cases > 720);

        // End-to-end SQL parser parity across 720+ literal combinations:
        // ASCII, multi-byte UTF-8 (2/3/4-byte), escaped `''` at every alignment,
        // 8 KiB payloads, backslash rejections, and unterminated strings.
        let mut parse_cases = 0usize;
        let prefixes = [
            "",
            "x",
            "xy",
            "xyz",
            "abcd",
            "abcde",
            "abcdef",
            "abcdefg",
            "abcdefgh",
            "café",
            "東京タワー",
            "🚀✨🔥",
        ];
        let middles = [
            "",
            "''",
            "''''",
            "a''b",
            "café''東京''🚀",
            "plain_payload_0123456789",
            "''''''",
            "o''clock",
        ];
        let suffixes = ["", "z", "é", "中", "🎉", "tail12345678"];
        for p in prefixes {
            for m in middles {
                for s in suffixes {
                    let raw_lit = format!("{p}{m}{s}");
                    let expected_text = raw_lit.replace("''", "'");
                    let sql = format!(
                        "INSERT INTO items (id, body, score, ok, opt) VALUES (42, '{raw_lit}', 3.5, TRUE, NULL), (-7, '{raw_lit}', -1.25e2, FALSE, NULL)"
                    );
                    let parsed = parse_fast_literal_batch_insert(&sql)
                        .unwrap_or_else(|| panic!("expected parse for: {raw_lit}"));
                    assert_eq!(parsed.table, "items");
                    assert_eq!(parsed.columns, vec!["id", "body", "score", "ok", "opt"]);
                    assert_eq!(parsed.rows.len(), 2);
                    assert_eq!(parsed.rows[0][0], Value::Integer(42));
                    assert_eq!(parsed.rows[0][1], Value::text(expected_text.as_str()));
                    assert_eq!(parsed.rows[0][2], Value::Float(3.5));
                    assert_eq!(parsed.rows[0][3], Value::Boolean(true));
                    assert_eq!(parsed.rows[0][4], Value::Null);
                    assert_eq!(parsed.rows[1][0], Value::Integer(-7));
                    assert_eq!(parsed.rows[1][1], Value::text(expected_text.as_str()));
                    assert_eq!(parsed.rows[1][2], Value::Float(-125.0));
                    assert_eq!(parsed.rows[1][3], Value::Boolean(false));
                    assert_eq!(parsed.rows[1][4], Value::Null);
                    parse_cases += 1;
                }
            }
        }
        assert!(parse_cases >= 576);

        // 8 KiB payloads with quotes & UTF-8 at arbitrary offsets.
        for offset in [0usize, 1, 7, 8, 9, 4095, 4096, 8184, 8191] {
            let mut body = "a".repeat(8192);
            body.insert_str(offset, "''🚀東京''");
            let expected = body.replace("''", "'");
            let sql = format!("INSERT INTO big (id, payload) VALUES (1, '{body}')");
            let parsed = parse_fast_literal_batch_insert(&sql).expect("8 KiB parse");
            assert_eq!(parsed.rows[0][1], Value::text(expected));
            parse_cases += 1;
        }

        // Backslash escapes at every alignment (0..=24 + tail) MUST decline cleanly.
        for pad in 0..=24usize {
            for prefix_quote in [false, true] {
                let lead = "q".repeat(pad);
                let mid = if prefix_quote { "''" } else { "" };
                let sql = format!("INSERT INTO esc (id, body) VALUES (1, '{lead}{mid}\\n_tail')");
                assert!(
                    parse_fast_literal_batch_insert(&sql).is_none(),
                    "backslash must decline at pad={pad} prefix_quote={prefix_quote}"
                );
                parse_cases += 1;
            }
        }

        // Unterminated strings, expressions, params, trailing clauses, multi-statements MUST decline.
        for bad in [
            "INSERT INTO t (id, s) VALUES (1, 'unterminated)",
            "INSERT INTO t (id, s) VALUES (1, 'ok''still_open)",
            "INSERT INTO t (id, s) VALUES (1, $1)",
            "INSERT INTO t (id, s) VALUES (1 + 2, 'ok')",
            "INSERT INTO t (id, s) VALUES (1, 'ok') RETURNING *",
            "INSERT INTO t (id, s) VALUES (1, 'ok') ON CONFLICT DO NOTHING",
            "INSERT INTO t (id, s) VALUES (1, 'ok'); DROP TABLE t",
            "INSERT INTO t (id, s) VALUES (1, 'ok') -- comment",
            "INSERT INTO t (id, s) VALUES (1, 'ok') /* comment */",
            "INSERT INTO t (id, s) VALUES (999999999999999999999999, 'ok')",
        ] {
            assert!(
                parse_fast_literal_batch_insert(bad).is_none(),
                "must decline: {bad}"
            );
            parse_cases += 1;
        }
        assert!(parse_cases >= 640);
    }
}
