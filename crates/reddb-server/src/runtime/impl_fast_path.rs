use super::execution_context::{
    current_auth_identity, current_tenant, entity_visible_under_current_snapshot,
};
use super::impl_core::has_scope_override_active;
use super::insert_table_lock::{InsertTableLock, TableLockReason};
use super::mvcc::current_connection_id;
use super::*;
use crate::catalog::CollectionModel;
#[cfg(all(test, feature = "server", not(target_family = "wasm")))]
use crate::cluster::live_coordinator::deterministic_sim::{Decision, Point};
use crate::replication::cdc::ChangeOperation;
use crate::runtime::collection_contract::{CollectionContractGate, MutationKind};
use crate::runtime::index_store::{CollectionMutationState, IndexMethodKind};
use crate::runtime::locking::LockerGuard;
use crate::runtime::write_gate::WriteKind;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::transaction::snapshot::ClosedVersion;
use crate::storage::unified::hash_index::{HashCandidates, ShardedHashIndex};
use crate::storage::unified::EntityId;
use crate::storage::{Metadata, SegmentManager, UnifiedEntity};
use reddb_engine::catalog::enforcement::InsertNormalizer;
use reddb_engine::query::records::{projected_row_schema, projected_table_row};
use reddb_rql::ast::{BinOp, CompareOp, Expr, FieldRef, Projection, QueryExpr, TableSource};
use reddb_rql::ast::{InsertQuery, SelectItem};
use reddb_rql::modes::QueryMode;
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::{DataType, Value};
use std::sync::atomic::Ordering;

const FAST_POINT_LOOKUP_CACHE_MAX: usize = 512;
const FAST_IN_LITERAL_MAX: usize = 256;
const FAST_RANGE_LIMIT_MAX_WINDOW: usize = 4096;
const FAST_DOC_MAX_ROOTS: usize = 16;

#[path = "prepared_page.rs"]
mod prepared_page;

pub(crate) struct FastPlanCacheEntry<P> {
    epoch: u64,
    plan: Option<Arc<P>>,
}

impl<P> Clone for FastPlanCacheEntry<P> {
    fn clone(&self) -> Self {
        Self {
            epoch: self.epoch,
            plan: self.plan.clone(),
        }
    }
}

pub(super) type FastPointLookupCacheEntry = FastPlanCacheEntry<FastPointLookupPlan>;
pub(super) type FastRangeLimitCacheEntry = FastPlanCacheEntry<FastRangeLimitPlan>;
pub(super) type FastParamInsertCacheEntry = FastPlanCacheEntry<FastParamInsertPlan>;
pub(crate) type FastParamUpdateCacheEntry = FastPlanCacheEntry<FastParamUpdatePlan>;

enum FastOwnXids {
    None,
    One(crate::storage::transaction::snapshot::Xid),
    Many(std::collections::HashSet<crate::storage::transaction::snapshot::Xid>),
}

enum FastReadTxnState {
    Autocommit,
    InTransaction {
        snapshot: crate::storage::transaction::snapshot::Snapshot,
        _retention: Option<crate::storage::transaction::snapshot::SnapshotRetentionGuard>,
        own_xids: FastOwnXids,
    },
}

impl FastReadTxnState {
    #[inline]
    fn entity_visible(
        &self,
        snap_mgr: &crate::storage::transaction::snapshot::SnapshotManager,
        entity: &UnifiedEntity,
    ) -> Option<bool> {
        if entity.branch_version().is_some() {
            return None;
        }
        match self {
            Self::Autocommit => snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax),
            Self::InTransaction { snapshot, .. } => {
                let xmin = entity.xmin;
                if xmin != 0 && snap_mgr.is_aborted(xmin) {
                    return Some(false);
                }
                let xmax = entity.xmax;
                let effective_xmax = if xmax != 0 && snap_mgr.is_aborted(xmax) {
                    0
                } else {
                    xmax
                };
                Some(snapshot.sees(xmin, effective_xmax))
            }
        }
    }
    #[inline]
    fn is_clean_after_read(
        &self,
        snap_mgr: &crate::storage::transaction::snapshot::SnapshotManager,
        table: &str,
    ) -> bool {
        if snap_mgr.replays_changes() {
            return false;
        }
        match self {
            Self::Autocommit => !snap_mgr.has_active_real_writers_of(table),
            Self::InTransaction {
                snapshot,
                own_xids: FastOwnXids::None,
                ..
            } => {
                !snap_mgr.snapshot_hides_real_writers_of(snapshot, table)
                    && !snap_mgr.real_writer_of_began_after(snapshot, table)
            }
            Self::InTransaction {
                snapshot,
                own_xids: FastOwnXids::One(xid),
                ..
            } => !snap_mgr.others_changed_one(snapshot, *xid, table),
            Self::InTransaction {
                snapshot,
                own_xids: FastOwnXids::Many(own),
                ..
            } => !snap_mgr.others_changed(snapshot, own, table),
        }
    }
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

#[derive(Clone)]
enum FastUpdateRhs {
    Param(usize),
    Literal(Value),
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
    runtime_id: u64,
    table: String,
    table_arc: Arc<str>,
    ddl_epoch: u64,
    lookup_is_unique: bool,
    pk_col_idx: usize,
    pk_col_type: Option<DataType>,
    pk_param_idx: usize,
    expected_param_count: usize,
    assignments: Vec<FastUpdateAssignment>,
    expected_row_schema: Arc<Vec<String>>,
    manager: Arc<SegmentManager>,
    schema_epoch: u64,
    pk_index_name: String,
    pk_hash_index: Arc<ShardedHashIndex>,
    pk_hash_index_gen: u64,
    unmodified_secondary_cols: Vec<(String, usize)>,
    statement: QueryExpr,
}

impl FastParamUpdatePlan {
    fn is_still_current(
        &self,
        id: crate::storage::unified::EntityId,
        cold: &Option<(Option<Metadata>, u64)>,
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

fn is_plain_row_insert(insert: &InsertQuery) -> bool {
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
    pub(crate) given_columns: Arc<Vec<String>>,
    pub(crate) column_names: Arc<Vec<String>>,
    row_count: usize,
    cells: Vec<FastInsertCell>,
    expected_param_count: usize,
    identity_row: bool,
    pub(crate) suppress_events: bool,
    pub(crate) single_pk_stripe: Option<SinglePkStripePlan>,
    pub(crate) manager: Option<Arc<SegmentManager>>,
    pub(crate) pk_hash_index: Option<Arc<ShardedHashIndex>>,
    pub(crate) pk_hash_index_gen: u64,
    pub(crate) single_pk_index_only: bool,
    pub(crate) schema_bloom: u64,
    pub(crate) table_lock: TableLockReason,
    pub(crate) indexed_schema: Vec<String>,
    pub(crate) indexed_slots: Vec<usize>,
    pub(crate) has_cached_indexed_slots: bool,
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
        projected_columns: Vec<String>,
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
    plain_columns_only: bool,
    source: FastPointLookupSource,
    filter_col_type: Option<DataType>,
    out_columns: Vec<String>,
    out_col_names: Arc<[Arc<str>]>,
    out_schema: Arc<Vec<Arc<str>>>,
    out_has_rid_column: bool,
    limit: Option<usize>,
    manager: Arc<SegmentManager>,
    hash_index: Arc<ShardedHashIndex>,
    hash_index_gen: u64,
    collection_mutation: Arc<CollectionMutationState>,
    unscoped_mutation: Arc<CollectionMutationState>,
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
    #[cfg(test)]
    pub(crate) static SHORT_WRITES_OFF: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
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
    let before_eq = &before_num.as_bytes()[..before_num.len() - 1];
    if matches!(before_eq.last(), Some(b'!' | b'<' | b'>' | b'=')) {
        return None;
    }
    let mut template = String::with_capacity(before_num.len() + 3);
    template.push_str(before_num);
    template.push_str(" $1");
    Some((template, Value::Integer(n)))
}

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
        template.push_str(&format!(" = ${}", values.len() + 1));
        let after = after.trim_start();
        if after.is_empty() {
            return Some((template, values));
        }
        rest = after.strip_prefix(',')?.trim_start();
        template.push_str(", ");
    }
}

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
pub(super) fn parse_fast_literal_batch_insert(sql: &str) -> Option<FastLiteralBatchInsert> {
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
    let table = consume_ident(&mut pos)?.to_string();
    skip_ws(&mut pos);
    if pos >= len || bytes[pos] != b'(' {
        return None;
    }
    pos += 1;
    let mut columns = Vec::with_capacity(8);
    loop {
        skip_ws(&mut pos);
        columns.push(consume_ident(&mut pos)?.to_string());
        skip_ws(&mut pos);
        if pos >= len {
            return None;
        }
        match bytes[pos] {
            b',' => pos += 1,
            b')' => {
                pos += 1;
                break;
            }
            _ => return None,
        }
    }
    let col_count = columns.len();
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
    let mut rows = Vec::with_capacity(est_rows);
    loop {
        if pos >= len || bytes[pos] != b'(' {
            return None;
        }
        pos += 1;
        let mut current_row = Vec::with_capacity(col_count);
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
                        let val = match escaped {
                            Some(mut buf) => {
                                buf.push_str(&sql[seg_start..hit]);
                                Value::text(buf)
                            }
                            None => Value::text(&sql[seg_start..hit]),
                        };
                        current_row.push(val);
                        break;
                    }
                }
                b'0'..=b'9' | b'-' | b'+' => {
                    let num_start = pos;
                    let eat_digits = |p: &mut usize| -> bool {
                        let s = *p;
                        while *p < len && bytes[*p].is_ascii_digit() {
                            *p += 1;
                        }
                        *p > s
                    };
                    if matches!(bytes[pos], b'-' | b'+') {
                        pos += 1;
                    }
                    if !eat_digits(&mut pos) {
                        return None;
                    }
                    let mut is_float = false;
                    if pos < len && bytes[pos] == b'.' {
                        is_float = true;
                        pos += 1;
                        if !eat_digits(&mut pos) {
                            return None;
                        }
                    }
                    if pos < len && matches!(bytes[pos], b'e' | b'E') {
                        is_float = true;
                        pos += 1;
                        if pos < len && matches!(bytes[pos], b'+' | b'-') {
                            pos += 1;
                        }
                        if !eat_digits(&mut pos) {
                            return None;
                        }
                    }
                    if pos < len && !is_fast_value_delim(bytes[pos]) {
                        return None;
                    }
                    let slice = &sql[num_start..pos];
                    let val = if is_float {
                        let f: f64 = slice.parse().ok()?;
                        f.is_finite().then_some(Value::Float(f))?
                    } else {
                        Value::Integer(slice.parse().ok()?)
                    };
                    current_row.push(val);
                }
                b'N' | b'n' | b'T' | b't' | b'F' | b'f' => {
                    let (kw, val): (&[u8], Value) = match bytes[pos] {
                        b'N' | b'n' => (b"NULL", Value::Null),
                        b'T' | b't' => (b"TRUE", Value::Boolean(true)),
                        _ => (b"FALSE", Value::Boolean(false)),
                    };
                    let end = pos + kw.len();
                    if end > len
                        || !bytes[pos..end].eq_ignore_ascii_case(kw)
                        || (end < len && !is_fast_value_delim(bytes[end]))
                    {
                        return None;
                    }
                    pos = end;
                    current_row.push(val);
                }
                _ => return None,
            }
            skip_ws(&mut pos);
            let expected = if col_idx + 1 < col_count { b',' } else { b')' };
            if pos >= len || bytes[pos] != expected {
                return None;
            }
            pos += 1;
        }
        rows.push(current_row);
        skip_ws(&mut pos);
        if pos < len && bytes[pos] == b',' {
            pos += 1;
            skip_ws(&mut pos);
            continue;
        }
        break;
    }
    if rows.is_empty() {
        return None;
    }
    if pos < len && bytes[pos] == b';' {
        pos += 1;
        skip_ws(&mut pos);
    }
    if pos != len {
        return None;
    }
    Some(FastLiteralBatchInsert {
        table,
        columns,
        rows,
    })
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
    use crate::storage::query::unified::*;
    let mut out: Vec<Arc<str>> = Vec::with_capacity(10 + schema.len());
    out.extend(schema.iter().map(|name| Arc::from(name.as_str())));
    out.extend([
        sys_key_rcollection(),
        sys_key_rkind(),
        sys_key_rtenant(),
        sys_key_rcreated_at(),
        sys_key_rupdated_at(),
    ]);
    for (name, key) in [
        ("collection", sys_key_collection()),
        ("kind", sys_key_kind()),
        ("tenant", sys_key_tenant()),
        ("created_at", sys_key_created_at()),
        ("updated_at", sys_key_updated_at()),
    ] {
        if !schema.iter().any(|col| col == name) {
            out.push(key);
        }
    }
    Arc::new(out)
}
fn fast_projected_table_row(
    entity: &UnifiedEntity,
    row: &crate::storage::RowData,
    sys_schema: Arc<Vec<Arc<str>>>,
    mut values: Vec<Value>,
    out_has_rid_column: bool,
) -> UnifiedRecord {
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
    UnifiedRecord::from_columnar(sys_schema, values)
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
    entity: &UnifiedEntity,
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
        return row.get_field(&expected_schema[col_idx]);
    }
    row.get_field(&expected_schema[col_idx])
}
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
    entity: &'a UnifiedEntity,
    row: &'a crate::storage::RowData,
) -> FastDocBody<'a> {
    use reddb_engine::storage::entity::EntityKind;
    use reddb_engine::storage::visibility::{
        MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING, MODERATION_STATUS_REJECTED,
    };
    if !matches!(entity.kind, EntityKind::TableRow { .. })
        || (entity.has_aux()
            && (!entity.embeddings().is_empty()
                || !entity.cross_refs().is_empty()
                || entity.branch_version().is_some()))
    {
        return FastDocBody::Fallback;
    }
    let mut body_slice: Option<&'a [u8]> = None;
    let mut moderation_hidden = false;
    let mut inspect = |name: &str, val: &'a Value| -> bool {
        if name == "body" {
            if body_slice.is_some() {
                return false;
            }
            match val {
                Value::Json(bytes)
                    if bytes.starts_with(reddb_types::document_body_codec::MAGIC) =>
                {
                    body_slice = Some(bytes.as_slice());
                    true
                }
                _ => false,
            }
        } else if name == MODERATION_STATUS_FIELD {
            match val {
                Value::Text(status)
                    if status.as_ref() == MODERATION_STATUS_PENDING
                        || status.as_ref() == MODERATION_STATUS_REJECTED =>
                {
                    moderation_hidden = true;
                    true
                }
                _ => false,
            }
        } else {
            false
        }
    };
    if let Some(named) = &row.named {
        if named.is_empty() || named.len() > 2 || !named.iter().all(|(k, v)| inspect(k.as_str(), v))
        {
            return FastDocBody::Fallback;
        }
    } else if let Some(schema) = &row.schema {
        if schema.is_empty()
            || schema.len() > 2
            || row.columns.len() != schema.len()
            || !schema
                .iter()
                .zip(row.columns.iter())
                .all(|(k, v)| inspect(k.as_str(), v))
        {
            return FastDocBody::Fallback;
        }
    } else {
        return FastDocBody::Fallback;
    }
    let Some(body) = body_slice else {
        return FastDocBody::Fallback;
    };
    if moderation_hidden {
        FastDocBody::ModerationHidden
    } else {
        FastDocBody::Body(body)
    }
}
#[inline]
fn fast_doc_fallback_value(
    fallback: FastDocFallback,
    entity: &UnifiedEntity,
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
#[inline]
fn decode_non_secret_borrowed(
    body: &[u8],
    off: u32,
) -> Result<reddb_types::document_body_codec::BorrowedDocValue<'_>, ()> {
    let borrowed = reddb_types::document_body_codec::decode_borrowed_value_at_offset(body, off)
        .map_err(|_| ())?;
    crate::bail_if!(
        matches!(
            borrowed,
            reddb_types::document_body_codec::BorrowedDocValue::Secret { .. }
        ),
        ()
    );
    Ok(borrowed)
}
#[inline]
fn decode_owned_doc_value(body: &[u8], off: u32) -> Result<Value, ()> {
    let owned = decode_non_secret_borrowed(body, off)?
        .to_owned_value(body)
        .map_err(|_| ())?;
    crate::bail_if!(matches!(owned, Value::Secret(_)), ());
    Ok(owned)
}
#[inline]
fn doc_slot_equals(body: &[u8], off: u32, expected: &Value) -> Result<bool, ()> {
    borrowed_doc_value_eq(decode_non_secret_borrowed(body, off)?, body, expected)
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
    if rest.is_empty() {
        return decode_owned_doc_value(rdoc_bytes, val_off).map(Some);
    }
    resolve_fast_doc_nested_borrowed(
        decode_non_secret_borrowed(rdoc_bytes, val_off)?,
        rdoc_bytes,
        rest,
    )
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
    let resolve_json =
        |json: reddb_types::json::Value| match resolve_runtime_document_json_path(&json, tail) {
            Some(Value::Secret(_)) => Err(()),
            other => Ok(other),
        };
    match root_val {
        BorrowedDocValue::Secret { .. } => Err(()),
        BorrowedDocValue::Json(bytes) => {
            if bytes.starts_with(reddb_types::document_body_codec::MAGIC) {
                return resolve_fast_doc_nested_rdoc(bytes, tail);
            }
            let Ok(json) = reddb_types::json::from_slice(bytes) else {
                return Ok(None);
            };
            resolve_json(json)
        }
        BorrowedDocValue::Text(raw) => {
            let trimmed = raw.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                let Ok(json) = reddb_types::json::from_str(raw) else {
                    return Ok(None);
                };
                resolve_json(json)
            } else {
                Ok(None)
            }
        }
        other => {
            let owned = other.to_owned_value(body).map_err(|_| ())?;
            crate::bail_if!(matches!(owned, Value::Secret(_)), ());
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
            crate::bail_if!(matches!(owned, Value::Secret(_)), ());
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
    entity: &UnifiedEntity,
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
                return doc_slot_equals(body, off, expected);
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
            if let Some(off) = literal_slot.and_then(|s| offsets[s]) {
                return doc_slot_equals(body, off, expected);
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
    entity: &UnifiedEntity,
    table_name: &str,
    offsets: &[Option<u32>],
) -> Result<Value, ()> {
    match spec {
        FastDocFieldSpec::LogicalId => Ok(Value::UnsignedInteger(entity.logical_id().raw())),
        FastDocFieldSpec::TopLevel {
            root_slot,
            fallback,
        } => match offsets[*root_slot] {
            Some(off) => decode_owned_doc_value(body, off),
            None => {
                Ok(fast_doc_fallback_value(*fallback, entity, table_name).unwrap_or(Value::Null))
            }
        },
        FastDocFieldSpec::NestedPath {
            literal_slot,
            root_slot,
            tail,
        } => {
            if let Some(off) = literal_slot.and_then(|s| offsets[s]) {
                return decode_owned_doc_value(body, off);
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
    bytes.first().copied().is_some_and(is_fast_ident_start)
        && bytes[1..].iter().copied().all(is_fast_ident_cont)
        && !reddb_rql::lexer::is_keyword_or_special_token(s)
}
enum SimpleKvOp<'a> {
    Get(&'a str, &'a str),
    Put(&'a str, &'a str, &'a str),
}
fn parse_simple_kv_query(trimmed: &str) -> Option<SimpleKvOp<'_>> {
    let bytes = trimmed.as_bytes();
    if bytes.len() < 9 || !bytes[..3].eq_ignore_ascii_case(b"KV ") {
        return None;
    }
    let rest = trimmed[3..].trim_start();
    let rest_bytes = rest.as_bytes();
    if rest_bytes.len() > 4 && rest_bytes[..4].eq_ignore_ascii_case(b"GET ") {
        let (collection, key) = parse_simple_kv_target(rest[4..].trim())?;
        return Some(SimpleKvOp::Get(collection, key));
    }
    if rest_bytes.len() > 4 && rest_bytes[..4].eq_ignore_ascii_case(b"PUT ") {
        let body = rest[4..].trim();
        let eq_pos = body.find('=')?;
        let (collection, key) = parse_simple_kv_target(body[..eq_pos].trim())?;
        let val_part = body[eq_pos + 1..].trim();
        let inner = val_part.strip_prefix('\'')?.strip_suffix('\'')?;
        if !inner.contains('\'') && !inner.contains('\\') {
            return Some(SimpleKvOp::Put(collection, key, inner));
        }
    }
    None
}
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
        return None;
    }
    Some((head, table.split_whitespace().next()?, entity_id))
}
#[cfg(test)]
thread_local! {
    pub(crate) static FAST_UPDATE_LOGGED: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    pub(crate) static FAST_UPDATE_READ: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}
fn selects_all_columns(head: &str) -> bool {
    let mut words = head.split_whitespace().skip(1);
    words.next() == Some("*")
        && words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("FROM"))
}
#[inline]
fn fast_cancelled_err<T>() -> Option<RedDBResult<T>> {
    crate::runtime::query_budget::request_cancelled().then(|| {
        Err(RedDBError::quota(
            "duration:query_cancelled:request_deadline",
        ))
    })
}
fn fast_select_result(
    query: &str,
    engine: &'static str,
    columns: Vec<String>,
    records: Vec<UnifiedRecord>,
    rows_scanned: u64,
) -> RuntimeQueryResult {
    RuntimeQueryResult::select(
        query.to_string(),
        QueryMode::Sql,
        "select",
        engine,
        UnifiedResult {
            columns,
            records,
            stats: crate::storage::query::unified::QueryStats {
                rows_scanned,
                ..Default::default()
            },
            pre_serialized_json: None,
        },
    )
}
fn resolve_plan_cache<P: 'static>(
    cache: &parking_lot::RwLock<HashMap<String, FastPlanCacheEntry<P>>>,
    tls: Option<&'static std::thread::LocalKey<std::cell::RefCell<TlsPlanCache<P>>>>,
    rt_id: u64,
    epoch: u64,
    key: &str,
    compile: impl FnOnce() -> Option<Result<Arc<P>, ()>>,
) -> Result<Option<Arc<P>>, ()> {
    if let Some(tls) = tls {
        if let Some(hit) = tls.with(|c| c.borrow().get(rt_id, epoch, key)) {
            return Ok(hit);
        }
    }
    {
        let guard = cache.read();
        if let Some(entry) = guard.get(key) {
            if entry.epoch == epoch {
                let plan = entry.plan.clone();
                if let Some(tls) = tls {
                    tls.with(|c| c.borrow_mut().insert(rt_id, epoch, key, plan.as_ref()));
                }
                return Ok(plan);
            }
        }
    }
    let plan = match compile() {
        Some(Ok(plan)) => Some(plan),
        Some(Err(())) => return Err(()),
        None => None,
    };
    {
        let mut guard = cache.write();
        if guard.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !guard.contains_key(key) {
            guard.clear();
        }
        guard.insert(
            key.to_string(),
            FastPlanCacheEntry {
                epoch,
                plan: plan.clone(),
            },
        );
    }
    if let Some(tls) = tls {
        tls.with(|c| c.borrow_mut().insert(rt_id, epoch, key, plan.as_ref()));
    }
    Ok(plan)
}
fn resolve_declared_col_type(
    contract: &crate::physical::CollectionContract,
    col_name: &str,
) -> Option<DataType> {
    contract
        .declared_columns
        .iter()
        .find(|c| c.name == col_name)
        .and_then(|c| {
            DataType::from_sql_name(&c.data_type)
                .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
        })
}
fn has_common_unsupported_select_clauses(tq: &reddb_rql::ast::TableQuery) -> bool {
    !matches!(tq.source, None | Some(TableSource::Name(_)))
        || tq.table.is_empty()
        || tq.table.eq_ignore_ascii_case("any")
        || tq.table.starts_with("red.")
        || tq.table.starts_with("information_schema.")
        || tq.table.starts_with("pg_")
        || !tq.group_by.is_empty()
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
        || tq.select_items.iter().any(|item| {
            matches!(
                item,
                SelectItem::Expr { expr, .. }
                    if reddb_rql::sql_lowering::expr_contains_parameter(expr)
            )
        })
}
fn extract_eq_col_param(expr: &Expr) -> Option<(&str, &str, usize)> {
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
        ) => Some((table.as_str(), column.as_str(), *index)),
        _ => None,
    }
}
fn declared_or_manager_schema(
    manager: &SegmentManager,
    contract: &crate::physical::CollectionContract,
) -> Arc<Vec<String>> {
    manager.column_schema().unwrap_or_else(|| {
        Arc::new(
            contract
                .declared_columns
                .iter()
                .map(|c| c.name.clone())
                .collect(),
        )
    })
}
fn table_schema_matches(manager: &SegmentManager, expected: &Arc<Vec<String>>) -> bool {
    manager
        .column_schema()
        .is_none_or(|cur| Arc::ptr_eq(&cur, expected) || cur.as_slice() == expected.as_slice())
}
fn project_fast_table_values(
    entity: &UnifiedEntity,
    row: &crate::storage::RowData,
    expected_row_schema: &Arc<Vec<String>>,
    out_col_indices: &[FastTableOutColumn],
    projects_all: bool,
    capacity: usize,
) -> Option<Vec<Value>> {
    if projects_all && row_has_extra_named_fields(row, expected_row_schema) {
        return None;
    }
    let mut values = Vec::with_capacity(capacity);
    for &out_col in out_col_indices {
        values.push(read_fast_table_out_column(
            entity,
            row,
            expected_row_schema,
            out_col,
        )?);
    }
    Some(values)
}
#[allow(clippy::type_complexity)]
fn compile_fast_table_projections(
    projections: &[Projection],
    row_schema: &[String],
    matches_table: impl Fn(&str) -> bool,
) -> Option<(
    Vec<String>,
    Vec<FastTableOutColumn>,
    Arc<Vec<Arc<str>>>,
    bool,
    usize,
    bool,
)> {
    let mut out_columns = Vec::with_capacity(projections.len());
    let mut out_col_indices = Vec::with_capacity(projections.len());
    for proj in projections {
        match proj {
            Projection::All => {
                for (si, col_name) in row_schema.iter().enumerate() {
                    out_columns.push(col_name.clone());
                    out_col_indices.push(FastTableOutColumn::RowCol(si));
                }
            }
            Projection::Column(col) | Projection::Alias(col, _)
                if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
            {
                out_col_indices.push(resolve_fast_table_out_column(row_schema, col)?);
                let name = match proj {
                    Projection::Alias(_, alias) => alias.clone(),
                    _ => col.clone(),
                };
                out_columns.push(name);
            }
            Projection::Field(FieldRef::TableColumn { table, column }, alias)
                if matches_table(table) && !column.contains('.') && !column.starts_with('_') =>
            {
                out_col_indices.push(resolve_fast_table_out_column(row_schema, column)?);
                let label = alias
                    .clone()
                    .unwrap_or_else(|| reddb_engine::query::labels::projection_name(proj));
                out_columns.push(label);
            }
            _ => return None,
        }
    }
    let user_col_count = out_columns.len();
    let (out_schema, out_has_rid_column) =
        fast_output_schema(projections, &mut out_columns, |idx| {
            matches!(out_col_indices.get(idx), Some(FastTableOutColumn::Rid))
        })?;
    let projects_all = matches!(projections, [Projection::All]);
    Some((
        out_columns,
        out_col_indices,
        out_schema,
        out_has_rid_column,
        user_col_count,
        projects_all,
    ))
}
impl RedDBRuntime {
    pub(crate) fn try_fast_kv_command(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if let Err(err) = self.fast_read_preflight()? {
            return Some(Err(err));
        }
        let trimmed = query.trim().trim_end_matches(';').trim_end();
        match parse_simple_kv_query(trimmed)? {
            SimpleKvOp::Get(collection, key) => {
                let cmd = reddb_rql::ast::KvCommand::Get {
                    model: CollectionModel::KV,
                    collection: collection.to_string(),
                    key: key.to_string(),
                };
                Some(self.execute_kv_command(query, &cmd))
            }
            SimpleKvOp::Put(collection, key, inner) => {
                if let Err(err) = self.checkpoint_before_statement_for(
                    super::memory_admission::WritePaceScope::Collection(collection),
                ) {
                    return Some(Err(err));
                }
                let cmd = reddb_rql::ast::KvCommand::Put {
                    model: CollectionModel::KV,
                    collection: collection.to_string(),
                    key: key.to_string(),
                    value: Value::text(inner.to_string()),
                    ttl_ms: None,
                    tags: Vec::new(),
                    if_not_exists: false,
                };
                Some(self.execute_kv_command(query, &cmd))
            }
        }
    }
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
            let (plan, value) = if params.len() == 1 {
                (self.resolve_fast_point_lookup_plan(sql)?, params[0].clone())
            } else if params.is_empty() {
                let (template, literal_val) = split_trailing_int_eq_literal(sql)?;
                (self.resolve_fast_point_lookup_plan(&template)?, literal_val)
            } else {
                return None;
            };
            let shard_col = shard_col_lookup(&plan.table);
            return plan
                .filter_column_name()
                .is_some_and(|c| c.eq_ignore_ascii_case(&shard_col))
                .then(|| ClusterFastKey::TableValue {
                    table: plan.table.clone(),
                    value,
                    is_write: false,
                });
        }
        if params.is_empty() {
            let clean = trimmed.trim().trim_end_matches(';').trim_end();
            if clean.contains(';') {
                return None;
            }
            return match parse_simple_kv_query(clean)? {
                SimpleKvOp::Get(collection, key) => Some(ClusterFastKey::KvKey {
                    collection: collection.to_string(),
                    key: key.to_string(),
                    is_write: false,
                }),
                SimpleKvOp::Put(collection, key, _) => Some(ClusterFastKey::KvKey {
                    collection: collection.to_string(),
                    key: key.to_string(),
                    is_write: true,
                }),
            };
        }
        None
    }
    #[inline]
    fn fast_read_preflight(&self) -> Option<RedDBResult<()>> {
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
        }
        Some(Ok(()))
    }
    #[inline]
    fn fast_indexed_read_preflight(&self) -> Option<RedDBResult<()>> {
        if !self.fast_indexed_read_context_eligible() {
            return None;
        }
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
        }
        Some(Ok(()))
    }
    pub(crate) fn try_fast_point_select_inline(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if self.db().store().save_holds_writers() {
            return None;
        }
        if params.is_empty() {
            if !self
                .inner
                .transaction_state
                .in_transaction(current_connection_id())
            {
                if let Some(result) = self.try_fast_entity_lookup(query) {
                    return Some(result);
                }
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
        if let Err(err) = self.fast_indexed_read_preflight()? {
            return Some(Err(err));
        }
        let plan = self.resolve_fast_point_lookup_plan(query)?;
        self.execute_fast_point_lookup_plan(query, &plan, &params[0])
    }
    pub(crate) fn try_fast_literal_indexed_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if let Err(err) = self.fast_indexed_read_preflight()? {
            return Some(Err(err));
        }
        let (template, literal_val) = split_trailing_int_eq_literal(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        self.execute_fast_point_lookup_plan(query, &plan, &literal_val)
    }
    pub(crate) fn try_fast_param_range_limit_lookup(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.len() != 3 {
            return None;
        }
        let trimmed = query.trim_start();
        if trimmed.len() < 24 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") {
            return None;
        }
        if let Err(err) = self.fast_indexed_read_preflight()? {
            return Some(Err(err));
        }
        let plan = self.resolve_fast_range_limit_plan(query)?;
        self.execute_fast_range_limit_plan(query, &plan, params)
    }
    pub(crate) fn try_fast_literal_in_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if let Err(err) = self.fast_indexed_read_preflight()? {
            return Some(Err(err));
        }
        let (template, mut ints) = split_trailing_int_in_literals(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        ints.sort_unstable();
        ints.dedup();
        self.execute_fast_int_in_lookup_plan(query, &plan, &ints)
    }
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
    fn fast_indexed_read_context_eligible(&self) -> bool {
        let conn_id = current_connection_id();
        if !self.fast_path_base_context_eligible(conn_id) {
            return false;
        }
        #[cfg(test)]
        if self.index_store_ref().mutation_hook.lock().is_some() {
            return false;
        }
        match self.inner.transaction_state.characteristics(conn_id) {
            None => true,
            Some((
                crate::storage::transaction::IsolationLevel::ReadCommitted
                | crate::storage::transaction::IsolationLevel::SnapshotIsolation,
                _,
            )) => true,
            Some((
                crate::storage::transaction::IsolationLevel::Serializable
                | crate::storage::transaction::IsolationLevel::ReadUncommitted,
                _,
            )) => false,
        }
    }
    fn prepare_fast_indexed_read(
        &self,
        table: &str,
        snap_mgr: &Arc<crate::storage::transaction::snapshot::SnapshotManager>,
    ) -> Option<FastReadTxnState> {
        let conn_id = current_connection_id();
        if !self.inner.transaction_state.has_active_transactions() {
            return Some(FastReadTxnState::Autocommit);
        }
        self.prepare_fast_indexed_read_for_conn(conn_id, table, snap_mgr)
    }
    fn prepare_fast_indexed_read_for_conn(
        &self,
        conn_id: u64,
        table: &str,
        snap_mgr: &Arc<crate::storage::transaction::snapshot::SnapshotManager>,
    ) -> Option<FastReadTxnState> {
        let tx_info = self.inner.transaction_state.with_context(conn_id, |ctx| {
            if !matches!(
                ctx.isolation,
                crate::storage::transaction::IsolationLevel::ReadCommitted
                    | crate::storage::transaction::IsolationLevel::SnapshotIsolation
            ) {
                return None;
            }
            let own_xids = if ctx.read_only {
                FastOwnXids::None
            } else if ctx.savepoints.is_empty() && ctx.released_sub_xids.is_empty() {
                if snap_mgr.counts_as_writer_of(ctx.xid, table) {
                    return None;
                }
                FastOwnXids::One(ctx.xid)
            } else {
                let mut xids = std::collections::HashSet::with_capacity(
                    1 + ctx.savepoints.len() + ctx.released_sub_xids.len(),
                );
                xids.insert(ctx.xid);
                xids.extend(ctx.savepoints.iter().map(|(_, xid)| *xid));
                xids.extend(ctx.released_sub_xids.iter().copied());
                if xids
                    .iter()
                    .any(|&xid| snap_mgr.counts_as_writer_of(xid, table))
                {
                    return None;
                }
                FastOwnXids::Many(xids)
            };
            let snapshot =
                if ctx.isolation == crate::storage::transaction::IsolationLevel::ReadCommitted {
                    None
                } else {
                    Some(ctx.snapshot.clone())
                };
            Some((ctx.isolation, snapshot, own_xids))
        });
        let Some(inner) = tx_info else {
            return Some(FastReadTxnState::Autocommit);
        };
        let (isolation, saved_snapshot, own_xids) = inner?;
        if snap_mgr.replays_changes() {
            return None;
        }
        let (snapshot, retention) =
            if isolation == crate::storage::transaction::IsolationLevel::ReadCommitted {
                let (snap, guard) = snap_mgr.fresh_retained_snapshot();
                (snap, Some(guard))
            } else {
                (
                    saved_snapshot.expect("invariant: snapshot isolation has snapshot"),
                    None,
                )
            };
        Some(FastReadTxnState::InTransaction {
            snapshot,
            _retention: retention,
            own_xids,
        })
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
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.cluster_coordinator().is_some()
            && !crate::cluster::live_coordinator::in_cluster_local_exec()
        {
            return false;
        }
        true
    }
    #[inline]
    fn fast_param_update_context_eligible(&self) -> bool {
        !self
            .inner
            .transaction_state
            .in_transaction(current_connection_id())
            && self.fast_param_insert_context_eligible()
    }
    #[inline]
    fn try_fast_write_lock(&self) -> Option<Option<LockerGuard>> {
        if !self.config_bool("concurrency.locking.enabled", true) {
            return Some(None);
        }
        LockerGuard::try_fast_intent(self.inner.lock_manager.clone(), 2).map(Some)
    }
    #[inline]
    fn runtime_cache_id(&self) -> u64 {
        self.inner.runtime_cache_id
    }
    fn resolve_fast_point_lookup_plan(&self, template: &str) -> Option<Arc<FastPointLookupPlan>> {
        let (epoch, rt_id) = (self.ddl_epoch(), self.runtime_cache_id());
        resolve_plan_cache(
            &self.inner.fast_point_lookup_cache,
            Some(&TLS_POINT_LOOKUP_PLANS),
            rt_id,
            epoch,
            template,
            || self.compile_fast_point_lookup_plan(template, epoch, rt_id),
        )
        .unwrap_or_default()
    }
    #[allow(clippy::result_unit_err)]
    pub fn resolve_prepared_fast_select_token(
        &self,
        sql: &str,
    ) -> Result<Option<(u64, Arc<dyn std::any::Any + Send + Sync>)>, ()> {
        let trimmed = sql.trim_start();
        if trimmed.len() < 16 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") {
            return Ok(None);
        }
        let (epoch, rt_id) = (self.ddl_epoch(), self.runtime_cache_id());
        let plan = resolve_plan_cache(
            &self.inner.fast_point_lookup_cache,
            Some(&TLS_POINT_LOOKUP_PLANS),
            rt_id,
            epoch,
            sql,
            || self.compile_fast_point_lookup_plan(sql, epoch, rt_id),
        )?;
        Ok(plan.map(|plan| {
            let plan_epoch = plan.ddl_epoch;
            let token: Arc<dyn std::any::Any + Send + Sync> = plan;
            (plan_epoch, token)
        }))
    }
    pub fn try_execute_prepared_fast_select_token(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        params: &[Value],
    ) -> Option<RedDBResult<(Arc<[Arc<str>]>, Vec<Vec<Value>>, bool)>> {
        if params.len() != 1 {
            return None;
        }
        if let Err(err) = self.fast_indexed_read_preflight()? {
            return Some(Err(err));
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
    #[doc(hidden)]
    pub fn try_execute_prepared_fast_get_token<'a>(
        &self,
        token: &'a (dyn std::any::Any + Send + Sync),
        param: &Value,
    ) -> Option<RedDBResult<(&'a [Arc<str>], Option<Vec<Value>>)>> {
        let plan = token.downcast_ref::<FastPointLookupPlan>()?;
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.cluster_coordinator().is_some() {
            return None;
        }
        if !plan.is_unique_index
            || plan.is_document()
            || plan.runtime_id != self.runtime_cache_id()
            || plan.ddl_epoch != self.ddl_epoch()
            || self
                .inner
                .transaction_state
                .in_transaction(current_connection_id())
            || self
                .resource_limits()
                .max_result_bytes
                .is_some_and(|n| n > 0)
            || !matches!(self.ensure_integrity_tombstones_loaded(), Ok(false))
        {
            return None;
        }
        if let Err(err) = self.fast_indexed_read_preflight()? {
            return Some(Err(err));
        }
        let mut row = None;
        let (matches, _) = self.execute_fast_point_lookup_core(
            plan,
            param,
            plan.out_col_names.len(),
            |_, _, values| row = Some(values),
        )?;
        Some(Ok((&plan.out_col_names, matches.first().and(row))))
    }
    #[doc(hidden)]
    pub fn try_visit_prepared_fast_get_token<E>(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        param: &Value,
        sql: &str,
        in_sql_tx: bool,
        mut on_row: impl FnMut(&[Arc<str>], &[&Value]) -> Result<(), E>,
    ) -> Option<Result<RedDBResult<bool>, E>> {
        use crate::telemetry::slow_query_logger::QueryKind;
        let plan = token.downcast_ref::<FastPointLookupPlan>()?;
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.cluster_coordinator().is_some() {
            return None;
        }
        if !plan.is_unique_index
            || plan.is_document()
            || plan.out_has_rid_column
            || plan.runtime_id != self.runtime_cache_id()
            || plan.ddl_epoch != self.ddl_epoch()
            || self
                .resource_limits()
                .max_result_bytes
                .is_some_and(|n| n > 0)
        {
            return None;
        }
        let conn_id = current_connection_id();
        if !matches!(self.ensure_integrity_tombstones_loaded(), Ok(false)) {
            return None;
        }
        if !self.fast_path_base_context_eligible(conn_id) {
            return None;
        }
        #[cfg(test)]
        if self.index_store_ref().mutation_hook.lock().is_some() {
            return None;
        }
        let snap_mgr = self.inner.transaction_state.snapshot_manager_ref();
        if in_sql_tx {
            if !plan.plain_columns_only || !self.inner.transaction_state.has_active_transactions() {
                return None;
            }
            let started = std::time::Instant::now();
            self.inner.node_load_telemetry.query_start();
            let outcome = if let Some(Err(err)) = fast_cancelled_err::<()>() {
                Some(Ok(Err(err)))
            } else {
                match self.prepare_fast_indexed_read_for_conn(conn_id, &plan.table, snap_mgr) {
                    Some(tx_state @ FastReadTxnState::InTransaction { .. }) => {
                        match self.execute_fast_unique_table_get_borrowed(
                            plan,
                            param,
                            snap_mgr,
                            tx_state,
                            &mut on_row,
                        ) {
                            None => None,
                            Some(Err(err)) => Some(Err(err)),
                            Some(Ok(found)) => Some(Ok(Ok(found))),
                        }
                    }
                    _ => None,
                }
            };
            let Some(result) = outcome else {
                self.inner.node_load_telemetry.query_finish();
                return None;
            };
            let failed = matches!(&result, Err(_) | Ok(Err(_)));
            let kind = if failed {
                QueryKind::Internal
            } else {
                QueryKind::Select
            };
            self.finish_query_telemetry(sql, started, kind, failed);
            return Some(result);
        }
        if self.inner.transaction_state.in_transaction(conn_id) {
            return None;
        }
        if let Some(Err(err)) = fast_cancelled_err::<()>() {
            return Some(Ok(Err(err)));
        }
        match self.execute_fast_unique_table_get_borrowed(
            plan,
            param,
            snap_mgr,
            FastReadTxnState::Autocommit,
            &mut on_row,
        )? {
            Ok(found) => Some(Ok(Ok(found))),
            Err(err) => Some(Err(err)),
        }
    }
    fn is_fast_select_table_blocked(&self, table: &str, check_masking: bool) -> bool {
        self.inner.views.read().contains_key(table)
            || self.inner.foreign_tables.is_foreign_table(table)
            || self.is_rls_enabled(table)
            || (check_masking && self.has_active_masking_for(table))
            || self.vcs_is_versioned(table).unwrap_or(true)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(table)
    }
    fn is_fast_read_blocked(&self, table: &str) -> bool {
        self.is_rls_enabled(table)
            || self.has_active_masking_for(table)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(table)
    }
    fn check_dml_write_gates(
        &self,
        table: &str,
        kind: MutationKind,
        in_tx: bool,
    ) -> RedDBResult<()> {
        if in_tx {
            self.check_transaction_write()?;
        }
        self.check_write(WriteKind::Dml)?;
        CollectionContractGate::check(self, table, kind)
    }
    fn plain_insert_contract_blocker(
        &self,
        store: &crate::storage::UnifiedStore,
        table: &str,
        contract: &crate::physical::CollectionContract,
    ) -> Option<TableLockReason> {
        if !contract.subscriptions.is_empty() {
            return Some(TableLockReason::Events);
        }
        if self.tenant_column(table).is_some()
            || crate::runtime::rls_injection::rls_is_enabled(self, table)
        {
            return Some(TableLockReason::Policy);
        }
        if self.vcs_is_versioned(table).unwrap_or(true) {
            return Some(TableLockReason::Versioned);
        }
        if contract.declared_columns.iter().any(|c| c.check.is_some()) {
            return Some(TableLockReason::Check);
        }
        if contract.table_def.as_ref().is_some_and(|td| {
            td.columns
                .iter()
                .any(|c| c.metadata.contains_key("identity_generation"))
        }) {
            return Some(TableLockReason::Identity);
        }
        (contract.declared_model != CollectionModel::TABLE
            || contract.is_ledger()
            || contract.timestamps_enabled
            || contract.default_ttl_ms.is_some()
            || self
                .collection_moderate_policy(table)
                .is_some_and(|p| p.sync_gate)
            || crate::runtime::signed_writes_kind::try_is_signed(store, table).unwrap_or(true)
            || contract
                .declared_columns
                .iter()
                .any(|c| c.generated.is_some() || c.data_type.eq_ignore_ascii_case("secret")))
        .then_some(TableLockReason::Other)
    }
    fn compile_fast_point_lookup_plan(
        &self,
        template: &str,
        ddl_epoch: u64,
        runtime_id: u64,
    ) -> Option<Result<Arc<FastPointLookupPlan>, ()>> {
        if !template.trim().get(..6)?.eq_ignore_ascii_case("SELECT") {
            return None;
        }
        let QueryExpr::Table(tq) = reddb_rql::modes::parse_multi(template).ok()? else {
            return None;
        };
        if has_common_unsupported_select_clauses(&tq)
            || !tq.order_by.is_empty()
            || tq.offset.is_some()
            || matches!(tq.limit, Some(0))
            || self.is_fast_select_table_blocked(&tq.table, true)
        {
            return None;
        }
        let table_name = tq.table.as_str();
        let table_alias = tq.alias.as_deref();
        let matches_table = |qualifier: &str| -> bool {
            qualifier.is_empty() || qualifier == table_name || table_alias == Some(qualifier)
        };
        let (filter_qualifier, filter_raw_col, param_idx) =
            extract_eq_col_param(tq.where_expr.as_ref()?)?;
        if param_idx != 0 {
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
        let Some(manager) = self.inner.db.snapshot().store().get_collection(&tq.table) else {
            return Some(Err(()));
        };
        let idx_store = self.index_store_ref();
        let has_explicit_retention = contract.retention_column.is_some();
        let (
            filter_col,
            is_unique_index,
            source,
            filter_col_type,
            out_columns,
            out_col_names,
            out_schema,
            out_has_rid_column,
        ) = if contract.declared_model == CollectionModel::Document {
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
            let filter_col_name = if filter_raw_col.is_empty() {
                return None;
            } else if matches_table(filter_qualifier) {
                if filter_raw_col.starts_with('_') {
                    return None;
                }
                filter_raw_col.to_string()
            } else if filter_qualifier.starts_with('_') {
                return None;
            } else {
                format!("{filter_qualifier}.{filter_raw_col}")
            };
            let mut root_names = Vec::new();
            let filter_field = classify_fast_doc_field(
                &filter_field_ref,
                table_name,
                table_alias,
                &mut root_names,
                false,
            )?;
            let mut out_columns = Vec::with_capacity(projections.len());
            let mut out_fields = Vec::with_capacity(projections.len());
            for proj in &projections {
                let (field_ref, label) = match proj {
                    Projection::Column(col) | Projection::Alias(col, _)
                        if !col.starts_with("LIT:") && !col.starts_with('_') =>
                    {
                        let label = match proj {
                            Projection::Alias(_, alias) => alias.clone(),
                            _ => col.clone(),
                        };
                        (
                            FieldRef::TableColumn {
                                table: String::new(),
                                column: col.clone(),
                            },
                            label,
                        )
                    }
                    Projection::Field(field_ref @ FieldRef::TableColumn { column, .. }, alias)
                        if !column.starts_with('_') =>
                    {
                        (
                            field_ref.clone(),
                            alias.clone().unwrap_or_else(|| {
                                reddb_engine::query::labels::projection_name(proj)
                            }),
                        )
                    }
                    _ => return None,
                };
                out_fields.push(classify_fast_doc_field(
                    &field_ref,
                    table_name,
                    table_alias,
                    &mut root_names,
                    true,
                )?);
                out_columns.push(label);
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
            (
                filter_col_name.clone(),
                false,
                FastPointLookupSource::Document {
                    filter_col_name,
                    root_names,
                    filter_field,
                    out_fields,
                },
                None,
                out_columns,
                out_col_names,
                out_schema,
                out_has_rid_column,
            )
        } else {
            if contract.declared_model != CollectionModel::TABLE
                || contract.declared_columns.is_empty()
                || contract.declared_columns.iter().any(|c| {
                    c.data_type.eq_ignore_ascii_case("secret")
                        || c.masking.is_some()
                        || c.generated.as_ref().is_some_and(|expr| expr.is_virtual())
                })
                || !matches_table(filter_qualifier)
                || filter_raw_col.contains('.')
                || filter_raw_col.starts_with('_')
            {
                return None;
            }
            let filter_col = filter_raw_col.to_string();
            let row_schema = declared_or_manager_schema(&manager, &contract);
            let filter_col_idx = row_schema.iter().position(|c| c == &filter_col)?;
            let filter_col_type = resolve_declared_col_type(&contract, &filter_col);
            let schema_epoch = manager.column_schema_epoch();
            let is_unique_column = contract.table_def.as_ref().is_some_and(|td| {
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
            let (
                out_columns,
                out_col_indices,
                out_schema,
                out_has_rid_column,
                user_col_count,
                projects_all,
            ) = compile_fast_table_projections(&projections, &row_schema, matches_table)?;
            let out_col_names: Arc<[Arc<str>]> = out_columns[..user_col_count]
                .iter()
                .map(|c| Arc::from(c.as_str()))
                .collect::<Vec<_>>()
                .into();
            let mut projected_columns = Vec::new();
            if !projects_all && !row_schema.iter().any(|c| c.eq_ignore_ascii_case("body")) {
                let mut needed = std::collections::BTreeSet::new();
                needed.insert(row_schema[filter_col_idx].clone());
                for &out_col in &out_col_indices {
                    if let FastTableOutColumn::RowCol(ci) = out_col {
                        needed.insert(row_schema[ci].clone());
                    }
                }
                needed.insert("tenant_id".to_string());
                needed.insert("tenant".to_string());
                if row_schema.iter().any(|col| !needed.contains(col)) {
                    projected_columns = needed.into_iter().collect();
                }
            }
            (
                filter_col,
                is_unique_column,
                FastPointLookupSource::Table {
                    filter_col_idx,
                    out_col_indices,
                    expected_row_schema: row_schema,
                    projected_columns,
                    projects_all,
                    schema_epoch,
                },
                filter_col_type,
                out_columns,
                out_col_names,
                out_schema,
                out_has_rid_column,
            )
        };
        let idx = idx_store.find_hash_index_for_column(&tq.table, &filter_col)?;
        let hash_index_name: Arc<str> = Arc::from(idx.hash_lookup_name().as_ref());
        let hash_index_gen = idx_store.hash.topology_generation();
        let Some(hash_index) = idx_store.hash.index_handle(&tq.table, &hash_index_name) else {
            return Some(Err(()));
        };
        let (collection_mutation, unscoped_mutation) =
            idx_store.collection_mutation_handles(&tq.table);
        let plain_columns_only = !tq.select_items.is_empty()
            && tq.select_items.iter().all(|item| {
                matches!(
                    item,
                    SelectItem::Expr {
                        expr: Expr::Column { .. },
                        alias: None,
                        ..
                    }
                )
            });
        Some(Ok(Arc::new(FastPointLookupPlan {
            runtime_id,
            ddl_epoch,
            table: tq.table,
            hash_index_name,
            is_unique_index: idx.unique || is_unique_index,
            plain_columns_only,
            source,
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
        Some(Ok(fast_select_result(
            query,
            "runtime-table",
            plan.out_columns.clone(),
            records,
            scanned,
        )))
    }
    fn execute_fast_point_lookup_core<T, F>(
        &self,
        plan: &FastPointLookupPlan,
        raw_param: &Value,
        values_capacity: usize,
        mut build_row: F,
    ) -> Option<(Vec<T>, u64)>
    where
        F: FnMut(&UnifiedEntity, &crate::storage::RowData, Vec<Value>) -> T,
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
            if manager.column_schema_epoch() != *schema_epoch
                && !table_schema_matches(manager, expected_row_schema)
            {
                return None;
            }
        }
        let snap_mgr = self.snapshot_manager();
        let tx_state = self.prepare_fast_indexed_read(&plan.table, &snap_mgr)?;
        let row_limit = plan.limit.unwrap_or(usize::MAX);
        let mut project_entity = |entity: &UnifiedEntity| -> Result<Option<T>, ()> {
            let Some(visible) = tx_state.entity_visible(&snap_mgr, entity) else {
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
                    let filter_val =
                        row_col_val(row, expected_row_schema, *filter_col_idx).ok_or(())?;
                    if !crate::runtime::join_filter::compare_runtime_values(
                        filter_val,
                        coerced.as_ref(),
                        CompareOp::Eq,
                    ) {
                        return Ok(None);
                    }
                    let values = project_fast_table_values(
                        entity,
                        row,
                        expected_row_schema,
                        out_col_indices,
                        *projects_all,
                        values_capacity,
                    )
                    .ok_or(())?;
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
                    crate::bail_if!(
                        reddb_types::document_body_codec::resolve_field_offsets_last_wins(
                            body,
                            None,
                            &root_strs[..root_len],
                            &mut offsets[..root_len],
                        )
                        .is_err(),
                        ()
                    );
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
        let projected_refs: Vec<&str> = match &plan.source {
            FastPointLookupSource::Table {
                projected_columns, ..
            } if !projected_columns.is_empty() => {
                projected_columns.iter().map(String::as_str).collect()
            }
            _ => Vec::new(),
        };
        let projected_opt = (!projected_refs.is_empty()).then_some(projected_refs.as_slice());
        #[cfg(all(test, feature = "server", not(target_family = "wasm")))]
        let sim_hook_active = self.inner.fast_lookup_sim_hook.lock().is_some();
        #[cfg(not(all(test, feature = "server", not(target_family = "wasm"))))]
        let sim_hook_active = false;
        let max_attempts = if plan.is_unique_index { 4usize } else { 1usize };
        let mut records: Vec<T> = Vec::new();
        let mut scanned = 0u64;
        let use_cached_hash = idx_store.hash.topology_generation() == plan.hash_index_gen;
        let cur_gen = || {
            plan.collection_mutation
                .generation()
                .wrapping_add(plan.unscoped_mutation.generation())
        };
        for attempt in 0..max_attempts {
            if !plan.is_unique_index && plan.collection_mutation.has_pending_inserts() {
                return None;
            }
            let gen_before = if !plan.is_unique_index || attempt > 0 {
                cur_gen()
            } else {
                0
            };
            let mut stack_ids = [EntityId::new(0); 4];
            let mut stack_len = 0usize;
            let mut spill_ids: Option<Vec<EntityId>> = None;
            let mut owned_candidates: Option<HashCandidates> = None;
            let capture = |slice: &[EntityId]| {
                if slice.len() <= stack_ids.len() {
                    stack_ids[..slice.len()].copy_from_slice(slice);
                    stack_len = slice.len();
                } else {
                    spill_ids = Some(slice.to_vec());
                }
            };
            let resident_ok = if use_cached_hash {
                plan.hash_index
                    .lookup_resident_with(key.as_bytes(), capture)
            } else {
                idx_store
                    .hash
                    .lookup_resident_with(
                        &plan.table,
                        &plan.hash_index_name,
                        key.as_bytes(),
                        capture,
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
                if use_cached_hash && !sim_hook_active {
                    let direct = plan
                        .hash_index
                        .try_lookup_paged_entities_direct(
                            self,
                            manager.as_ref(),
                            key.as_bytes(),
                            projected_opt,
                            if plan.is_unique_index { 1 } else { row_limit },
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
                let candidates: &[EntityId] = if let Some(owned) = owned_candidates.as_deref() {
                    owned
                } else if let Some(v) = spill_ids.as_deref() {
                    v
                } else {
                    &stack_ids[..stack_len]
                };
                records.reserve(candidates.len().min(row_limit).min(4));
                if !sim_hook_active
                    && !candidates.is_empty()
                    && (candidates.len() >= 2 || !projected_refs.is_empty())
                {
                    let mut visit_fallback = false;
                    if manager
                        .try_visit_ids_projected(
                            candidates,
                            usize::MAX,
                            &projected_refs,
                            |_pos, entity_opt| {
                                if records.len() >= row_limit {
                                    return Ok(false);
                                }
                                let Some(entity) = entity_opt else {
                                    return Ok(true);
                                };
                                scanned += 1;
                                match project_entity(&entity) {
                                    Ok(Some(rec)) => {
                                        records.push(rec);
                                        Ok(!(plan.is_unique_index || records.len() >= row_limit))
                                    }
                                    Ok(None) => Ok(true),
                                    Err(()) => {
                                        visit_fallback = true;
                                        Ok(false)
                                    }
                                }
                            },
                        )
                        .is_err()
                        || visit_fallback
                    {
                        fallback = true;
                    }
                } else {
                    #[cfg(all(test, feature = "server", not(target_family = "wasm")))]
                    let stale_has_backing_before_loop = manager.has_backing();
                    for &id in candidates {
                        if records.len() >= row_limit {
                            break;
                        }
                        #[cfg(all(test, feature = "server", not(target_family = "wasm")))]
                        let _ = self.fast_lookup_sim_arrive(Point::CandidateReady);
                        let outcome = if let Some(outcome) = manager.get_with(id, |entity| {
                            scanned += 1;
                            project_entity(entity)
                        }) {
                            outcome
                        } else {
                            #[cfg(all(test, feature = "server", not(target_family = "wasm")))]
                            {
                                let _ = self.fast_lookup_sim_arrive(Point::ResidentMiss);
                                let retry_decision =
                                    self.fast_lookup_sim_arrive(Point::BeforeBackingRetry);
                                if retry_decision == Decision::StopBeforeNextStage
                                    && !stale_has_backing_before_loop
                                {
                                    continue;
                                }
                            }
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
            }
            if fallback {
                return None;
            }
            if plan.is_unique_index && !records.is_empty() && !snap_mgr.replays_changes() {
                break;
            }
            let gen_after = cur_gen();
            let snapshot_clean = tx_state.is_clean_after_read(&snap_mgr, &plan.table);
            let clean_read = snapshot_clean
                && !plan.collection_mutation.has_pending_inserts()
                && !plan.collection_mutation.is_active()
                && !plan.unscoped_mutation.is_active()
                && gen_after == gen_before;
            if clean_read {
                break;
            }
            if plan.is_unique_index && attempt + 1 < max_attempts && snapshot_clean {
                std::thread::yield_now();
                continue;
            }
            return None;
        }
        #[cfg(test)]
        {
            FAST_POINT_LOOKUP_HITS.with(|c| c.set(c.get() + 1));
            let reads = &self.inner.short_ways.reads;
            reads.fetch_add(1, Ordering::Relaxed);
            if plan.is_document() {
                FAST_POINT_LOOKUP_DOC_HITS.with(|c| c.set(c.get() + 1));
            }
        }
        Some((records, scanned))
    }
    fn execute_fast_unique_table_get_borrowed<E>(
        &self,
        plan: &FastPointLookupPlan,
        raw_param: &Value,
        snap_mgr: &Arc<crate::storage::transaction::snapshot::SnapshotManager>,
        tx_state: FastReadTxnState,
        on_row: &mut impl FnMut(&[Arc<str>], &[&Value]) -> Result<(), E>,
    ) -> Option<Result<bool, E>> {
        let FastPointLookupSource::Table {
            filter_col_idx,
            out_col_indices,
            expected_row_schema,
            projected_columns,
            projects_all,
            schema_epoch,
        } = &plan.source
        else {
            return None;
        };
        if out_col_indices.len() > 16
            || self.is_rls_enabled(&plan.table)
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
        let key = encode_stack_hash_key(coerced.as_ref())?;
        let manager = &plan.manager;
        if manager.column_schema_epoch() != *schema_epoch
            && !table_schema_matches(manager, expected_row_schema)
        {
            return None;
        }
        let width = out_col_indices.len();
        let mut visit_entity = |entity: &UnifiedEntity| -> Result<Option<bool>, E> {
            let Some(visible) = tx_state.entity_visible(snap_mgr, entity) else {
                return Ok(None);
            };
            if !visible {
                return Ok(Some(false));
            }
            let Some(row) = entity.data.as_row() else {
                return Ok(None);
            };
            let Some(filter_val) = row_col_val(row, expected_row_schema, *filter_col_idx) else {
                return Ok(None);
            };
            if !crate::runtime::join_filter::compare_runtime_values(
                filter_val,
                coerced.as_ref(),
                CompareOp::Eq,
            ) {
                return Ok(Some(false));
            }
            if *projects_all && row_has_extra_named_fields(row, expected_row_schema) {
                return Ok(None);
            }
            let mut refs = [&Value::Null; 16];
            for (slot, &out_col) in refs.iter_mut().zip(out_col_indices.iter()) {
                let FastTableOutColumn::RowCol(ci) = out_col else {
                    return Ok(None);
                };
                let Some(val) = row_col_val(row, expected_row_schema, ci) else {
                    return Ok(None);
                };
                *slot = val;
            }
            on_row(&plan.out_col_names, &refs[..width])?;
            Ok(Some(true))
        };
        #[cfg(all(test, feature = "server", not(target_family = "wasm")))]
        let sim_hook_active = self.inner.fast_lookup_sim_hook.lock().is_some();
        #[cfg(not(all(test, feature = "server", not(target_family = "wasm"))))]
        let sim_hook_active = false;
        let use_cached_hash = idx_store.hash.topology_generation() == plan.hash_index_gen;
        let cur_gen = || {
            plan.collection_mutation
                .generation()
                .wrapping_add(plan.unscoped_mutation.generation())
        };
        let mut matched = false;
        for attempt in 0..4usize {
            let gen_before = cur_gen();
            let mut stack_ids = [EntityId::new(0); 4];
            let mut stack_len = 0usize;
            let mut spill_ids: Option<Vec<EntityId>> = None;
            let mut owned_candidates: Option<HashCandidates> = None;
            let capture = |slice: &[EntityId]| {
                if slice.len() <= stack_ids.len() {
                    stack_ids[..slice.len()].copy_from_slice(slice);
                    stack_len = slice.len();
                } else {
                    spill_ids = Some(slice.to_vec());
                }
            };
            let resident_ok = if use_cached_hash {
                plan.hash_index
                    .lookup_resident_with(key.as_bytes(), capture)
            } else {
                idx_store
                    .hash
                    .lookup_resident_with(
                        &plan.table,
                        &plan.hash_index_name,
                        key.as_bytes(),
                        capture,
                    )
                    .ok()?
            };
            matched = false;
            let mut fallback = false;
            let mut callback_err: Option<E> = None;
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
                if use_cached_hash && !sim_hook_active {
                    let mut projected_stack = [""; 16];
                    let projected_owned: Vec<&str>;
                    let projected_opt = if projected_columns.is_empty() {
                        None
                    } else if projected_columns.len() <= projected_stack.len() {
                        for (dst, src) in projected_stack.iter_mut().zip(projected_columns.iter()) {
                            *dst = src.as_str();
                        }
                        Some(&projected_stack[..projected_columns.len()])
                    } else {
                        projected_owned = projected_columns.iter().map(String::as_str).collect();
                        Some(projected_owned.as_slice())
                    };
                    let direct = plan
                        .hash_index
                        .try_lookup_paged_entities_direct(
                            self,
                            manager.as_ref(),
                            key.as_bytes(),
                            projected_opt,
                            1,
                            |entity| {
                                if matched {
                                    return false;
                                }
                                match visit_entity(entity) {
                                    Ok(Some(true)) => {
                                        matched = true;
                                        false
                                    }
                                    Ok(Some(false)) => true,
                                    Ok(None) => {
                                        fallback = true;
                                        false
                                    }
                                    Err(err) => {
                                        callback_err = Some(err);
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
            if let Some(err) = callback_err {
                return Some(Err(err));
            }
            if !handled_direct_paged {
                let candidates: &[EntityId] = if let Some(owned) = owned_candidates.as_deref() {
                    owned
                } else if let Some(v) = spill_ids.as_deref() {
                    v
                } else {
                    &stack_ids[..stack_len]
                };
                if !sim_hook_active
                    && candidates.len() == 1
                    && manager.backing_read_bytes_max_atomic() == usize::MAX
                {
                    let id = candidates[0];
                    let resident_outcome = manager.get_with(id, |entity| {
                        let needs_schema = matches!(
                            &entity.data,
                            EntityData::Row(row) if row.named.is_none() && row.schema.is_none()
                        );
                        if needs_schema {
                            return Ok(None);
                        }
                        visit_entity(entity)
                    });
                    if let Some(outcome) = resident_outcome {
                        match outcome {
                            Ok(Some(true)) => matched = true,
                            Ok(Some(false)) => {}
                            Ok(None) => fallback = true,
                            Err(err) => callback_err = Some(err),
                        }
                    } else {
                        let mut projected_stack = [""; 16];
                        let projected_owned: Vec<&str>;
                        let projected_slice: &[&str] = if projected_columns.is_empty() {
                            &[]
                        } else if projected_columns.len() <= projected_stack.len() {
                            for (dst, src) in
                                projected_stack.iter_mut().zip(projected_columns.iter())
                            {
                                *dst = src.as_str();
                            }
                            &projected_stack[..projected_columns.len()]
                        } else {
                            projected_owned =
                                projected_columns.iter().map(String::as_str).collect();
                            projected_owned.as_slice()
                        };
                        let mut visit_fallback = false;
                        if manager
                            .try_visit_ids_projected(
                                candidates,
                                usize::MAX,
                                projected_slice,
                                |_pos, entity_opt| {
                                    if matched {
                                        return Ok(false);
                                    }
                                    let Some(entity) = entity_opt else {
                                        return Ok(true);
                                    };
                                    match visit_entity(&entity) {
                                        Ok(Some(true)) => {
                                            matched = true;
                                            Ok(false)
                                        }
                                        Ok(Some(false)) => Ok(true),
                                        Ok(None) => {
                                            visit_fallback = true;
                                            Ok(false)
                                        }
                                        Err(err) => {
                                            callback_err = Some(err);
                                            Ok(false)
                                        }
                                    }
                                },
                            )
                            .is_err()
                            || visit_fallback
                        {
                            fallback = true;
                        }
                    }
                } else if !sim_hook_active && candidates.len() >= 2 {
                    let mut projected_stack = [""; 16];
                    let projected_owned: Vec<&str>;
                    let projected_slice: &[&str] = if projected_columns.is_empty() {
                        &[]
                    } else if projected_columns.len() <= projected_stack.len() {
                        for (dst, src) in projected_stack.iter_mut().zip(projected_columns.iter()) {
                            *dst = src.as_str();
                        }
                        &projected_stack[..projected_columns.len()]
                    } else {
                        projected_owned = projected_columns.iter().map(String::as_str).collect();
                        projected_owned.as_slice()
                    };
                    let mut visit_fallback = false;
                    if manager
                        .try_visit_ids_projected(
                            candidates,
                            usize::MAX,
                            projected_slice,
                            |_pos, entity_opt| {
                                if matched {
                                    return Ok(false);
                                }
                                let Some(entity) = entity_opt else {
                                    return Ok(true);
                                };
                                match visit_entity(&entity) {
                                    Ok(Some(true)) => {
                                        matched = true;
                                        Ok(false)
                                    }
                                    Ok(Some(false)) => Ok(true),
                                    Ok(None) => {
                                        visit_fallback = true;
                                        Ok(false)
                                    }
                                    Err(err) => {
                                        callback_err = Some(err);
                                        Ok(false)
                                    }
                                }
                            },
                        )
                        .is_err()
                        || visit_fallback
                    {
                        fallback = true;
                    }
                } else if !candidates.is_empty() {
                    for &id in candidates {
                        let outcome = if let Some(res) =
                            manager.get_with(id, |entity| visit_entity(entity))
                        {
                            res
                        } else {
                            match manager.try_get(id, usize::MAX) {
                                Ok(Some(entity)) => visit_entity(&entity),
                                Ok(None) => continue,
                                Err(_) => Ok(None),
                            }
                        };
                        match outcome {
                            Ok(Some(true)) => {
                                matched = true;
                                break;
                            }
                            Ok(Some(false)) => {}
                            Ok(None) => {
                                fallback = true;
                                break;
                            }
                            Err(err) => {
                                callback_err = Some(err);
                                break;
                            }
                        }
                    }
                }
            }
            if let Some(err) = callback_err {
                return Some(Err(err));
            }
            if fallback {
                return None;
            }
            if matched && !snap_mgr.replays_changes() {
                break;
            }
            let gen_after = cur_gen();
            let snapshot_clean = tx_state.is_clean_after_read(snap_mgr, &plan.table);
            let clean_read = snapshot_clean
                && !plan.collection_mutation.has_pending_inserts()
                && !plan.collection_mutation.is_active()
                && !plan.unscoped_mutation.is_active()
                && gen_after == gen_before;
            if clean_read {
                break;
            }
            if attempt + 1 < 4 && snapshot_clean {
                std::thread::yield_now();
                continue;
            }
            return None;
        }
        #[cfg(test)]
        {
            FAST_POINT_LOOKUP_HITS.with(|c| c.set(c.get() + 1));
            self.inner.short_ways.reads.fetch_add(1, Ordering::Relaxed);
        }
        Some(Ok(matched))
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
        if self.is_fast_read_blocked(&plan.table) {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table) {
            return None;
        }
        match plan.filter_col_type {
            Some(DataType::Integer | DataType::BigInt) | None => {}
            Some(DataType::UnsignedInteger) if sorted_ints[0] >= 0 => {}
            _ => return None,
        }
        let manager = self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection(&plan.table)?;
        if manager.has_backing() || !table_schema_matches(&manager, expected_row_schema) {
            return None;
        }
        let snap_mgr = self.snapshot_manager();
        let tx_state = self.prepare_fast_indexed_read(&plan.table, &snap_mgr)?;
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);
        let encoded_keys: Vec<[u8; 8]> = sorted_ints.iter().map(|n| n.to_le_bytes()).collect();
        let mut candidates: Vec<EntityId> = Vec::with_capacity(sorted_ints.len());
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
        let mut records: Vec<UnifiedRecord> = Vec::with_capacity(candidates.len().min(row_limit));
        let mut seen_logical: Vec<EntityId> = Vec::with_capacity(candidates.len().min(row_limit));
        let mut fallback = false;
        let mut scanned = 0u64;
        manager.for_each_id(&candidates, |_, entity| {
            if fallback || records.len() >= row_limit {
                return;
            }
            scanned += 1;
            let Some(visible) = tx_state.entity_visible(&snap_mgr, entity) else {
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
            let Some(values) = project_fast_table_values(
                entity,
                row,
                expected_row_schema,
                out_col_indices,
                *projects_all,
                plan.out_schema.len(),
            ) else {
                fallback = true;
                return;
            };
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
            && (!tx_state.is_clean_after_read(&snap_mgr, &plan.table)
                || idx_store.indexed_mutation_active_for(&plan.table)
                || idx_store.has_pending_insert_publications(&plan.table))
        {
            return None;
        }
        if snap_mgr.replays_changes()
            || idx_store.indexed_mutation_generation_for(&plan.table) != gen_before
        {
            return None;
        }
        Some(Ok(fast_select_result(
            query,
            "runtime-table",
            plan.out_columns.clone(),
            records,
            scanned,
        )))
    }
    fn resolve_fast_range_limit_plan(&self, template: &str) -> Option<Arc<FastRangeLimitPlan>> {
        resolve_plan_cache(
            &self.inner.fast_range_limit_cache,
            None,
            self.runtime_cache_id(),
            self.ddl_epoch(),
            template,
            || self.compile_fast_range_limit_plan(template),
        )
        .unwrap_or_default()
    }
    fn compile_fast_range_limit_plan(
        &self,
        template: &str,
    ) -> Option<Result<Arc<FastRangeLimitPlan>, ()>> {
        let trimmed = template.trim();
        if !trimmed.get(..6)?.eq_ignore_ascii_case("SELECT") {
            return None;
        }
        let QueryExpr::Table(tq) = reddb_rql::modes::parse_multi(template).ok()? else {
            return None;
        };
        if has_common_unsupported_select_clauses(&tq) {
            return None;
        }
        let limit = usize::try_from(tq.limit?).ok()?;
        let offset = usize::try_from(tq.offset.unwrap_or(0)).ok()?;
        if limit == 0
            || offset.saturating_add(limit) > FAST_RANGE_LIMIT_MAX_WINDOW
            || self.is_fast_select_table_blocked(&tq.table, false)
        {
            return None;
        }
        let table_name = tq.table.as_str();
        let table_alias = tq.alias.as_deref();
        let matches_table = |qualifier: &str| -> bool {
            qualifier.is_empty() || qualifier == table_name || table_alias == Some(qualifier)
        };
        let is_plain_col =
            |t: &str, c: &str| matches_table(t) && !c.contains('.') && !c.starts_with('_');
        let extract_col = |expr: &Expr| -> Option<String> {
            match expr {
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                } if is_plain_col(table, column) => Some(column.clone()),
                _ => None,
            }
        };
        let extract_eq_param = |expr: &Expr| -> Option<(String, usize)> {
            let (t, c, idx) = extract_eq_col_param(expr)?;
            (idx < 3 && is_plain_col(t, c)).then(|| (c.to_string(), idx))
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
        fn order_col<'a>(
            o: &'a reddb_rql::ast::OrderByClause,
            is_plain: &impl Fn(&str, &str) -> bool,
        ) -> Option<&'a str> {
            if o.expr.is_some() {
                return None;
            }
            match &o.field {
                FieldRef::TableColumn { table, column } if is_plain(table, column) => {
                    Some(column.as_str())
                }
                _ => None,
            }
        }
        let (descending, tie_break_col) = match tq.order_by.as_slice() {
            [] => (false, None),
            [primary] if order_col(primary, &is_plain_col) == Some(range_col.as_str()) => {
                (!primary.ascending, None)
            }
            [primary, secondary]
                if order_col(primary, &is_plain_col) == Some(range_col.as_str()) =>
            {
                (
                    !primary.ascending,
                    Some((
                        order_col(secondary, &is_plain_col)?.to_string(),
                        secondary.ascending,
                    )),
                )
            }
            _ => return None,
        };
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&tq.table)?;
        if contract.declared_model != CollectionModel::TABLE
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
        let row_schema = declared_or_manager_schema(&manager, &contract);
        let eq_col_idx = row_schema.iter().position(|c| c == &eq_col)?;
        let range_col_idx = row_schema.iter().position(|c| c == &range_col)?;
        let tie_break = match tie_break_col {
            Some((col, asc)) => Some((row_schema.iter().position(|c| c == &col)?, asc)),
            None => None,
        };
        let eq_col_type = resolve_declared_col_type(&contract, &eq_col);
        let range_col_type = resolve_declared_col_type(&contract, &range_col);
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
        let (out_columns, out_col_indices, out_schema, out_has_rid_column, _, projects_all) =
            compile_fast_table_projections(&projections, &row_schema, matches_table)?;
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
        if self.is_fast_read_blocked(&plan.table) {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table) {
            return None;
        }
        let eq_val = coerce_range_param(&params[plan.eq_param_idx], plan.eq_col_type)?;
        let lo_val = coerce_range_param(&params[plan.lo_param_idx], plan.range_col_type)?;
        let hi_val = coerce_range_param(&params[plan.hi_param_idx], plan.range_col_type)?;
        let manager = self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection(&plan.table)?;
        if manager.has_backing() || !table_schema_matches(&manager, &plan.expected_row_schema) {
            return None;
        }
        let snap_mgr = self.snapshot_manager();
        let tx_state = self.prepare_fast_indexed_read(&plan.table, &snap_mgr)?;
        let is_quiet = || {
            tx_state.is_clean_after_read(&snap_mgr, &plan.table)
                && !idx_store.indexed_mutation_active_for(&plan.table)
                && !idx_store.has_pending_insert_publications(&plan.table)
        };
        if !is_quiet() {
            return None;
        }
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);
        if compare_values_ordering(lo_val.as_ref(), hi_val.as_ref()) == std::cmp::Ordering::Greater
        {
            return Some(Ok(fast_select_result(
                query,
                "runtime-table",
                plan.out_columns.clone(),
                Vec::new(),
                0,
            )));
        }
        let need = plan.offset.saturating_add(plan.limit);
        let mut scanned = 0u64;
        let mut fallback = false;
        let eval_range_entity = |entity: &UnifiedEntity| -> Result<
            Option<(Value, Option<Value>, EntityId, EntityId)>,
            (),
        > {
            let Some(visible) = tx_state.entity_visible(&snap_mgr, entity) else {
                return Err(());
            };
            if !visible
                || !self
                    .inner
                    .db
                    .snapshot()
                    .entity_visible_at_read(&plan.table, entity)
            {
                return Ok(None);
            }
            let row = entity.data.as_row().ok_or(())?;
            let eq_field = row_col_val(row, &plan.expected_row_schema, plan.eq_col_idx).ok_or(())?;
            if !crate::runtime::join_filter::compare_runtime_values(
                eq_field,
                eq_val.as_ref(),
                CompareOp::Eq,
            ) {
                return Ok(None);
            }
            let rv = row_col_val(row, &plan.expected_row_schema, plan.range_col_idx).ok_or(())?;
            if rv.is_null()
                || compare_values_ordering(rv, lo_val.as_ref()) == std::cmp::Ordering::Less
                || compare_values_ordering(rv, hi_val.as_ref()) == std::cmp::Ordering::Greater
            {
                return Ok(None);
            }
            let tie = match plan.tie_break {
                Some((ci, _)) => {
                    let tv = row_col_val(row, &plan.expected_row_schema, ci).ok_or(())?;
                    crate::bail_if!(tv.is_null(), ());
                    Some(tv.clone())
                }
                None => None,
            };
            Ok(Some((rv.clone(), tie, entity.logical_id(), entity.id)))
        };
        let cmp_winners = |desc: bool, tie_asc: bool| {
            move |a: &(Value, Option<Value>, EntityId), b: &(Value, Option<Value>, EntityId)| {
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
            }
        };
        let winners: Vec<(Value, Option<Value>, EntityId)> = match &plan.access {
            RangeAccessPlan::CompositeBTree {
                columns,
                descending,
            } => {
                let eq_key = crate::runtime::index_store::value_to_sorted_key(eq_val.as_ref())?;
                let lo_key = crate::runtime::index_store::value_to_sorted_key(lo_val.as_ref())?;
                let hi_key = crate::runtime::index_store::value_to_sorted_key(hi_val.as_ref())?;
                let prefix = [eq_key];
                let mut winners = Vec::with_capacity(need.min(64) + 8);
                let mut seen_logical = Vec::with_capacity(need.min(64) + 8);
                let mut boundary_val: Option<Value> = None;
                let mut skip = 0usize;
                let mut batch = [EntityId::new(0); 64];
                let mut batch_hits = Vec::with_capacity(64);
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
                        match eval_range_entity(entity) {
                            Ok(Some((rv, tie, logical, eid))) => {
                                batch_hits.push((pos, rv, tie, logical, eid));
                            }
                            Ok(None) => {}
                            Err(()) => fallback = true,
                        }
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
                        winners.sort_by(cmp_winners(*descending, tie_asc));
                    }
                }
                winners
            }
            RangeAccessPlan::EqHashTopK {
                hash_index_name,
                descending,
            } => {
                let eq_hash_key = encode_stack_hash_key(eq_val.as_ref())?;
                let mut candidates = Vec::new();
                idx_store
                    .hash
                    .lookup_resident_with(
                        &plan.table,
                        hash_index_name,
                        eq_hash_key.as_bytes(),
                        |slice| candidates.extend_from_slice(slice),
                    )
                    .ok()??;
                let mut matched = Vec::with_capacity(candidates.len().min(need * 2));
                let mut seen_logical = Vec::with_capacity(candidates.len().min(need * 2));
                manager.for_each_id(&candidates, |_, entity| {
                    if fallback {
                        return;
                    }
                    scanned += 1;
                    match eval_range_entity(entity) {
                        Ok(Some((rv, tie, logical, eid))) => {
                            if !seen_logical.contains(&logical) {
                                seen_logical.push(logical);
                                matched.push((rv, tie, eid));
                            }
                        }
                        Ok(None) => {}
                        Err(()) => fallback = true,
                    }
                });
                if fallback {
                    return None;
                }
                let cmp = cmp_winners(*descending, plan.tie_break.is_none_or(|(_, asc)| asc));
                if matched.len() > need {
                    matched.select_nth_unstable_by(need, &cmp);
                    matched.truncate(need);
                }
                matched.sort_by(cmp);
                matched
            }
        };
        let start = plan.offset.min(winners.len());
        let end = need.min(winners.len());
        let chosen_ids: Vec<EntityId> = winners[start..end].iter().map(|(_, _, id)| *id).collect();
        let mut materialized: Vec<(usize, UnifiedRecord)> = Vec::with_capacity(chosen_ids.len());
        manager.for_each_id(&chosen_ids, |pos, entity| {
            if fallback {
                return;
            }
            let Some(row) = entity.data.as_row() else {
                fallback = true;
                return;
            };
            let Some(values) = project_fast_table_values(
                entity,
                row,
                &plan.expected_row_schema,
                &plan.out_col_indices,
                plan.projects_all,
                plan.out_schema.len(),
            ) else {
                fallback = true;
                return;
            };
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
        if fallback
            || materialized.len() != chosen_ids.len()
            || manager.has_backing()
            || !is_quiet()
            || idx_store.indexed_mutation_generation_for(&plan.table) != gen_before
        {
            return None;
        }
        materialized.sort_unstable_by_key(|(pos, _)| *pos);
        let records = materialized.into_iter().map(|(_, rec)| rec).collect();
        Some(Ok(fast_select_result(
            query,
            "runtime-table",
            plan.out_columns.clone(),
            records,
            scanned,
        )))
    }
    pub(crate) fn try_fast_entity_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let (head, table_name, entity_id) = parse_entity_lookup(query)?;
        if !selects_all_columns(head) || !self.entity_lookup_needs_no_check(table_name) {
            return None;
        }
        let store = self.inner.db.snapshot().store();
        let entity = store
            .get(table_name, EntityId::new(entity_id))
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
        let records: Vec<UnifiedRecord> = entity
            .and_then(runtime_table_record_from_entity)
            .into_iter()
            .collect();
        Some(Ok(fast_select_result(
            query,
            "fast-entity-lookup",
            Vec::new(),
            records,
            count,
        )))
    }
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
    #[inline]
    fn fast_update_preflight(&self, query: &str) -> Option<RedDBResult<()>> {
        let trimmed = query.trim_start();
        if trimmed.len() < 16
            || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"UPDATE")
            || !self.fast_param_update_context_eligible()
        {
            return None;
        }
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
        }
        Some(Ok(()))
    }
    pub(crate) fn try_fast_param_update(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.is_empty() {
            return None;
        }
        if let Err(err) = self.fast_update_preflight(query)? {
            return Some(Err(err));
        }
        let plan = self.resolve_fast_param_update_plan(query)?;
        if params.len() != plan.expected_param_count {
            return None;
        }
        self.execute_fast_param_update_plan(query, &plan, params)
    }
    pub(crate) fn try_fast_literal_point_update(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if let Err(err) = self.fast_update_preflight(query)? {
            return Some(Err(err));
        }
        let (template, literal_val) = split_trailing_int_eq_literal(query)?;
        let set_pos = template.to_ascii_uppercase().find(" SET ")?;
        let where_pos = template.to_ascii_uppercase().rfind(" WHERE ")?;
        let set_clause = template.get(set_pos + 5..where_pos)?;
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
    fn resolve_fast_param_update_plan_result(
        &self,
        sql: &str,
    ) -> Result<Option<Arc<FastParamUpdatePlan>>, ()> {
        let (epoch, rt_id) = (self.ddl_epoch(), self.runtime_cache_id());
        let plan = resolve_plan_cache(
            &self.inner.fast_param_update_cache,
            Some(&TLS_PARAM_UPDATE_PLANS),
            rt_id,
            epoch,
            sql,
            || self.compile_fast_param_update_plan(sql, epoch, rt_id),
        )?;
        if let Some(ref cached) = plan {
            if cached.manager.column_schema_epoch() != cached.schema_epoch {
                let recompiled = match self.compile_fast_param_update_plan(sql, epoch, rt_id) {
                    Some(Ok(fresh)) => Some(fresh),
                    Some(Err(())) => return Err(()),
                    None => None,
                };
                self.inner.fast_param_update_cache.write().insert(
                    sql.to_string(),
                    FastPlanCacheEntry {
                        epoch,
                        plan: recompiled.clone(),
                    },
                );
                TLS_PARAM_UPDATE_PLANS.with(|c| {
                    c.borrow_mut()
                        .insert(rt_id, epoch, sql, recompiled.as_ref());
                });
                return Ok(recompiled);
            }
        }
        Ok(plan)
    }
    fn resolve_fast_param_update_plan(&self, sql: &str) -> Option<Arc<FastParamUpdatePlan>> {
        self.resolve_fast_param_update_plan_result(sql)
            .unwrap_or_default()
    }
    #[allow(clippy::result_unit_err)]
    pub fn resolve_prepared_fast_update_token(
        &self,
        sql: &str,
    ) -> Result<Option<(u64, Arc<dyn std::any::Any + Send + Sync>)>, ()> {
        let trimmed = sql.trim_start();
        if trimmed.len() < 16 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"UPDATE") {
            return Ok(None);
        }
        let plan = self.resolve_fast_param_update_plan_result(sql)?;
        Ok(plan.map(|plan| {
            let plan_epoch = plan.ddl_epoch;
            let token: Arc<dyn std::any::Any + Send + Sync> = plan;
            (plan_epoch, token)
        }))
    }
    pub fn try_execute_prepared_fast_update_token(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        params: &[Value],
    ) -> Option<RedDBResult<u64>> {
        if params.is_empty()
            || !self.fast_param_update_context_eligible()
            || super::execution_context::session_read_only_active()
        {
            return None;
        }
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
        }
        let plan = token.downcast_ref::<FastParamUpdatePlan>()?;
        if plan.runtime_id != self.runtime_cache_id()
            || plan.ddl_epoch != self.ddl_epoch()
            || params.len() != plan.expected_param_count
        {
            return None;
        }
        self.execute_fast_param_update_plan_count(plan, params)
    }
    fn compile_fast_param_update_plan(
        &self,
        sql: &str,
        ddl_epoch: u64,
        runtime_id: u64,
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
        if self.is_fast_select_table_blocked(&uq.table, false)
            || self.tenant_column(&uq.table).is_some()
            || self
                .collection_moderate_policy(&uq.table)
                .is_some_and(|p| p.sync_gate)
            || self.needs_constraint_publication(&uq.table)
        {
            return None;
        }
        let db = self.inner.db.snapshot();
        if super::blockchain_kind::try_is_chain_for_db(&db, &uq.table).unwrap_or(true) {
            return None;
        }
        let contract = db.collection_contract_arc(&uq.table)?;
        if contract.declared_model != CollectionModel::TABLE
            || !contract.subscriptions.is_empty()
            || contract.retention_column.is_some()
            || contract.declared_columns.is_empty()
        {
            return None;
        }
        let table_def = contract.table_def.as_ref()?;
        if table_def.primary_key.len() > 1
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
        let matches_table = |q: &str| q.is_empty() || q.eq_ignore_ascii_case(&uq.table);
        let (t, c, pk_param_idx) = extract_eq_col_param(uq.where_expr.as_ref()?)?;
        if !matches_table(t) || c.contains('.') {
            return None;
        }
        let idx_store = self.index_store_ref();
        let unique_rules = reddb_engine::catalog::enforcement::resolved_uniqueness_rules(&contract);
        let (pk_col, lookup_is_unique) = match table_def.primary_key.as_slice() {
            [pk] => {
                if c != pk {
                    return None;
                }
                (pk.as_str(), true)
            }
            [] => {
                if !unique_rules.is_empty()
                    || idx_store.has_unique_index(&uq.table)
                    || !contract.declared_columns.iter().any(|col| col.name == c)
                {
                    return None;
                }
                (c, false)
            }
            _ => return None,
        };
        let Some(manager) = db.store().get_collection(&uq.table) else {
            return Some(Err(()));
        };
        let Some(row_schema) = manager.column_schema() else {
            return Some(Err(()));
        };
        let pk_col_idx = row_schema.iter().position(|col| col == pk_col)?;
        let pk_col_type = resolve_declared_col_type(&contract, pk_col);
        let pk_idx = idx_store.find_hash_index_for_column(&uq.table, pk_col)?;
        if !pk_idx.is_hash() {
            return None;
        }
        let all_table_indices = idx_store.list_indices(&uq.table);
        let mut unmodified_secondary_cols: Vec<(String, usize)> = Vec::new();
        for idx in &all_table_indices {
            if idx.name == pk_idx.name {
                continue;
            }
            if idx.unique
                || idx.is_partial()
                || idx.columns.len() != 1
                || !matches!(idx.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
            {
                return None;
            }
            let sec_col = &idx.columns[0];
            if sec_col == pk_col {
                return None;
            }
            let sec_slot = row_schema.iter().position(|col| col == sec_col)?;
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
        let always_identity_cols: Vec<&str> = super::identity_columns::identity_columns(&contract)
            .filter_map(|(c, mode)| (mode == "ALWAYS").then_some(c.name.as_str()))
            .collect();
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
                || always_identity_cols.contains(&col_name.as_str())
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
                            value: Value::Integer(d) | Value::BigInt(d),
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
        let table_arc: Arc<str> = Arc::from(uq.table.as_str());
        Some(Ok(Arc::new(FastParamUpdatePlan {
            runtime_id,
            table: uq.table,
            table_arc,
            ddl_epoch,
            lookup_is_unique,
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
        match self.execute_fast_param_update_plan_count(plan, params)? {
            Ok(affected) => Some(Ok(RuntimeQueryResult::dml_result(
                query.to_string(),
                affected,
                "update",
                "runtime-dml-fast",
            ))),
            Err(err) => Some(Err(err)),
        }
    }
    fn execute_fast_param_update_plan_count(
        &self,
        plan: &FastParamUpdatePlan,
        params: &[Value],
    ) -> Option<RedDBResult<u64>> {
        let mut records = self.statement_records(1);
        let _statement_lock = self.try_fast_write_lock()?;
        if plan.runtime_id != self.runtime_cache_id()
            || self.ddl_epoch() != plan.ddl_epoch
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
        if let Err(err) = self
            .check_dml_write_gates(&plan.table, MutationKind::Update, false)
            .and_then(|()| {
                self.checkpoint_before_statement_for(
                    super::memory_admission::WritePaceScope::Collection(&plan.table),
                )
            })
        {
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
        let _table_rmw_guard = (!plan.lookup_is_unique)
            .then(|| self.inner.rmw_locks.lock_update_table_shared(&plan.table));
        let topology_lock = idx_store.collection_topology_lock(&plan.table);
        let topology_guard = topology_lock.read();
        if self.ddl_epoch() != plan.ddl_epoch
            || idx_store.hash.topology_generation() != plan.pk_hash_index_gen
            || (!plan.lookup_is_unique && idx_store.has_unique_index(&plan.table))
        {
            return None;
        }
        enum PkCandidates {
            Stack([EntityId; 4], usize),
            Owned(HashCandidates),
        }
        impl PkCandidates {
            #[inline]
            fn as_slice(&self) -> &[EntityId] {
                match self {
                    Self::Stack(arr, len) => &arr[..*len],
                    Self::Owned(c) => c,
                }
            }
        }
        let probe_pk = || -> Option<PkCandidates> {
            let mut stack_ids = [EntityId::new(0); 4];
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
        if !plan.lookup_is_unique
            && (idx_store.has_pending_insert_publications(&plan.table)
                || idx_store.has_pending_update_publications(&plan.table))
        {
            return None;
        }
        let pk_gen_before = idx_store.indexed_mutation_generation_for(&plan.table);
        let pk_active_before = idx_store.indexed_mutation_active_for(&plan.table);
        let first_cands = probe_pk()?;
        if first_cands.as_slice().is_empty() {
            return None;
        }
        let mut target_logical: Option<EntityId> = None;
        let mut cached_cold: Option<(EntityId, UnifiedEntity, Option<Metadata>, u64)> = None;
        let snap_mgr = self.snapshot_manager();
        for &cand_id in first_cands.as_slice() {
            if plan.lookup_is_unique {
                let check = |e: &UnifiedEntity| {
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
            } else {
                enum NonUniqueVisibility {
                    Visible(EntityId),
                    Hidden,
                    Ambiguous,
                }
                let check = |e: &UnifiedEntity| {
                    if e.branch_version().is_some()
                        || (e.xmin != 0 && snap_mgr.is_active(e.xmin))
                        || (e.xmax != 0 && snap_mgr.is_active(e.xmax))
                    {
                        return NonUniqueVisibility::Ambiguous;
                    }
                    match snap_mgr.try_autocommit_point_visible(e.xmin, e.xmax) {
                        Some(true) => NonUniqueVisibility::Visible(e.logical_id()),
                        Some(false) => NonUniqueVisibility::Hidden,
                        None => NonUniqueVisibility::Ambiguous,
                    }
                };
                let state = match plan.manager.get_with(cand_id, check) {
                    Some(state) => state,
                    None => match plan.manager.try_get_cold_with_metadata(cand_id, usize::MAX) {
                        Ok(Some((entity, meta, rev))) => {
                            let state = check(&entity);
                            if matches!(state, NonUniqueVisibility::Visible(_)) {
                                cached_cold = Some((cand_id, entity, meta, rev));
                            }
                            state
                        }
                        Ok(None) => NonUniqueVisibility::Hidden,
                        Err(_) => return None,
                    },
                };
                match state {
                    NonUniqueVisibility::Visible(lid) => {
                        if target_logical.is_some_and(|prev| prev != lid) {
                            return None;
                        }
                        target_logical = Some(lid);
                    }
                    NonUniqueVisibility::Hidden => {}
                    NonUniqueVisibility::Ambiguous => return None,
                }
            }
        }
        let logical_id = target_logical?;
        let _row_reservation = if plan.lookup_is_unique {
            match self.try_reserve_table_row_arc(&plan.table_arc, logical_id) {
                Some(rows) => rows,
                None => {
                    match self.reserve_table_rows(&plan.table, vec![logical_id], false, false) {
                        Ok(rows) => rows,
                        Err(error) => return Some(Err(error)),
                    }
                }
            }
        } else {
            self.try_reserve_table_row_arc(&plan.table_arc, logical_id)?
        };
        let rmw_lock = self.inner.rmw_locks.lock_row(&plan.table, logical_id);
        let _rmw_guard = rmw_lock.lock();
        if !plan.lookup_is_unique
            && (idx_store.has_pending_insert_publications(&plan.table)
                || idx_store.has_pending_update_publications(&plan.table))
        {
            return None;
        }
        let live_cands = if plan.lookup_is_unique
            && !pk_active_before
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
        let build_next = |entity: &UnifiedEntity| -> Option<UnifiedEntity> {
            if entity.xmax != 0
                || entity.branch_version().is_some()
                || (entity.xmin != 0 && snap_mgr.is_active(entity.xmin))
                || snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax) != Some(true)
            {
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
                        coerce_point_param(params.get(*pi)?, assign.col_type)?.into_owned()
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
                                Value::Integer(d) | Value::BigInt(d) => *d,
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
        let mut built_pair: Option<(EntityId, UnifiedEntity, UnifiedEntity)> = None;
        let mut live_id = None;
        for &id in live_cands.as_slice() {
            if plan.lookup_is_unique {
                enum UniqueLive {
                    Matched(UnifiedEntity, UnifiedEntity),
                    BuildFailed,
                    NotLive,
                }
                let is_live = |e: &UnifiedEntity| {
                    e.logical_id() == logical_id
                        && e.xmax == 0
                        && e.branch_version().is_none()
                        && (e.xmin == 0 || !snap_mgr.is_active(e.xmin))
                        && snap_mgr.try_autocommit_point_visible(e.xmin, 0) == Some(true)
                };
                match plan.manager.get_with(id, |e| {
                    if !is_live(e) {
                        return UniqueLive::NotLive;
                    }
                    match build_next(e) {
                        Some(next) => UniqueLive::Matched(e.clone(), next),
                        None => UniqueLive::BuildFailed,
                    }
                }) {
                    Some(UniqueLive::Matched(old, next)) => {
                        cached_cold = None;
                        built_pair = Some((id, old, next));
                        live_id = Some(id);
                        break;
                    }
                    Some(UniqueLive::BuildFailed) => return None,
                    Some(UniqueLive::NotLive) => {}
                    None => {
                        let hit = match cached_cold {
                            Some((cid, ref ent, _, crev))
                                if cid == id && plan.manager.is_cold_unchanged(id, crev) =>
                            {
                                Some(is_live(ent))
                            }
                            _ => {
                                cached_cold = None;
                                None
                            }
                        };
                        let ok = hit.unwrap_or_else(|| {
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
                        });
                        if ok {
                            live_id = Some(id);
                            break;
                        }
                    }
                }
            } else {
                enum LiveCheck {
                    TargetLive,
                    Ignore,
                    Fallback,
                }
                let classify = |e: &UnifiedEntity| {
                    if e.branch_version().is_some()
                        || (e.xmin != 0 && snap_mgr.is_active(e.xmin))
                        || (e.xmax != 0 && snap_mgr.is_active(e.xmax))
                    {
                        return LiveCheck::Fallback;
                    }
                    if e.logical_id() == logical_id {
                        if e.xmax == 0 {
                            match snap_mgr.try_autocommit_point_visible(e.xmin, 0) {
                                Some(true) => LiveCheck::TargetLive,
                                Some(false) => LiveCheck::Ignore,
                                None => LiveCheck::Fallback,
                            }
                        } else if snap_mgr.try_autocommit_point_visible(e.xmin, e.xmax)
                            == Some(false)
                        {
                            LiveCheck::Ignore
                        } else {
                            LiveCheck::Fallback
                        }
                    } else if snap_mgr.try_autocommit_point_visible(e.xmin, e.xmax) == Some(false) {
                        LiveCheck::Ignore
                    } else {
                        LiveCheck::Fallback
                    }
                };
                let verdict = match plan.manager.get_with(id, classify) {
                    Some(verdict) => {
                        if matches!(verdict, LiveCheck::TargetLive) {
                            cached_cold = None;
                        }
                        verdict
                    }
                    None => {
                        let cached = match cached_cold {
                            Some((cid, ref ent, _, crev))
                                if cid == id && plan.manager.is_cold_unchanged(id, crev) =>
                            {
                                Some(classify(ent))
                            }
                            _ => None,
                        };
                        match cached {
                            Some(verdict) => verdict,
                            None => match plan.manager.try_get_cold_with_metadata(id, usize::MAX) {
                                Ok(Some((entity, meta, rev))) => {
                                    let verdict = classify(&entity);
                                    if matches!(verdict, LiveCheck::TargetLive) {
                                        cached_cold = Some((id, entity, meta, rev));
                                    }
                                    verdict
                                }
                                Ok(None) => LiveCheck::Ignore,
                                Err(_) => return None,
                            },
                        }
                    }
                };
                match verdict {
                    LiveCheck::TargetLive => {
                        if live_id.is_some_and(|prev| prev != id) {
                            return None;
                        }
                        live_id = Some(id);
                    }
                    LiveCheck::Ignore => {}
                    LiveCheck::Fallback => return None,
                }
            }
        }
        let old_id = live_id?;
        let store = self.inner.db.snapshot().store();
        let (mut old_version, mut new_version, cold_old_hint) = match built_pair {
            Some((id, old, next)) if id == old_id => (old, next, None),
            _ => match plan.manager.get_with(old_id, |entity| {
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
            },
        };
        if let Err(error) = store.ensure_entity_replicable(&new_version) {
            return Some(Err(error.into()));
        }
        let _memory = if self.primary_replication().is_some() || self.keeps_rows_in_memory() {
            Some(self.try_reserve_new_version(&plan.table, &new_version)?)
        } else {
            None
        };
        let xid = snap_mgr.begin_listed_in(&plan.table);
        let closes = ClosedVersion {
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
        #[cfg(test)]
        if let Some(pause) = FAST_UPDATE_READ.take() {
            pause();
        }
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
            logged.map(|logged| records.record_logged(logged))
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
            .map_err(RedDBError::internal)
        };
        if let Err(error) = persist_res {
            if !matches!(error, RedDBError::CommitUncertain { .. }) {
                let _ = self.revive_versioned_update(
                    &plan.table,
                    old_id,
                    new_id,
                    xid,
                    0,
                    topology_lock.read(),
                );
                snap_mgr.rollback(xid);
            }
            drop(topology_guard);
            drop(_rmw_guard);
            drop(_row_reservation);
            drop(_table_rmw_guard);
            drop(_point_guard);
            drop(_statement_lock);
            let _ = self.publish_ready_outboxes_fast();
            return Some(Err(error));
        }
        #[cfg(test)]
        if let Some(pause) = FAST_UPDATE_LOGGED.take() {
            pause();
        }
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
        drop(_rmw_guard);
        drop(_row_reservation);
        drop(_table_rmw_guard);
        drop(_point_guard);
        drop(_statement_lock);
        self.inner.cdc.emit_with_columns(
            ChangeOperation::Update,
            &plan.table,
            logical_id.raw(),
            "row",
            None,
        );
        self.note_table_write_with_ranges(&plan.table, true);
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
            .fetch_add(1, Ordering::Relaxed);
        Some(Ok(1))
    }
    fn log_point_update_with_record(
        &self,
        plan: &FastParamUpdatePlan,
        old_version: crate::storage::UnifiedEntity,
        new_version: crate::storage::UnifiedEntity,
        cold_old_hint: Option<(Option<Metadata>, u64)>,
        key: &Value,
        xid: u64,
    ) -> Option<RedDBResult<(u64, Option<(usize, u64, u64)>)>> {
        let store = self.inner.db.snapshot().store();
        let (old_id, new_id) = (old_version.id, new_version.id);
        let mut replaced = false;
        let install = || {
            if !plan.is_still_current(old_id, &cold_old_hint) {
                replaced = true;
                return Err(RedDBError::internal("the row was replaced"));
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
                .map_err(RedDBError::internal)
        };
        let record = |_: &()| -> RedDBResult<Vec<crate::replication::cdc::ChangeRecord>> {
            let row = plan
                .manager
                .get(new_id)
                .ok_or_else(|| RedDBError::internal("the updated row is missing"))?;
            let previous_key = [(
                plan.expected_row_schema[plan.pk_col_idx].clone(),
                key.clone(),
            )];
            let mut record = self.prebuilt_record(
                0,
                ChangeOperation::Update,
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
        match self
            .execute_fast_param_insert_plan_count(&plan, &mut std::borrow::Cow::Borrowed(params))?
        {
            Ok(inserted) => Some(Ok(RuntimeQueryResult::dml_result(
                query.to_string(),
                inserted,
                "insert",
                "runtime-dml-fast",
            ))),
            Err(err) => Some(Err(err)),
        }
    }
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
    pub fn try_execute_prepared_fast_insert_token(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        params: &[Value],
    ) -> Option<RedDBResult<u64>> {
        self.try_execute_prepared_fast_insert_binds(token, &mut std::borrow::Cow::Borrowed(params))
    }
    #[doc(hidden)]
    pub fn try_execute_prepared_fast_insert_binds(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        params: &mut std::borrow::Cow<'_, [Value]>,
    ) -> Option<RedDBResult<u64>> {
        if params.is_empty() || !self.fast_param_insert_context_eligible() {
            return None;
        }
        let plan = token.downcast_ref::<FastParamInsertPlan>()?;
        self.execute_fast_param_insert_plan_count(plan, params)
    }
    #[doc(hidden)]
    pub fn try_execute_prepared_fast_insert_batch(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        rows: &mut Vec<Vec<Value>>,
    ) -> Option<RedDBResult<u64>> {
        if rows.is_empty()
            || !self.fast_param_insert_context_eligible()
            || super::execution_context::session_read_only_active()
        {
            return None;
        }
        let plan = token.downcast_ref::<FastParamInsertPlan>()?;
        if plan.row_count != 1 {
            return None;
        }
        let _statement_lock = self.try_fast_write_lock()?;
        if plan.runtime_id != self.runtime_cache_id() || plan.ddl_epoch != self.ddl_epoch() {
            return None;
        }
        let in_tx = self
            .inner
            .transaction_state
            .in_transaction(current_connection_id());
        if !in_tx && self.primary_replication().is_some() {
            return None;
        }
        if rows
            .iter()
            .any(|row| row.len() != plan.expected_param_count)
        {
            return None;
        }
        let literals = plan.cells.iter().filter_map(|cell| match cell {
            FastInsertCell::Literal(value) => Some(value),
            FastInsertCell::Param(_) => None,
        });
        let all_values = rows.iter().flat_map(|row| row.iter()).chain(literals);
        if !self.caller_may_write(&plan.table, plan.statement.as_ref(), all_values) {
            return None;
        }
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
        }
        if let Err(err) = self.check_dml_write_gates(&plan.table, MutationKind::Insert, true) {
            return Some(Err(err));
        }
        let row_count = rows.len();
        let _write = (!in_tx && row_count > crate::storage::unified::store::ROWS_NOT_ANNOUNCED)
            .then(|| self.begin_active_write(&plan.table, row_count));
        if !in_tx {
            if let Err(err) = self.checkpoint_before_statement_for(
                super::memory_admission::WritePaceScope::Collection(&plan.table),
            ) {
                return Some(Err(err));
            }
        }
        let _sql_insert = super::execution_context::SqlInsertScope::enter(&plan.table);
        let lock_reason = if in_tx {
            TableLockReason::Transaction
        } else if row_count > 1 {
            TableLockReason::SeveralRows
        } else {
            plan.table_lock
        };
        let _table_lock = InsertTableLock::because(lock_reason);
        let mut batch_rows = if plan.identity_row {
            std::mem::take(rows)
        } else {
            let mut evaluated = Vec::with_capacity(row_count);
            for params in rows.iter() {
                let mut out = Vec::with_capacity(plan.cells.len());
                for cell in &plan.cells {
                    let val = match cell {
                        FastInsertCell::Param(idx) => params.get(*idx)?,
                        FastInsertCell::Literal(val) => val,
                    };
                    out.push(val.clone());
                }
                evaluated.push(out);
            }
            rows.clear();
            evaluated
        };
        let run = || {
            if batch_rows.len() == 1 {
                let row = batch_rows.pop().expect("invariant: len == 1");
                self.create_single_row_columnar_fast(plan, row, false)
                    .map(|(inserted, _)| inserted)
            } else {
                self.create_rows_batch_columnar_count(
                    plan.table.clone(),
                    Arc::clone(&plan.given_columns),
                    batch_rows,
                    plan.suppress_events,
                )
            }
        };
        let inserted_res = if in_tx {
            self.with_deferred_store_wal_if_transaction(run)
        } else {
            run()
        };
        #[cfg(test)]
        {
            FAST_PARAM_INSERT_HITS.with(|c| c.set(c.get() + 1));
            self.inner
                .short_ways
                .inserts
                .fetch_add(1, Ordering::Relaxed);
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
    fn execute_fast_param_insert_plan_count(
        &self,
        plan: &FastParamInsertPlan,
        params: &mut std::borrow::Cow<'_, [Value]>,
    ) -> Option<RedDBResult<u64>> {
        let _statement_lock = self.try_fast_write_lock()?;
        if plan.runtime_id != self.runtime_cache_id() || plan.ddl_epoch != self.ddl_epoch() {
            return None;
        }
        let literals = plan.cells.iter().filter_map(|cell| match cell {
            FastInsertCell::Literal(value) => Some(value),
            FastInsertCell::Param(_) => None,
        });
        let values = params.iter().chain(literals);
        if !self.caller_may_write(&plan.table, plan.statement.as_ref(), values) {
            return None;
        }
        if params.len() != plan.expected_param_count {
            return None;
        }
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
        }
        if let Err(err) = self.check_dml_write_gates(&plan.table, MutationKind::Insert, true) {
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
        let eval_row = |cells: &[FastInsertCell]| -> Option<Vec<Value>> {
            let mut row = Vec::with_capacity(cells.len());
            for cell in cells {
                let val = match cell {
                    FastInsertCell::Param(idx) => params.get(*idx)?,
                    FastInsertCell::Literal(val) => val,
                };
                row.push(val.clone());
            }
            Some(row)
        };
        let _sql_insert = super::execution_context::SqlInsertScope::enter(&plan.table);
        let _table_lock = InsertTableLock::because(plan.table_lock);
        let mut single_row = None;
        let mut batch_rows = Vec::new();
        if plan.identity_row {
            single_row = Some(std::mem::take(params).into_owned());
        } else if plan.row_count == 1 {
            single_row = Some(eval_row(&plan.cells)?);
        } else {
            let col_count = plan.given_columns.len();
            batch_rows = Vec::with_capacity(plan.row_count);
            for chunk in plan.cells.chunks_exact(col_count) {
                batch_rows.push(eval_row(chunk)?);
            }
        }
        let run = || match single_row {
            Some(row) => self
                .create_single_row_columnar_fast(plan, row, false)
                .map(|(inserted, _)| inserted),
            None => self.create_rows_batch_columnar_count(
                plan.table.clone(),
                Arc::clone(&plan.given_columns),
                batch_rows,
                plan.suppress_events,
            ),
        };
        let inserted_res = if in_tx {
            self.with_deferred_store_wal_if_transaction(run)
        } else {
            run()
        };
        #[cfg(test)]
        {
            FAST_PARAM_INSERT_HITS.with(|c| c.set(c.get() + 1));
            let inserts = &self.inner.short_ways.inserts;
            inserts.fetch_add(1, Ordering::Relaxed);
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
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.cluster_coordinator().is_some()
            && !crate::cluster::live_coordinator::in_cluster_local_exec()
        {
            return false;
        }
        true
    }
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
        if let Some(err) = fast_cancelled_err() {
            return Some(err);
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
        if self
            .plain_insert_contract_blocker(&db.store(), &table, &contract)
            .is_some()
            || contract.declared_columns.len() != columns.len()
            || !contract
                .declared_columns
                .iter()
                .zip(&columns)
                .all(|(declared, col)| declared.name == *col)
        {
            return None;
        }
        if let Err(err) = self.check_dml_write_gates(&table, MutationKind::Insert, false) {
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
                    .fetch_add(1, Ordering::Relaxed);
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
        resolve_plan_cache(
            &self.inner.fast_param_insert_cache,
            Some(&TLS_PARAM_INSERT_PLANS),
            self.runtime_cache_id(),
            epoch,
            sql,
            || self.compile_fast_param_insert_plan(sql, epoch),
        )
        .unwrap_or_default()
    }
    fn compile_fast_param_insert_plan(
        &self,
        sql: &str,
        ddl_epoch: u64,
    ) -> Option<Result<Arc<FastParamInsertPlan>, ()>> {
        let mut statement = self.resolve_keyword_columns(reddb_rql::modes::parse_multi(sql).ok()?);
        let QueryExpr::Insert(insert) = statement.clone() else {
            return None;
        };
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
        let identity_row = row_count == 1
            && cells
                .iter()
                .enumerate()
                .all(|(index, cell)| matches!(cell, FastInsertCell::Param(slot) if *slot == index));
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
                identity_row,
                statement: Some(statement),
                ..plan
            })
        }))
    }
    pub(super) fn bound_row_insert_plan(
        &self,
        insert: &InsertQuery,
    ) -> Result<FastParamInsertPlan, TableLockReason> {
        crate::bail_if!(insert.on_conflict.is_some(), TableLockReason::OnConflict);
        crate::bail_if!(!is_plain_row_insert(insert), TableLockReason::Other);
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
    fn plain_insert_plan(
        &self,
        table: &str,
        columns: &[String],
        rows: usize,
        suppress_events: bool,
        ddl_epoch: u64,
    ) -> Result<FastParamInsertPlan, Option<TableLockReason>> {
        let db = self.inner.db.snapshot();
        let Some(contract) = db.collection_contract_arc(table) else {
            return Err(None);
        };
        if let Some(reason) = self.plain_insert_contract_blocker(&db.store(), table, &contract) {
            return Err(Some(reason));
        }
        let declared_columns = &contract.declared_columns;
        let given_columns = Arc::new(columns.to_vec());
        let column_names = if declared_columns
            .iter()
            .map(|column| &column.name)
            .eq(given_columns.iter())
        {
            Arc::clone(&given_columns)
        } else {
            let stored = InsertNormalizer::new(&contract, table, 0, 0)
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
            && !unique_indexes[0].is_partial()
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
        let pk_hash_index_gen = idx_store.hash.topology_generation();
        let manager = db.store().get_collection(table);
        let pk_hash_index = single_pk_stripe
            .as_ref()
            .and_then(|pk| idx_store.hash.index_handle(table, &pk.pk_hash_pocket));
        let all_indices = idx_store.list_indices(table);
        let single_pk_index_only = !needs_auto_id
            && single_pk_stripe.as_ref().is_some_and(|pk| {
                matches!(
                    resolve_declared_col_type(&contract, &pk.rule.columns[0]),
                    Some(DataType::Integer | DataType::BigInt)
                )
            })
            && pk_hash_index.is_some()
            && !idx_store.is_document_collection(table)
            && all_indices.len() == 1
            && all_indices[0].is_hash();
        let schema_bloom = UnifiedEntity::schema_field_bloom(&column_names);
        crate::bail_if!(self.ddl_epoch() != ddl_epoch, None);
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
            identity_row: false,
            suppress_events,
            single_pk_stripe,
            manager,
            pk_hash_index,
            pk_hash_index_gen,
            single_pk_index_only,
            schema_bloom,
            table_lock,
            indexed_schema,
            indexed_slots,
            has_cached_indexed_slots,
            statement: None,
        })
    }
    pub(crate) fn invalidate_plan_cache(&self) {
        self.clear_cached_query_plans();
        self.inner.ddl_epoch.fetch_add(1, Ordering::Release);
    }
    pub fn ddl_epoch(&self) -> u64 {
        self.inner.ddl_epoch.load(Ordering::Acquire)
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
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
    use std::sync::Barrier;
    fn vi(n: i64) -> Value {
        Value::Integer(n)
    }
    fn vb(n: i64) -> Value {
        Value::BigInt(n)
    }
    fn vt(s: impl AsRef<str> + Into<Arc<str>>) -> Value {
        Value::text(s)
    }
    fn spawn_big<T: Send + 'static>(
        f: impl FnOnce() -> T + Send + 'static,
    ) -> std::thread::JoinHandle<T> {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(f)
            .unwrap()
    }
    fn run_big<F: FnOnce() + Send + 'static>(f: F) {
        spawn_big(f).join().unwrap();
    }
    fn run_parallel<F: Fn(usize) + Send + Sync + 'static>(
        n: usize,
        barrier: bool,
        big: bool,
        f: F,
    ) {
        let f = Arc::new(f);
        let b = barrier.then(|| Arc::new(Barrier::new(n)));
        let hs: Vec<_> = (0..n)
            .map(|i| {
                let (f, b) = (Arc::clone(&f), b.clone());
                let work = move || {
                    if let Some(b) = b {
                        b.wait();
                    }
                    f(i);
                };
                if big {
                    spawn_big(work)
                } else {
                    std::thread::spawn(work)
                }
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
    }
    fn grouped_opts(dir: &tempfile::TempDir, name: &str, zero_win: bool) -> RedDBOptions {
        let mut o = RedDBOptions::persistent(dir.path().join(name))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        if zero_win {
            o.group_commit.window_us_override = Some(0);
        }
        o
    }
    fn bounded_opts(path: &std::path::Path, budget_mb: u64) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_memory_budget(budget_mb * 1024 * 1024)
            .with_bounded_disk_residency(true)
    }
    fn fast_pt(rt: &RedDBRuntime, sql: &str, param: Value) -> RuntimeQueryResult {
        rt.try_fast_param_indexed_lookup(sql, &[param])
            .unwrap()
            .unwrap()
    }
    fn assert_len(res: &RuntimeQueryResult, n: usize) {
        assert_eq!(res.result.records.len(), n);
    }
    fn assert_fast(res: &RuntimeQueryResult, n: u64) {
        assert_eq!((res.affected_rows, res.engine), (n, "runtime-dml-fast"));
    }
    fn assert_col(res: &RuntimeQueryResult, col: &str, want: &Value) {
        assert_eq!(res.result.records[0].get(col), Some(want));
    }
    fn assert_row1(res: &RuntimeQueryResult, cols: &[(&str, Value)]) {
        assert_len(res, 1);
        for (c, v) in cols {
            assert_col(res, c, v);
        }
    }
    fn assert_disp(res: &RuntimeQueryResult, col: &str, want: impl ToString) {
        assert_eq!(
            res.result.records[0].get(col).unwrap().display_string(),
            want.to_string()
        );
    }
    fn assert_cnt(rt: &RedDBRuntime, table: &str, want: i64) {
        assert_col(
            &rt.exec(&format!("SELECT COUNT(*) AS n FROM {table}")),
            "n",
            &vi(want),
        );
    }
    fn assert_uniq_err(err: &RedDBError) {
        let msg = err.to_string().to_ascii_lowercase();
        assert!(msg.contains("unique") || msg.contains("primary") || msg.contains("duplicate"));
    }
    fn insert_vals(rt: &RedDBRuntime, head: &str, rows: impl IntoIterator<Item = String>) {
        let joined = rows.into_iter().collect::<Vec<_>>().join(", ");
        rt.exec(&format!("INSERT INTO {head} VALUES {joined}"));
    }
    fn param_placeholders(rows: usize, cols: usize) -> String {
        (0..rows)
            .map(|r| {
                let ps: Vec<String> = (1..=cols).map(|c| format!("${}", r * cols + c)).collect();
                format!("({})", ps.join(", "))
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
    fn sum_i64(rt: &RedDBRuntime, sql: &str, col: &str) -> i64 {
        match rt.exec(sql).result.records[0].get(col) {
            Some(Value::BigInt(v) | Value::Integer(v)) => *v,
            Some(Value::Float(v)) => *v as i64,
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn fast_indexed_point_lookup_honors_mvcc_ddl_null_and_cancellation() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE fp_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, title TEXT NOT NULL, payload TEXT NOT NULL)");
        let sql = "SELECT id, title FROM fp_items WHERE id = $1";
        assert_len(&rt.exec_params(sql, &[vb(1)]), 0);
        rt.exec("INSERT INTO fp_items (id, org_id, title, payload) VALUES (1, 10, 'alpha', 'p1'), (2, 10, 'beta', 'p2'), (3, 20, 'gamma', 'p3')");
        let r1 = rt.exec_params(sql, &[vb(2)]);
        assert_eq!(r1.result.columns, vec!["id", "title"]);
        assert_row1(&r1, &[("id", vb(2)), ("title", vt("beta"))]);
        let star = rt.exec("SELECT * FROM fp_items WHERE id = 2");
        assert_len(&star, 1);
        for key in [
            "rid",
            "rtenant",
            "collection",
            "kind",
            "created_at",
            "updated_at",
        ] {
            assert!(star.result.columns.iter().any(|name| name == key));
            assert_eq!(
                r1.result.records[0].get(key),
                Some(star.result.records[0].get(key).unwrap())
            );
        }
        assert_col(&rt.exec_params(sql, &[vi(3)]), "title", &vt("gamma"));
        assert_row1(
            &rt.exec("SELECT id, title FROM fp_items WHERE id = 1"),
            &[("title", vt("alpha"))],
        );
        assert_len(&rt.exec_params(sql, &[Value::Null]), 0);
        assert_len(&rt.exec_params(sql, &[vb(999)]), 0);
        crate::runtime::mvcc::set_current_connection_id(910_001);
        rt.exec("BEGIN");
        rt.exec("UPDATE fp_items SET title = 'beta-tx' WHERE id = 2");
        assert_col(&rt.exec_params(sql, &[vb(2)]), "title", &vt("beta-tx"));
        crate::runtime::mvcc::set_current_connection_id(910_002);
        assert_col(&rt.exec_params(sql, &[vb(2)]), "title", &vt("beta"));
        crate::runtime::mvcc::set_current_connection_id(910_001);
        rt.exec("ROLLBACK");
        crate::runtime::mvcc::clear_current_connection_id();
        rt.exec("DELETE FROM fp_items WHERE id = 1");
        assert_len(&rt.exec("SELECT id, title FROM fp_items WHERE id = 1"), 0);
        let cancel = crate::runtime::query_budget::RequestCancellation::new();
        cancel.cancel();
        let _scope = cancel.install();
        let err = rt.execute_query_with_params(sql, &[vb(2)]).unwrap_err();
        assert!(matches!(err, RedDBError::QuotaExceeded(ref m) if m.contains("query_cancelled")));
    }
    #[test]
    fn hoisted_bulk_insert_uniqueness_and_medium_group_by_parity() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE gb_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)");
        let dup = rt
            .exec_err("INSERT INTO gb_items (id, org_id, score) VALUES (1, 1, 10.0), (1, 2, 20.0)");
        assert!(dup
            .to_string()
            .contains("batch insert violates uniqueness rule"));
        for base in (1..=2_000i64).step_by(500) {
            insert_vals(
                &rt,
                "gb_items (id, org_id, score)",
                (base..=(base + 499).min(2_000))
                    .map(|i| format!("({i}, {}, {:.1})", (i % 50) + 1, (i % 100) as f64)),
            );
        }
        assert_uniq_err(
            &rt.exec_err("INSERT INTO gb_items (id, org_id, score) VALUES (500, 1, 99.0)"),
        );
        let res = rt.exec("SELECT org_id, COUNT(*) AS cnt, SUM(score) AS sum_s, AVG(score) AS avg_s FROM gb_items GROUP BY org_id");
        assert_len(&res, 50);
        let total: i64 = res
            .result
            .records
            .iter()
            .map(|r| match r.get("cnt") {
                Some(Value::Integer(n)) => *n,
                other => panic!("{other:?}"),
            })
            .sum();
        assert_eq!(total, 2_000);
    }
    #[test]
    fn sql_table_update_preserves_columnar_schema_and_direct_join_fast_path() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE upd_orgs (id BIGINT PRIMARY KEY, plan VARCHAR(32) NOT NULL)");
        rt.exec("CREATE TABLE upd_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, title VARCHAR(128) NOT NULL)");
        rt.exec("INSERT INTO upd_orgs (id, plan) VALUES (1, 'pro'), (2, 'enterprise')");
        rt.exec("INSERT INTO upd_items (id, org_id, score, title) VALUES (1, 1, 100.0, 'a'), (2, 1, 600.0, 'b'), (3, 2, 700.0, 'c')");
        rt.exec("UPDATE upd_items SET score = 800.0 WHERE id = 1");
        rt.exec("UPDATE upd_items SET score = 900.0 WHERE id = 3");
        let mgr = rt.db().store().get_collection("upd_items").unwrap();
        let expected_schema = mgr.column_schema().unwrap();
        let mut live_checked = 0usize;
        mgr.scan_for_each(None, |entity| {
            if entity.xmax != 0 {
                return true;
            }
            let row = entity.data.as_row().unwrap();
            assert!(row.named.is_none() && row.get_field("key").is_none());
            assert!(row
                .schema
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(s, &expected_schema)));
            live_checked += 1;
            true
        });
        assert_eq!(live_checked, 3);
        assert_row1(
            &fast_pt(
                &rt,
                "SELECT id, score, title FROM upd_items WHERE id = $1",
                vb(1),
            ),
            &[("score", Value::Float(800.0))],
        );
        let join = rt.exec("SELECT o.plan AS plan, COUNT(*) AS cnt, AVG(i.score) AS avg_s FROM upd_items i INNER JOIN upd_orgs o ON i.org_id = o.id WHERE i.score > 500.0 GROUP BY o.plan");
        assert_len(&join, 2);
        let by_plan: std::collections::HashMap<String, i64> = join
            .result
            .records
            .iter()
            .map(|rec| {
                let plan = match rec.get("plan") {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("{other:?}"),
                };
                let cnt = match rec.get("cnt") {
                    Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                    other => panic!("{other:?}"),
                };
                (plan, cnt)
            })
            .collect();
        assert_eq!(
            (by_plan.get("pro"), by_plan.get("enterprise")),
            (Some(&2), Some(&1))
        );
    }
    #[test]
    fn a_write_that_holds_the_publication_fence_does_not_wait_for_the_checkpoint() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE owners (id BIGINT PRIMARY KEY)");
        rt.exec("CREATE TABLE pets (id BIGINT PRIMARY KEY, owner BIGINT, FOREIGN KEY (owner) REFERENCES owners (id))");
        rt.exec("INSERT INTO owners (id) VALUES (1)");
        assert!(rt.needs_constraint_publication("pets"));
        let (index_store, store, locks) = (
            rt.index_store_ref(),
            rt.db().store(),
            rt.locks_to_change("pets"),
        );
        let (took, inserted) = std::thread::scope(|scope| {
            let held = locks.lock();
            let checkpoint = scope.spawn(|| {
                let _gate = index_store.admit_checkpoint().unwrap();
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
            checkpoint.join().unwrap();
            (took, inserted)
        });
        assert_eq!(inserted.unwrap().affected_rows, 1);
        assert!(took < std::time::Duration::from_secs(3));
    }
    #[test]
    fn fast_point_lookup_stays_lock_free_on_untouched_rows_under_active_writer() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE conc_pk (id BIGINT PRIMARY KEY, name TEXT)");
        rt.exec("INSERT INTO conc_pk (id, name) VALUES (1, 'one'), (2, 'two')");
        let sql = "SELECT id, name FROM conc_pk WHERE id = $1";
        assert_len(&fast_pt(&rt, sql, vb(2)), 1);
        let snap_mgr = rt.snapshot_manager();
        let active_xid = snap_mgr.begin();
        assert_row1(&fast_pt(&rt, sql, vb(2)), &[("name", vt("two"))]);
        let snap_mgr_bg = Arc::clone(&snap_mgr);
        let t0 = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            snap_mgr_bg.commit(active_xid);
        });
        assert!(snap_mgr.await_real_writers_of("conc_pk", std::time::Duration::from_secs(2)));
        handle.join().unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(500),
            "{:?}",
            t0.elapsed()
        );
    }
    #[test]
    fn serverless_paged_vacuum_full_after_updates_and_80pct_delete_shrinks_file() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("svl_vac.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .unwrap();
        let rt = RedDBRuntime::with_options(opts).unwrap();
        rt.exec("CREATE TABLE sv_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, payload TEXT NOT NULL)");
        rt.exec("CREATE INDEX sv_items_org_score_idx ON sv_items (org_id, score)");
        for base in (1..=2_000i64).step_by(500) {
            insert_vals(
                &rt,
                "sv_items (id, org_id, score, payload)",
                (base..=(base + 499)).map(|i| {
                    format!(
                        "({i}, {}, {:.1}, 'payload-record-number-{i}-padding-for-multi-page-btree')",
                        (i % 50) + 1,
                        (i % 1000) as f64
                    )
                }),
            );
        }
        rt.exec("VACUUM FULL");
        let size_full = std::fs::metadata(&db_path).unwrap().len();
        for i in 1..=30i64 {
            rt.exec(&format!(
                "UPDATE sv_items SET score = {}.5 WHERE id = {i}",
                i * 10
            ));
        }
        rt.exec("DELETE FROM sv_items WHERE id > 400");
        rt.exec("VACUUM FULL");
        assert_cnt(&rt, "sv_items", 400);
        assert!(std::fs::metadata(&db_path).unwrap().len() < size_full);
    }
    #[test]
    fn embedded_write_through_concurrent_point_updates_coalesce_and_survive_cold_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("embedded_concurrent_upd.rdb"));
        {
            let rt = Arc::new(RedDBRuntime::with_options(opts.clone()).unwrap());
            rt.exec("CREATE TABLE emb_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, note TEXT NOT NULL)");
            rt.exec("CREATE INDEX emb_items_org_idx ON emb_items (org_id)");
            insert_vals(
                &rt,
                "emb_items (id, org_id, score, note)",
                (1..=200i64).map(|i| format!("({i}, {}, {i}.0, 'init-{i}')", (i % 10) + 1)),
            );
            let done = Arc::new(AtomicBool::new(false));
            let readers: Vec<_> = (0..2i64)
                .map(|r| {
                    let (rt, done) = (Arc::clone(&rt), Arc::clone(&done));
                    std::thread::spawn(move || {
                        let mut reads = 0usize;
                        while !done.load(Ordering::Acquire) {
                            let id = ((reads as i64 + r * 37) % 200) + 1;
                            assert_len(
                                &rt.exec(&format!(
                                    "SELECT id, score, note FROM emb_items WHERE id = {id}"
                                )),
                                1,
                            );
                            reads += 1;
                        }
                        assert!(reads > 0);
                    })
                })
                .collect();
            let rt_w = Arc::clone(&rt);
            run_parallel(2, false, false, move |w| {
                let start = (w as i64) * 100 + 1;
                for id in start..(start + 100) {
                    rt_w.exec(&format!(
                        "UPDATE emb_items SET score = {}.5, note = 'upd-{id}' WHERE id = {id}",
                        id * 10
                    ));
                }
            });
            done.store(true, Ordering::Release);
            for h in readers {
                h.join().unwrap();
            }
        }
        let rt = RedDBRuntime::with_options(opts).unwrap();
        for id in [1i64, 50, 100, 101, 150, 200] {
            assert_row1(
                &rt.exec(&format!(
                    "SELECT score, note FROM emb_items WHERE id = {id}"
                )),
                &[
                    ("score", Value::Float((id * 10) as f64 + 0.5)),
                    ("note", vt(format!("upd-{id}"))),
                ],
            );
        }
    }
    #[test]
    fn batched_boot_seeding_preserves_configs_and_contracts_across_cold_reopen() {
        let check = |rt: &RedDBRuntime, label: &str, check_dur: bool| {
            let store = rt.db().store();
            assert_eq!(store.get_config("storage.deploy.profile"), Some(vt(label)));
            assert!(store.get_config("ai.max_embedding_inputs").is_some());
            assert!(store.get_config("vcs.default_branch").is_some());
            if check_dur {
                assert!(store.get_config("durability.mode").is_some());
            }
            for sys_col in ["red.config", "red.vault", "red.control_events"] {
                assert!(rt.db().collection_contract(sys_col).is_some());
            }
        };
        for (label, preset) in [
            ("embedded", None),
            (
                "serverless",
                Some(crate::storage::StorageDeployPreset::Serverless),
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut opts = RedDBOptions::persistent(dir.path().join(format!("boot_{label}.rdb")));
            if let Some(p) = preset {
                opts = opts.with_storage_profile(p.selection()).unwrap();
            }
            {
                check(
                    &RedDBRuntime::with_options(opts.clone()).unwrap(),
                    label,
                    true,
                );
            }
            check(&RedDBRuntime::with_options(opts).unwrap(), label, false);
        }
    }
    #[test]
    fn wave3_canonical_key_and_change_event_stay_compact() {
        assert!(std::mem::size_of::<reddb_types::CanonicalKey>() <= 32);
        assert!(std::mem::size_of::<crate::replication::cdc::ChangeEvent>() <= 128);
    }
    #[test]
    fn fast_range_limit_with_tie_breaker_matches_full_executor_after_updates() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, title TEXT NOT NULL)");
        rt.exec("CREATE INDEX items_org_score_idx ON items (org_id, score)");
        for i in 1..=120i64 {
            let score = ((i % 25) as f64) * 10.0 + 50.0;
            rt.exec(&format!(
                "INSERT INTO items (id, org_id, score, title) VALUES ({i}, 7, {score}, 'item-{i}')"
            ));
        }
        rt.exec("UPDATE items SET score = 260.0, title = 'updated-10' WHERE id = 10");
        rt.exec("DELETE FROM items WHERE id IN (2, 15, 25)");
        let sql = "SELECT id, title, score FROM items WHERE org_id = $1 AND score BETWEEN $2 AND $3 ORDER BY score DESC, id ASC LIMIT 12 OFFSET 5";
        let params = [vb(7), Value::Float(100.0), Value::Float(270.0)];
        let fast = rt
            .try_fast_param_range_limit_lookup(sql, &params)
            .unwrap()
            .unwrap();
        assert!(fast.result.stats.rows_scanned < 90);
        let full = rt.exec("SELECT id, title, score FROM items WHERE org_id = 7 AND score BETWEEN 100.0 AND 270.0 ORDER BY score DESC, id ASC LIMIT 12 OFFSET 5");
        assert_eq!(fast.result.records.len(), full.result.records.len());
        assert_len(&fast, 12);
        for (f_rec, e_rec) in fast.result.records.iter().zip(full.result.records.iter()) {
            for col in ["id", "title", "score"] {
                assert_eq!(f_rec.get(col), e_rec.get(col));
            }
        }
        rt.exec("BEGIN");
        let tx_fast = rt
            .try_fast_param_range_limit_lookup(sql, &params)
            .expect("invariant: clean BEGIN must use fast range limit")
            .expect("invariant: clean BEGIN fast range limit must succeed");
        assert_eq!(tx_fast.result.records.len(), full.result.records.len());
        rt.exec("UPDATE items SET score = 265.0 WHERE id = 11");
        assert!(rt.try_fast_param_range_limit_lookup(sql, &params).is_none());
        rt.exec("ROLLBACK");
        rt.exec("BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert!(rt.try_fast_param_range_limit_lookup(sql, &params).is_none());
        rt.exec("ROLLBACK");
    }
    #[test]
    fn fast_literal_in_lookup_matches_full_executor_and_rejects_not_in() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE items (id BIGINT PRIMARY KEY, title TEXT NOT NULL, score DOUBLE PRECISION NOT NULL)");
        for i in 1..=50i64 {
            rt.exec(&format!(
                "INSERT INTO items (id, title, score) VALUES ({i}, 't-{i}', {}.5)",
                i * 2
            ));
        }
        rt.exec("UPDATE items SET title = 'changed-12' WHERE id = 12");
        rt.exec("DELETE FROM items WHERE id = 20");
        let fast = rt
            .try_fast_literal_in_lookup(
                "SELECT id, title FROM items WHERE id IN (3, 12, 12, 20, 35, 999, 1)",
            )
            .unwrap()
            .unwrap();
        let mut fast_rows: Vec<(i64, String)> = fast
            .result
            .records
            .iter()
            .map(|r| {
                let id = extract_int_value(r.get("id").unwrap()).unwrap();
                let title = match r.get("title").unwrap() {
                    Value::Text(s) => s.to_string(),
                    other => panic!("{other:?}"),
                };
                (id, title)
            })
            .collect();
        fast_rows.sort_by_key(|(id, _)| *id);
        assert_eq!(
            fast_rows,
            vec![
                (1, "t-1".into()),
                (3, "t-3".into()),
                (12, "changed-12".into()),
                (35, "t-35".into())
            ]
        );
        assert!(rt
            .try_fast_literal_in_lookup("SELECT id, title FROM items WHERE id NOT IN (1, 2, 3)")
            .is_none());
        assert_len(
            &rt.exec("SELECT id FROM items WHERE id NOT IN (1, 2, 3)"),
            46,
        );
    }
    #[test]
    fn wave4_update_plan_cache_hits_and_bigint_point_update_preserves_columnar() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL)");
        for id in 1..=20i64 {
            rt.exec(&format!(
                "INSERT INTO accounts (id, balance, note) VALUES ({id}, {}, 'n-{id}')",
                id * 100
            ));
        }
        let manager = rt.db().store().get_collection("accounts").unwrap();
        let mut columnar_rows = 0usize;
        manager.for_each_entity(|e| {
            if let crate::storage::EntityData::Row(row) = &e.data {
                if row.named.is_none() && row.schema.is_some() {
                    columnar_rows += 1;
                }
            }
            true
        });
        assert_eq!(columnar_rows, 20);
        for id in 1..=10i64 {
            rt.exec(&format!(
                "UPDATE accounts SET balance = {} WHERE (id = {id})",
                id * 1000
            ));
        }
        let (shape, binds) = crate::storage::query::planner::cache_key::normalize_and_extract(
            "UPDATE accounts SET balance = 7000 WHERE (id = 7)",
        );
        assert_eq!(binds.len(), 2);
        assert_eq!(
            rt.inner
                .query_cache
                .read()
                .peek(&shape)
                .unwrap()
                .parameter_count,
            2
        );
        assert_row1(
            &rt.exec("SELECT balance FROM accounts WHERE id = 7"),
            &[("balance", vb(7000))],
        );
    }
    #[test]
    fn wave_1_fast_point_lookup_works_on_checkpointed_persistent_table() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("wave_1_backed.rdb");
        rt.exec(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, score INT NOT NULL)",
        );
        let values: Vec<String> = (1..=25i64)
            .map(|id| format!("({id}, 'u-{id}', {})", id * 10))
            .collect();
        assert_eq!(
            rt.exec(&format!(
                "INSERT INTO users (id, name, score) VALUES {}",
                values.join(", ")
            ))
            .affected_rows,
            25
        );
        rt.checkpoint().unwrap();
        assert!(rt
            .db()
            .store()
            .get_collection("users")
            .unwrap()
            .has_backing());
        assert_row1(
            &fast_pt(
                &rt,
                "SELECT id, name, score FROM users WHERE id = $1",
                vi(17),
            ),
            &[("name", vt("u-17"))],
        );
        rt.exec("UPDATE users SET score = 999 WHERE id = 17");
        rt.exec("DELETE FROM users WHERE id = 5");
        assert_col(
            &fast_pt(&rt, "SELECT id, score FROM users WHERE id = $1", vi(17)),
            "score",
            &vi(999),
        );
        assert_len(
            &fast_pt(&rt, "SELECT id FROM users WHERE id = $1", vi(5)),
            0,
        );
    }
    #[test]
    fn wave_1_concurrent_oltp_pk_reads_stay_linearizable_during_updates() {
        let rt = Arc::new(RedDBRuntime::mem());
        rt.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL)");
        insert_vals(
            &rt,
            "accounts (id, balance, note)",
            (1..=64i64).map(|id| format!("({id}, 100, 'init-{id}')")),
        );
        let sql = "SELECT id, balance FROM accounts WHERE id = $1";
        assert_len(&fast_pt(&rt, sql, vi(1)), 1);
        let stop = Arc::new(AtomicBool::new(false));
        let fast_hits = Arc::new(AtomicUsize::new(0));
        let writers: Vec<_> = (0..2i64)
            .map(|t| {
                let (rt_w, stop_w) = (Arc::clone(&rt), Arc::clone(&stop));
                std::thread::spawn(move || {
                    for iter in 0..150i64 {
                        if stop_w.load(Ordering::Relaxed) {
                            break;
                        }
                        let id = ((iter * 7 + t * 13) % 64) + 1;
                        rt_w.exec(&format!(
                            "UPDATE accounts SET balance = {} WHERE id = {id}",
                            100 + iter + 1
                        ));
                    }
                })
            })
            .collect();
        let (rt_r, stop_r, hits_r) = (Arc::clone(&rt), Arc::clone(&stop), Arc::clone(&fast_hits));
        run_parallel(4, false, false, move |t| {
            for iter in 0..400i64 {
                if stop_r.load(Ordering::Relaxed) {
                    break;
                }
                let id = ((iter * 11 + (t as i64) * 5) % 64) + 1;
                let res = match rt_r.try_fast_param_indexed_lookup(sql, &[vi(id)]) {
                    Some(r) => {
                        hits_r.fetch_add(1, Ordering::Relaxed);
                        r.unwrap()
                    }
                    None => rt_r.exec_params(sql, &[vi(id)]),
                };
                assert_len(&res, 1);
                assert_eq!(
                    extract_int_value(res.result.records[0].get("id").unwrap()).unwrap(),
                    id
                );
                assert!(
                    extract_int_value(res.result.records[0].get("balance").unwrap()).unwrap()
                        >= 100
                );
            }
        });
        stop.store(true, Ordering::Relaxed);
        for w in writers {
            w.join().unwrap();
        }
        assert!(
            fast_hits.load(Ordering::Relaxed) > 1000,
            "{}",
            fast_hits.load(Ordering::Relaxed)
        );
    }
    #[test]
    fn wave_2_fast_kv_command_roundtrip_and_fallback() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE KV cache_kv");
        for (k, v) in [("user_42", "hello-plain"), ("'user:42'", "hello-world")] {
            assert_eq!(
                rt.try_fast_kv_command(&format!("KV PUT cache_kv.{k} = '{v}'"))
                    .unwrap()
                    .unwrap()
                    .affected_rows,
                1
            );
            let get = rt
                .try_fast_kv_command(&format!("KV GET cache_kv.{k}"))
                .unwrap()
                .unwrap();
            assert_len(&get, 1);
            assert_col(&get, "value", &vt(v));
        }
        for miss in [
            "KV PUT cache_kv.user:42 = 'v'",
            "KV PUT conf_kv_del.k = 'v'",
            "KV GET conf_kv_del.k",
        ] {
            assert!(rt.try_fast_kv_command(miss).is_none());
        }
        rt.exec("KV PUT conf_kv_del.k = 'v'");
        assert_eq!(rt.exec("KV DELETE conf_kv_del.k").affected_rows, 1);
        for miss in [
            "KV PUT cache_kv.user_42 = 'v' TTL 60s",
            "KV PUT cache_kv.user_42 = 'it\\'s'",
            "KV GET a.b.c",
        ] {
            assert!(rt.try_fast_kv_command(miss).is_none());
        }
    }
    #[test]
    fn wave_4a_fast_param_insert_and_fallback() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE fast_orders (id BIGINT PRIMARY KEY, amount BIGINT, status TEXT)");
        let sql = "INSERT INTO fast_orders (id, amount, status) VALUES ($1, $2, $3)";
        assert_fast(&rt.exec_params(sql, &[vi(1), vi(500), vt("paid")]), 1);
        assert!(rt
            .execute_query_with_params(sql, &[vi(1), vi(900), vt("paid")])
            .is_err());
        assert_fast(&rt.exec_params(sql, &[vi(2), vi(750), vt("open")]), 1);
        assert_row1(
            &rt.exec("SELECT id, amount, status FROM fast_orders WHERE id = 2"),
            &[("amount", vb(750)), ("status", vt("open"))],
        );
        rt.exec("CREATE UNIQUE INDEX idx_fast_orders_status ON fast_orders (status)");
        assert!(rt
            .execute_query_with_params(sql, &[vi(3), vi(100), vt("open")])
            .is_err());
        assert!(rt.execute_query_with_params(sql, &[vi(4)]).is_err());
        let ret = rt.exec_params(
            "INSERT INTO fast_orders (id, amount, status) VALUES ($1, $2, $3) RETURNING id",
            &[vi(4), vi(123), vt("new")],
        );
        assert_eq!((ret.engine, ret.result.records.len()), ("runtime-dml", 1));
    }
    #[test]
    fn fast_param_insert_coalesces_concurrent_wal_durable_grouped_commits() {
        let dir = tempfile::tempdir().unwrap();
        let options = grouped_opts(&dir, "fast_param_grouped.rdb", false)
            .with_group_commit_window_ms(5)
            .with_group_commit_max_statements(32);
        let rt = Arc::new(RedDBRuntime::with_options(options).unwrap());
        rt.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT, payload TEXT)");
        let sql = "INSERT INTO accounts (id, tenant, balance, payload) VALUES ($1, $2, $3, $4)";
        assert_eq!(
            rt.exec_params(sql, &[vi(0), vt("t0"), vi(100), vt("seed")])
                .engine,
            "runtime-dml-fast"
        );
        let fsyncs_before = rt.db().store().wal_fsync_count();
        const WORKERS: usize = 8;
        const ROWS_PER_WORKER: usize = 16;
        let rt_w = Arc::clone(&rt);
        run_parallel(WORKERS, true, false, move |w| {
            for i in 0..ROWS_PER_WORKER {
                let id = (w * 1000 + i + 1) as i64;
                assert_fast(
                    &rt_w.exec_params(
                        sql,
                        &[
                            vi(id),
                            vt(format!("tenant-{w}")),
                            vi(id * 10),
                            vt("x".repeat(64)),
                        ],
                    ),
                    1,
                );
            }
        });
        let burst = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(fsyncs_before);
        assert_cnt(&rt, "accounts", (1 + WORKERS * ROWS_PER_WORKER) as i64);
        if burst > 0 {
            assert!(burst < (WORKERS * ROWS_PER_WORKER) as u64);
        }
    }
    #[test]
    fn pk_striped_fast_param_insert_enforces_exact_single_winner_on_same_pk_race() {
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(grouped_opts(&dir, "race_items.rdb", false)).unwrap(),
        );
        rt.exec("CREATE TABLE race_items (id BIGINT PRIMARY KEY, worker TEXT, payload TEXT)");
        let sql = "INSERT INTO race_items (id, worker, payload) VALUES ($1, $2, $3)";
        assert_eq!(
            rt.exec_params(sql, &[vi(0), vt("seed"), vt("ok")]).engine,
            "runtime-dml-fast"
        );
        const WORKERS: usize = 8;
        const ROUNDS: usize = 24;
        for round in 1..=ROUNDS {
            let (winners, losers) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let (rt_w, w_c, l_c) = (Arc::clone(&rt), Arc::clone(&winners), Arc::clone(&losers));
            run_parallel(WORKERS, true, false, move |w| {
                match rt_w.execute_query_with_params(
                    sql,
                    &[
                        vi(round as i64),
                        vt(format!("r{round}-w{w}")),
                        vt("payload"),
                    ],
                ) {
                    Ok(res) => {
                        assert_eq!(res.affected_rows, 1);
                        w_c.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(err) => {
                        assert_uniq_err(&err);
                        l_c.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
            assert_eq!(
                (
                    winners.load(Ordering::SeqCst),
                    losers.load(Ordering::SeqCst)
                ),
                (1, WORKERS - 1)
            );
        }
        assert_cnt(&rt, "race_items", (1 + ROUNDS) as i64);
        rt.exec("CREATE UNIQUE INDEX idx_race_worker ON race_items (worker)");
        assert!(rt
            .execute_query_with_params(sql, &[vi(9999), vt("seed"), vt("dup")])
            .is_err());
    }
    #[test]
    fn pk_striped_fast_param_insert_coalesces_under_caller_thread_xlog_flush() {
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(grouped_opts(&dir, "race_items.rdb", true)).unwrap(),
        );
        rt.exec("CREATE TABLE ledger_items (id BIGINT PRIMARY KEY, acct TEXT, amount BIGINT, memo TEXT)");
        let sql = "INSERT INTO ledger_items (id, acct, amount, memo) VALUES ($1, $2, $3, $4)";
        rt.exec_params(sql, &[vi(0), vt("a0"), vi(1), vt("seed")]);
        let fsyncs_before = rt.db().store().wal_fsync_count();
        const WORKERS: usize = 8;
        const ROWS_PER_WORKER: usize = 20;
        let rt_w = Arc::clone(&rt);
        run_parallel(WORKERS, true, false, move |w| {
            for i in 0..ROWS_PER_WORKER {
                let id = (w * 1000 + i + 1) as i64;
                assert_fast(
                    &rt_w.exec_params(
                        sql,
                        &[
                            vi(id),
                            vt(format!("acct-{w}")),
                            vi(id * 7),
                            vt("memo-payload-data"),
                        ],
                    ),
                    1,
                );
            }
        });
        let burst = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(fsyncs_before);
        assert_cnt(&rt, "ledger_items", (1 + WORKERS * ROWS_PER_WORKER) as i64);
        let total_writes = (WORKERS * ROWS_PER_WORKER) as u64;
        #[cfg(not(debug_assertions))]
        assert!(burst > 0 && burst < total_writes);
        #[cfg(debug_assertions)]
        assert!(burst > 0 && burst <= total_writes);
    }
    #[test]
    fn fast_literal_batch_insert_handles_100_rows_types_escapes_and_clean_fallbacks() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE lit_batch (id BIGINT PRIMARY KEY, score DOUBLE PRECISION, active BOOLEAN, note TEXT)");
        let tuples: Vec<String> = (1..=100i64)
            .map(|i| {
                let note = match i {
                    1 => "'it''s fast 🚀'".to_string(),
                    2 => "NULL".to_string(),
                    _ => format!("'row-{i}-payload'"),
                };
                let score = if i == 3 {
                    "-1.25e2".to_string()
                } else {
                    format!("{:.2}", (i as f64) * 1.5)
                };
                format!(
                    "({i}, {score}, {}, {note})",
                    if i % 2 == 0 { "TRUE" } else { "FALSE" }
                )
            })
            .collect();
        assert_fast(
            &rt.exec(&format!(
                "INSERT INTO lit_batch (id, score, active, note) VALUES {};",
                tuples.join(", ")
            )),
            100,
        );
        let r1 = rt.exec("SELECT score, active, note FROM lit_batch WHERE id = 1");
        assert_col(&r1, "note", &vt("it's fast 🚀"));
        assert_col(&r1, "active", &Value::Boolean(false));
        let r2 = rt.exec("SELECT active, note FROM lit_batch WHERE id = 2");
        assert_col(&r2, "note", &Value::Null);
        assert_col(&r2, "active", &Value::Boolean(true));
        assert_col(
            &rt.exec("SELECT score FROM lit_batch WHERE id = 3"),
            "score",
            &Value::Float(-125.0),
        );
        assert_uniq_err(&rt.exec_err(
            "INSERT INTO lit_batch (id, score, active, note) VALUES (50, 1.0, TRUE, 'dup')",
        ));
        for sql in [
            "INSERT INTO lit_batch (id, score, active, note) VALUES (101, 12.5, TRUE, 'a\\nb')",
            "INSERT INTO lit_batch (id, note) VALUES (103, 'subset')",
        ] {
            let r = rt.exec(sql);
            assert_eq!(r.affected_rows, 1);
            assert_ne!(r.engine, "runtime-dml-fast");
        }
        assert!(rt.exec_err("INSERT INTO lit_batch (id, score, active, note) VALUES (104, 10.0 + 2.5, TRUE, 'x')").to_string().contains("Parse error"));
        let ret_res = rt.exec("INSERT INTO lit_batch (id, score, active, note) VALUES (102, 5.0, FALSE, 'ret') RETURNING id");
        assert_len(&ret_res, 1);
        assert_ne!(ret_res.engine, "runtime-dml-fast");
        assert_ne!(
            rt.exec("INSERT INTO lit_batch (id, score, active, note) VALUES (102, 9.0, TRUE, 'upserted') ON CONFLICT (id) DO UPDATE SET score = 9.0, note = 'upserted'").engine,
            "runtime-dml-fast"
        );
        assert_cnt(&rt, "lit_batch", 103);
    }
    #[test]
    fn parallel_distinct_pk_autocommit_updates_coalesce_and_same_pk_increments_are_exact() {
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(grouped_opts(&dir, "parallel_pk_updates.rdb", true))
                .unwrap(),
        );
        rt.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, val BIGINT, note TEXT)");
        for id in 1..=16_i64 {
            rt.exec_params(
                "INSERT INTO accounts (id, val, note) VALUES ($1, $2, $3)",
                &[vi(id), vi(0), vt("seed")],
            );
        }
        let fsyncs_before = rt.db().store().wal_fsync_count();
        const WORKERS: usize = 8;
        const ROUNDS: usize = 12;
        let rt_c = Arc::clone(&rt);
        run_parallel(WORKERS, true, false, move |w| {
            for r in 1..=ROUNDS {
                rt_c.exec_params(
                    "UPDATE accounts SET val = $1 WHERE id = $2",
                    &[vi(r as i64), vi((w + 1) as i64)],
                );
            }
        });
        let burst = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(fsyncs_before);
        if burst > 0 {
            assert!(burst < (WORKERS * ROUNDS) as u64);
        }
        for w in 0..WORKERS {
            assert_col(
                &rt.exec_params(
                    "SELECT val FROM accounts WHERE id = $1",
                    &[vi((w + 1) as i64)],
                ),
                "val",
                &vb(ROUNDS as i64),
            );
        }
        const INC_ROUNDS: usize = 8;
        let rt_c = Arc::clone(&rt);
        run_parallel(WORKERS, true, false, move |_| {
            for _ in 0..INC_ROUNDS {
                rt_c.exec("UPDATE accounts SET val = val + 1 WHERE id = 16");
            }
        });
        assert_col(
            &rt.exec("SELECT val FROM accounts WHERE id = 16"),
            "val",
            &vb((WORKERS * INC_ROUNDS) as i64),
        );
    }
    #[test]
    fn b34_concurrent_32_writers_and_checkpoint_never_hides_committed_point_reads() {
        run_big(|| {
            let dir = tempfile::tempdir().unwrap();
            let rt = Arc::new(
                RedDBRuntime::with_options(grouped_opts(
                    &dir,
                    "b34_checkpoint_visibility.rdb",
                    true,
                ))
                .unwrap(),
            );
            rt.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT)");
            insert_vals(
                &rt,
                "accounts (id, tenant, balance)",
                (0..200_i64).map(|id| format!("({id}, 't{}', {})", id % 10, id * 10)),
            );
            const WRITERS: usize = 32;
            const SINGLE_PER_WRITER: usize = 32;
            let (stop_readers, reads_done) = (
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            let barrier = Arc::new(Barrier::new(WRITERS + 5));
            let pt_sql = "SELECT id, tenant, balance FROM accounts WHERE id = $1";
            let readers: Vec<_> = (0..4_usize)
                .map(|r_idx| {
                    let (rt_c, stop_c, reads_c, b_c) = (
                        Arc::clone(&rt),
                        Arc::clone(&stop_readers),
                        Arc::clone(&reads_done),
                        Arc::clone(&barrier),
                    );
                    spawn_big(move || {
                        b_c.wait();
                        let mut i = r_idx as i64;
                        while !stop_c.load(Ordering::Relaxed) {
                            assert_len(&rt_c.exec_params(pt_sql, &[vi(i % 200)]), 1);
                            reads_c.fetch_add(1, Ordering::Relaxed);
                            i += 1;
                        }
                    })
                })
                .collect();
            let ckpt = {
                let (rt_c, stop_c, b_c) = (
                    Arc::clone(&rt),
                    Arc::clone(&stop_readers),
                    Arc::clone(&barrier),
                );
                spawn_big(move || {
                    b_c.wait();
                    for _ in 0..3 {
                        if stop_c.load(Ordering::Relaxed) {
                            break;
                        }
                        rt_c.checkpoint().unwrap();
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                })
            };
            let (rt_w, b_w) = (Arc::clone(&rt), Arc::clone(&barrier));
            run_parallel(WRITERS, false, true, move |w| {
                b_w.wait();
                let base = 1_000 + (w as i64) * 100;
                for id in base..base + SINGLE_PER_WRITER as i64 {
                    rt_w.exec_params(
                        "INSERT INTO accounts (id, tenant, balance) VALUES ($1, $2, $3)",
                        &[vi(id), vt(format!("t{}", id % 10)), vi(id * 10)],
                    );
                }
                let batch = base + SINGLE_PER_WRITER as i64;
                insert_vals(
                    &rt_w,
                    "accounts (id, tenant, balance)",
                    (batch..batch + 25).map(|id| format!("({id}, 't{}', {})", id % 10, id * 10)),
                );
            });
            stop_readers.store(true, Ordering::Relaxed);
            ckpt.join().unwrap();
            for h in readers {
                h.join().unwrap();
            }
            rt.checkpoint().unwrap();
            assert!(reads_done.load(Ordering::Relaxed) > 0);
            for id in 0..200_i64 {
                assert_len(&rt.exec_params(pt_sql, &[vi(id)]), 1);
            }
            for w in 0..WRITERS {
                let base = 1_000 + (w as i64) * 100;
                for j in 0..(SINGLE_PER_WRITER as i64 + 25) {
                    assert_len(&rt.exec_params(pt_sql, &[vi(base + j)]), 1);
                }
            }
        });
    }
    #[test]
    fn fast_param_insert_supports_multi_row_parameterized_batches() {
        let dir = tempfile::tempdir().unwrap();
        let options = grouped_opts(&dir, "multi_param_batch.rdb", false);
        {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            rt.exec("CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, note TEXT)");
            let params: Vec<Value> = (0..20_i64)
                .flat_map(|i| [vi(i + 1), vi(i % 4), vt(format!("row-{i}"))])
                .collect();
            let sql = format!(
                "INSERT INTO items (id, grp, note) VALUES {}",
                param_placeholders(20, 3)
            );
            assert_fast(&rt.exec_params(&sql, &params), 20);
        }
        assert_cnt(&RedDBRuntime::with_options(options).unwrap(), "items", 20);
    }
    #[test]
    fn try_fast_point_select_inline_hits_for_point_lookup_and_skips_writes_or_scans() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE kv_pts (id BIGINT PRIMARY KEY, val TEXT)");
        rt.exec("INSERT INTO kv_pts (id, val) VALUES (7, 'lucky')");
        assert_row1(
            &rt.try_fast_point_select_inline("SELECT id, val FROM kv_pts WHERE id = $1", &[vi(7)])
                .unwrap()
                .unwrap(),
            &[("val", vt("lucky"))],
        );
        assert!(rt
            .try_fast_point_select_inline("UPDATE kv_pts SET val = 'x' WHERE id = 7", &[])
            .is_none());
        assert!(rt
            .try_fast_point_select_inline("SELECT id, COUNT(*) FROM kv_pts GROUP BY id", &[])
            .is_none());
    }
    #[test]
    fn m14_fast_param_update_mixed_oltp_concurrent_readers_and_writers_are_exact() {
        run_big(|| {
            let dir = tempfile::tempdir().unwrap();
            let options = grouped_opts(&dir, "m14_mixed_oltp.rdb", false);
            const ROWS: i64 = 64;
            const WRITERS: usize = 8;
            const UPDATES_PER_WRITER: usize = 25;
            const READERS: usize = 8;
            let upd_sql = "UPDATE accounts SET balance = balance + $1 WHERE id = $2";
            {
                let rt = Arc::new(RedDBRuntime::with_options(options.clone()).unwrap());
                rt.exec("CREATE TABLE accounts (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, balance BIGINT NOT NULL)");
                for id in 0..ROWS {
                    rt.exec_params(
                        "INSERT INTO accounts (id, tenant, balance) VALUES ($1, $2, $3)",
                        &[vi(id), vt(format!("t{}", id % 8)), vi(1_000)],
                    );
                }
                assert!(rt.resolve_fast_param_update_plan(upd_sql).is_some());
                assert_fast(&rt.exec_params(upd_sql, &[vi(1), vi(0)]), 1);
                assert_fast(
                    &rt.exec("UPDATE accounts SET balance = balance + 1 WHERE id = 1"),
                    1,
                );
                let (stop, reads_done) = (
                    Arc::new(AtomicBool::new(false)),
                    Arc::new(AtomicUsize::new(0)),
                );
                let barrier = Arc::new(Barrier::new(WRITERS + READERS));
                let readers: Vec<_> = (0..READERS)
                    .map(|r| {
                        let (rt_c, stop_c, done_c, b_c) = (
                            Arc::clone(&rt),
                            Arc::clone(&stop),
                            Arc::clone(&reads_done),
                            Arc::clone(&barrier),
                        );
                        spawn_big(move || {
                            b_c.wait();
                            let mut i = r as i64;
                            while !stop_c.load(Ordering::Relaxed) {
                                let res = rt_c.exec_params(
                                    "SELECT id, tenant, balance FROM accounts WHERE id = $1",
                                    &[vi(i % ROWS)],
                                );
                                assert_len(&res, 1);
                                match res.result.records[0].get("balance") {
                                    Some(Value::BigInt(b) | Value::Integer(b)) => {
                                        assert!(*b >= 1_000)
                                    }
                                    other => panic!("{other:?}"),
                                }
                                done_c.fetch_add(1, Ordering::Relaxed);
                                i += 1;
                            }
                        })
                    })
                    .collect();
                let (rt_w, b_w) = (Arc::clone(&rt), Arc::clone(&barrier));
                run_parallel(WRITERS, false, true, move |w| {
                    b_w.wait();
                    for step in 0..UPDATES_PER_WRITER {
                        let id = if step % 2 == 0 {
                            (step as i64) % 8
                        } else {
                            ((w * 8 + step) as i64) % ROWS
                        };
                        let res = if w % 2 == 0 {
                            rt_w.exec_params(upd_sql, &[vi(1), vi(id)])
                        } else {
                            rt_w.exec(&format!(
                                "UPDATE accounts SET balance = balance + 1 WHERE id = {id}"
                            ))
                        };
                        assert_eq!(res.affected_rows, 1);
                    }
                });
                stop.store(true, Ordering::Relaxed);
                for h in readers {
                    h.join().unwrap();
                }
                assert!(reads_done.load(Ordering::Relaxed) > 0);
                let expected = ROWS * 1_000 + 2 + (WRITERS * UPDATES_PER_WRITER) as i64;
                assert_eq!(
                    sum_i64(&rt, "SELECT SUM(balance) AS total FROM accounts", "total"),
                    expected
                );
                rt.checkpoint().unwrap();
                assert_fast(&rt.exec_params(upd_sql, &[vi(10), vi(5)]), 1);
                assert_len(
                    &rt.exec_params("SELECT id, balance FROM accounts WHERE id = $1", &[vi(5)]),
                    1,
                );
            }
            let reopened = RedDBRuntime::with_options(options).unwrap();
            let expected = ROWS * 1_000 + 2 + (WRITERS * UPDATES_PER_WRITER) as i64 + 10;
            assert_eq!(
                sum_i64(
                    &reopened,
                    "SELECT SUM(balance) AS total FROM accounts",
                    "total"
                ),
                expected
            );
        });
    }
    #[test]
    fn m14_parallel_multi_row_batch_insert_enforces_pk_uniqueness_and_durability() {
        run_big(|| {
            let dir = tempfile::tempdir().unwrap();
            let options = grouped_opts(&dir, "m14_parallel_batch.rdb", false);
            const THREADS: usize = 8;
            const BATCHES_PER_THREAD: usize = 4;
            const BATCH_SIZE: usize = 50;
            const EXPECTED_UNIQUE: i64 = (THREADS * BATCHES_PER_THREAD * BATCH_SIZE) as i64;
            {
                let rt = Arc::new(RedDBRuntime::with_options(options.clone()).unwrap());
                rt.exec("CREATE TABLE events (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, amount BIGINT NOT NULL)");
                let rt_w = Arc::clone(&rt);
                run_parallel(THREADS, true, true, move |t| {
                    let param_sql = format!(
                        "INSERT INTO events (id, tenant, amount) VALUES {}",
                        param_placeholders(BATCH_SIZE, 3)
                    );
                    for b in 0..BATCHES_PER_THREAD {
                        let base = ((t * BATCHES_PER_THREAD + b) * BATCH_SIZE) as i64;
                        let res = if b % 2 == 0 {
                            let tuples: Vec<String> = (base..base + BATCH_SIZE as i64)
                                .map(|id| format!("({id}, 't{}', {})", id % 10, id * 3))
                                .collect();
                            rt_w.exec(&format!(
                                "INSERT INTO events (id, tenant, amount) VALUES {}",
                                tuples.join(", ")
                            ))
                        } else {
                            let params: Vec<Value> = (base..base + BATCH_SIZE as i64)
                                .flat_map(|id| [vi(id), vt(format!("t{}", id % 10)), vi(id * 3)])
                                .collect();
                            rt_w.exec_params(&param_sql, &params)
                        };
                        assert_eq!(res.affected_rows, BATCH_SIZE as u64);
                    }
                });
                for (bad, check_id) in [
                    ("INSERT INTO events (id, tenant, amount) VALUES (90001, 't1', 10), (90001, 't2', 20)", 90001),
                    ("INSERT INTO events (id, tenant, amount) VALUES (90002, 't1', 10), (0, 't0', 99)", 90002),
                ] {
                    assert!(rt.execute_query(bad).is_err());
                    assert_len(&rt.exec(&format!("SELECT id FROM events WHERE id = {check_id}")), 0);
                }
                let wins = Arc::new(AtomicUsize::new(0));
                let (rt_r, w_c) = (Arc::clone(&rt), Arc::clone(&wins));
                let race_sql = Arc::new(format!(
                    "INSERT INTO events (id, tenant, amount) VALUES {}",
                    (50_000..50_050_i64)
                        .map(|id| format!("({id}, 'race', {id})"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
                run_parallel(4, true, true, move |_| {
                    if rt_r.execute_query(&race_sql).is_ok() {
                        w_c.fetch_add(1, Ordering::Relaxed);
                    }
                });
                assert_eq!(wins.load(Ordering::Relaxed), 1);
                rt.checkpoint().unwrap();
                assert_cnt(&rt, "events", EXPECTED_UNIQUE + 50);
                for id in (0..EXPECTED_UNIQUE).step_by(17) {
                    assert_row1(
                        &rt.exec_params("SELECT id, amount FROM events WHERE id = $1", &[vi(id)]),
                        &[("amount", vb(id * 3))],
                    );
                }
            }
            let reopened = RedDBRuntime::with_options(options).unwrap();
            assert_cnt(&reopened, "events", EXPECTED_UNIQUE + 50);
            assert_len(
                &reopened.exec("SELECT tenant, COUNT(*) AS c FROM events GROUP BY tenant"),
                11,
            );
        });
    }
    #[test]
    fn m14_fast_param_update_fallbacks_preserve_semantics() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE acct (id BIGINT PRIMARY KEY, tenant TEXT NOT NULL, balance BIGINT NOT NULL)");
        rt.exec("CREATE INDEX idx_acct_tenant ON acct (tenant)");
        rt.exec("INSERT INTO acct (id, tenant, balance) VALUES (1, 'alpha', 100)");
        assert_eq!(
            rt.exec_params(
                "UPDATE acct SET tenant = $1 WHERE id = $2",
                &[vt("beta"), vi(1)]
            )
            .affected_rows,
            1
        );
        assert_len(&rt.exec("SELECT id FROM acct WHERE tenant = 'alpha'"), 0);
        assert_len(&rt.exec("SELECT id FROM acct WHERE tenant = 'beta'"), 1);
        rt.exec("BEGIN");
        rt.exec_params(
            "UPDATE acct SET balance = balance + $1 WHERE id = $2",
            &[vi(500), vi(1)],
        );
        rt.exec("ROLLBACK");
        let sel = "SELECT balance FROM acct WHERE id = $1";
        assert_col(&rt.exec_params(sel, &[vi(1)]), "balance", &vb(100));
        assert!(rt
            .execute_query_with_params(
                "UPDATE acct SET balance = $1 WHERE id = $2",
                &[Value::Null, vi(1)]
            )
            .is_err());
        let ret = rt.exec_params(
            "UPDATE acct SET balance = balance + $1 WHERE id = $2 RETURNING id, balance",
            &[vi(25), vi(1)],
        );
        assert_len(&ret, 1);
        assert_col(&ret, "balance", &vb(125));
        rt.exec("ALTER TABLE acct ADD COLUMN note TEXT");
        assert_eq!(
            rt.exec_params(
                "UPDATE acct SET balance = balance - $1 WHERE id = $2",
                &[vi(5), vi(1)]
            )
            .affected_rows,
            1
        );
        assert_col(&rt.exec_params(sel, &[vi(1)]), "balance", &vb(120));
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    mod m18_b34 {
        use super::*;
        use crate::cluster::live_coordinator::deterministic_sim::{
            ActorHandle, ChannelSimController, Decision, Point, ReplaySchedule, Schedule,
            SimConfig, Step,
        };
        use std::collections::BTreeMap;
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
        fn capture_reference_snapshot(
            rt: &RedDBRuntime,
            table: &str,
        ) -> BTreeMap<i64, ReferenceRow> {
            let (snap, guard) = rt.snapshot_manager().fresh_retained_snapshot();
            let manager = rt.db().store().get_collection(table).unwrap();
            let schema = manager.column_schema();
            let ss = schema.as_deref().map(Vec::as_slice);
            let mut out = BTreeMap::new();
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    if !snap.sees(entity.xmin, entity.xmax) {
                        return true;
                    }
                    let row = entity.data.as_row().unwrap();
                    let id = as_i64(row_field(row, ss, "id", 0)).unwrap();
                    let prev = out.insert(
                        id,
                        ReferenceRow {
                            id,
                            tenant: as_text(row_field(row, ss, "tenant", 1)).unwrap(),
                            balance: as_i64(row_field(row, ss, "balance", 2)).unwrap(),
                            version: as_i64(row_field(row, ss, "version", 3)).unwrap(),
                            rid: entity.logical_id().raw(),
                            entity_id: entity.id,
                            xmin: entity.xmin,
                            xmax: entity.xmax,
                        },
                    );
                    assert!(prev.is_none());
                    true
                })
                .unwrap();
            drop(guard);
            out
        }
        struct B34PointLookupOracle;
        impl B34PointLookupOracle {
            fn check_lookup(
                key: i64,
                result: &RuntimeQueryResult,
                allowed_snapshots: &[&BTreeMap<i64, ReferenceRow>],
                context: &str,
            ) -> Result<(), String> {
                crate::bail_if!(
                    result.engine != "runtime-table",
                    format!(
                        "B-34 oracle [{context}]: unexpected engine {:?}",
                        result.engine
                    )
                );
                let expected_cols = ["id", "tenant", "balance", "version"];
                let got_cols: Vec<&str> =
                    result.result.columns.iter().map(String::as_str).collect();
                crate::bail_if!(
                    got_cols != expected_cols,
                    format!("B-34 oracle [{context}]: column mismatch got={got_cols:?} expected={expected_cols:?}")
                );
                let records = &result.result.records;
                crate::bail_if!(
                    records.len() > 1,
                    format!(
                        "B-34 oracle [{context}]: unique key id={key} returned {} rows",
                        records.len()
                    )
                );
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
                            (Some(w), Some((id, t, b, v, rid))) => {
                                *id == w.id
                                    && *t == w.tenant
                                    && *b == w.balance
                                    && *v == w.version
                                    && *rid == w.rid
                            }
                            _ => false,
                        });
                if !matches_any {
                    let expected_views: Vec<Option<&ReferenceRow>> =
                        allowed_snapshots.iter().map(|s| s.get(&key)).collect();
                    return Err(match &got_row {
                        None => format!("B-34 oracle [{context}]: missing committed row id={key} (expected one of {expected_views:?}, got None)"),
                        Some(actual) => format!("B-34 oracle [{context}]: row/version mismatch for id={key}: got={actual:?}, expected one of {expected_views:?}"),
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
            let mut rt = RedDBRuntime::with_options(options.clone()).unwrap();
            rt.stop_background_tasks_for_test();
            rt.exec("CREATE TABLE b34_accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT, version BIGINT)");
            insert_vals(
                &rt,
                "b34_accounts (id, tenant, balance, version)",
                (1..=16i64).map(|id| format!("({id}, 't{id}', {}, 1)", id * 10)),
            );
            (rt, options)
        }
        fn check_b34(
            key: i64,
            res: &RuntimeQueryResult,
            snaps: &[&BTreeMap<i64, ReferenceRow>],
            ctx: &str,
        ) {
            B34PointLookupOracle::check_lookup(key, res, snaps, ctx).unwrap();
        }
        fn run_steps(ctrl: &mut ChannelSimController, seq: &[(u8, Point, u16, bool)]) {
            for &(a, p, s, do_park) in seq {
                if do_park {
                    ctrl.wait_for_parked(Step::new(a, p, s)).unwrap();
                } else {
                    ctrl.expect_and_decide(Step::new(a, p, s), Decision::Continue)
                        .unwrap();
                }
            }
        }
        fn sim_setup(
            rt: &Arc<RedDBRuntime>,
            name: &'static str,
            seed: u64,
            tag: &'static str,
            id: i64,
            mut_sql: Option<&'static str>,
        ) -> (
            ChannelSimController,
            std::thread::JoinHandle<RuntimeQueryResult>,
            std::thread::JoinHandle<()>,
        ) {
            let ctrl = ChannelSimController::new(
                SimConfig::new(name, seed, tag).with_deadline(Duration::from_secs(5)),
            );
            let (reader_actor, mutator_actor): (ActorHandle, ActorHandle) =
                (ctrl.actor(0), ctrl.actor(1));
            rt.install_fast_lookup_sim_hook(Some(reader_actor));
            let (rt_r, rt_m) = (Arc::clone(rt), Arc::clone(rt));
            let reader = spawn_big(move || fast_pt(&rt_r, LOOKUP_SQL, vi(id)));
            let mutator = spawn_big(move || {
                assert_eq!(
                    mutator_actor.arrive(Point::BeforeCutover).unwrap(),
                    Decision::Continue
                );
                rt_m.checkpoint().unwrap();
                if let Some(sql) = mut_sql {
                    assert_eq!(
                        mutator_actor.arrive(Point::BeforeCutover).unwrap(),
                        Decision::Continue
                    );
                    rt_m.exec(sql);
                    rt_m.checkpoint().unwrap();
                }
                assert_eq!(
                    mutator_actor.arrive(Point::BeforeVisibility).unwrap(),
                    Decision::Continue
                );
            });
            (ctrl, reader, mutator)
        }
        #[test]
        fn m18_b34_lookup_across_checkpoint_resident_miss_update_delete_absent_and_reopen() {
            use Point::*;
            run_big(|| {
                let dir = tempfile::tempdir().unwrap();
                let (rt, options) = seed_b34_runtime(&dir.path().join("m18_b34.rdb"));
                let rt = Arc::new(rt);
                let mgr = rt.db().store().get_collection("b34_accounts").unwrap();
                assert!(!mgr.has_backing());
                let snap_v1 = capture_reference_snapshot(&rt, "b34_accounts");
                check_b34(
                    9999,
                    &fast_pt(&rt, LOOKUP_SQL, vi(9999)),
                    &[&snap_v1],
                    "absent key pre-checkpoint",
                );
                {
                    let row7_eid = snap_v1[&7].entity_id;
                    assert!(mgr.get_with(row7_eid, |_| ()).is_some());
                    let (mut ctrl, reader, ckpt) =
                        sim_setup(&rt, "b34_candidate_ready_ckpt", 3401, "id=7", 7, None);
                    run_steps(
                        &mut ctrl,
                        &[
                            (0, CandidateReady, 0, true),
                            (1, BeforeCutover, 0, false),
                            (1, BeforeVisibility, 0, true),
                            (1, BeforeVisibility, 0, false),
                        ],
                    );
                    assert!(mgr.has_backing() && mgr.get_with(row7_eid, |_| ()).is_none());
                    run_steps(
                        &mut ctrl,
                        &[
                            (0, CandidateReady, 0, false),
                            (0, ResidentMiss, 0, false),
                            (0, BeforeBackingRetry, 0, false),
                        ],
                    );
                    ckpt.join().unwrap();
                    let res = reader.join().unwrap();
                    rt.install_fast_lookup_sim_hook(None);
                    check_b34(7, &res, &[&snap_v1], "Scenario A: CandidateReady -> checkpoint -> ResidentMiss -> BeforeBackingRetry");
                    let trace = ctrl.trace("b34_scenario_a_ok");
                    let replay = ReplaySchedule::from_trace(&trace);
                    for (step, decision) in &trace.decisions {
                        assert_eq!(replay.arrive(*step), *decision);
                    }
                    replay.verify_complete().unwrap();
                }
                {
                    rt.exec("INSERT INTO b34_accounts (id, tenant, balance, version) VALUES (17, 't17', 170, 1)");
                    let old_eid_17 = capture_reference_snapshot(&rt, "b34_accounts")[&17].entity_id;
                    let (mut ctrl, reader, writer) = sim_setup(
                        &rt, "b34_resident_miss_update", 3402, "id=17:v1->v2", 17,
                        Some("UPDATE b34_accounts SET tenant = 'updated', balance = 999, version = 2 WHERE id = 17"),
                    );
                    run_steps(
                        &mut ctrl,
                        &[
                            (0, CandidateReady, 0, true),
                            (1, BeforeCutover, 0, false),
                            (1, BeforeCutover, 1, true),
                        ],
                    );
                    assert!(mgr.get_with(old_eid_17, |_| ()).is_none());
                    run_steps(
                        &mut ctrl,
                        &[
                            (0, CandidateReady, 0, false),
                            (0, ResidentMiss, 0, true),
                            (1, BeforeCutover, 1, false),
                            (1, BeforeVisibility, 0, true),
                            (1, BeforeVisibility, 0, false),
                        ],
                    );
                    writer.join().unwrap();
                    let snap_after_upd = capture_reference_snapshot(&rt, "b34_accounts");
                    assert_eq!(snap_after_upd[&17].version, 2);
                    assert_ne!(snap_after_upd[&17].entity_id, old_eid_17);
                    run_steps(
                        &mut ctrl,
                        &[
                            (0, ResidentMiss, 0, false),
                            (0, BeforeBackingRetry, 0, false),
                            (0, CandidateReady, 1, false),
                            (0, ResidentMiss, 1, false),
                            (0, BeforeBackingRetry, 1, false),
                        ],
                    );
                    let res_upd = reader.join().unwrap();
                    rt.install_fast_lookup_sim_hook(None);
                    check_b34(
                        17,
                        &res_upd,
                        &[&snap_after_upd],
                        "Scenario B: ResidentMiss -> concurrent UPDATE + checkpoint -> retry v2",
                    );
                }
                {
                    rt.exec("INSERT INTO b34_accounts (id, tenant, balance, version) VALUES (18, 't18', 180, 1)");
                    let (mut ctrl, reader, writer) = sim_setup(
                        &rt,
                        "b34_backing_retry_delete",
                        3403,
                        "id=18:del",
                        18,
                        Some("DELETE FROM b34_accounts WHERE id = 18"),
                    );
                    run_steps(
                        &mut ctrl,
                        &[
                            (0, CandidateReady, 0, true),
                            (1, BeforeCutover, 0, false),
                            (1, BeforeCutover, 1, true),
                            (0, CandidateReady, 0, false),
                            (0, ResidentMiss, 0, false),
                            (0, BeforeBackingRetry, 0, true),
                            (1, BeforeCutover, 1, false),
                            (1, BeforeVisibility, 0, true),
                            (1, BeforeVisibility, 0, false),
                        ],
                    );
                    writer.join().unwrap();
                    let snap_after_del = capture_reference_snapshot(&rt, "b34_accounts");
                    assert!(!snap_after_del.contains_key(&18));
                    run_steps(&mut ctrl, &[(0, BeforeBackingRetry, 0, false)]);
                    let res_del = reader.join().unwrap();
                    rt.install_fast_lookup_sim_hook(None);
                    check_b34(
                        18,
                        &res_del,
                        &[&snap_after_del],
                        "Scenario C: BeforeBackingRetry -> concurrent DELETE + checkpoint",
                    );
                }
                let snap_pre = capture_reference_snapshot(&rt, "b34_accounts");
                check_b34(
                    9999,
                    &fast_pt(&rt, LOOKUP_SQL, vi(9999)),
                    &[&snap_pre],
                    "absent key post-checkpoint",
                );
                drop((mgr, rt));
                let mut reopened = RedDBRuntime::with_options(options).unwrap();
                reopened.stop_background_tasks_for_test();
                let snap_reopen = capture_reference_snapshot(&reopened, "b34_accounts");
                assert_eq!(snap_reopen.len(), 17);
                assert_eq!(
                    (
                        snap_reopen[&17].tenant.as_str(),
                        snap_reopen[&17].balance,
                        snap_reopen[&17].version
                    ),
                    ("updated", 999, 2)
                );
                assert!(!snap_reopen.contains_key(&18));
                for key in (1..=18i64).chain(std::iter::once(9999i64)) {
                    check_b34(
                        key,
                        &fast_pt(&reopened, LOOKUP_SQL, vi(key)),
                        &[&snap_reopen],
                        &format!("Scenario E reopen id={key}"),
                    );
                }
            });
        }
        #[test]
        fn m18_b34_negative_control_stale_pre_loop_has_backing_and_swapped_row_trip_oracle() {
            use Point::*;
            run_big(|| {
                let dir = tempfile::tempdir().unwrap();
                let (rt, _options) = seed_b34_runtime(&dir.path().join("m18_b34_neg.rdb"));
                let rt = Arc::new(rt);
                let snap_v1 = capture_reference_snapshot(&rt, "b34_accounts");
                let (mut ctrl, reader, ckpt) =
                    sim_setup(&rt, "b34_neg_stale_backing", 3409, "id=7:stale", 7, None);
                run_steps(
                    &mut ctrl,
                    &[
                        (0, CandidateReady, 0, true),
                        (1, BeforeCutover, 0, false),
                        (1, BeforeVisibility, 0, true),
                        (1, BeforeVisibility, 0, false),
                        (0, CandidateReady, 0, false),
                        (0, ResidentMiss, 0, false),
                    ],
                );
                ctrl.expect_and_decide(
                    Step::new(0, BeforeBackingRetry, 0),
                    Decision::StopBeforeNextStage,
                )
                .unwrap();
                ckpt.join().unwrap();
                let buggy_res = reader.join().unwrap();
                rt.install_fast_lookup_sim_hook(None);
                assert_len(&buggy_res, 0);
                let err = B34PointLookupOracle::check_lookup(
                    7,
                    &buggy_res,
                    &[&snap_v1],
                    "neg: stale pre-loop has_backing",
                )
                .unwrap_err();
                assert!(err.contains("missing committed row id=7"));
                let row8 = fast_pt(&rt, LOOKUP_SQL, vi(8));
                let swap_err = B34PointLookupOracle::check_lookup(
                    7,
                    &row8,
                    &[&snap_v1],
                    "neg: swapped row 8 for key 7",
                )
                .unwrap_err();
                assert!(swap_err.contains("row/version mismatch"));
            });
        }
    }
    #[test]
    fn b35a_paired_virgin_published_reopened_and_scale4_volume_checkpoints() {
        run_big(|| {
            use crate::storage::unified::hash_index::PublishedPackedPrecheck;
            use crate::storage::unified::store::take_republished_collections;
            use std::time::Instant;
            struct CaseSummary {
                p50_ms: f64,
                ckpts: u64,
                republished: Vec<String>,
            }
            let batch_sql = |lo: usize, payload: &str| {
                let vals: Vec<String> = (lo..lo + 100)
                    .map(|i| format!("({i},'t-{:02}',{},'{payload}')", i % 16, (i * 13) % 10000))
                    .collect();
                format!(
                    "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                    vals.join(",")
                )
            };
            let run_case = |label: &str,
                            seed_batches: usize,
                            force_ckpt: bool,
                            reopen: bool,
                            total_batches: usize,
                            workers: usize|
             -> CaseSummary {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join(format!("b35a_{label}.rdb"));
                let mut options = bounded_opts(&path, 4096)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
                options.group_commit.window_us_override = Some(0);
                let mut rt = RedDBRuntime::with_options(options.clone()).unwrap();
                rt.stop_background_tasks_for_test();
                rt.exec("CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance INTEGER, payload TEXT)");
                rt.exec("CREATE INDEX idx_accounts_tenant ON accounts (tenant)");
                let payload = "p".repeat(160);
                for b in 0..seed_batches {
                    rt.exec(&batch_sql(b * 100 + 1, &payload));
                }
                if force_ckpt {
                    rt.checkpoint().unwrap();
                }
                if reopen {
                    drop(rt);
                    rt = RedDBRuntime::with_options(options).unwrap();
                    rt.stop_background_tasks_for_test();
                }
                let _ = take_republished_collections();
                let ckpts_before = rt.checkpoints_completed_for_test();
                let mgr = rt.db().store().get_collection("accounts").unwrap();
                let backing_before = mgr.has_backing();
                let idx_store = rt.index_store_ref();
                let pk_pocket = idx_store.unique_indexes("accounts")[0]
                    .hash_lookup_name()
                    .to_string();
                let pk_handle = idx_store.hash.index_handle("accounts", &pk_pocket).unwrap();
                let disjoint_key = (999_999i64).to_le_bytes();
                let pre_disjoint = pk_handle.precheck_published_packed(&disjoint_key, &[(0, 8)]);
                assert!(matches!(
                    pre_disjoint,
                    PublishedPackedPrecheck::CleanAtGeneration(_)
                ));
                assert!(!pk_handle.any_key_present_packed_with_precheck(
                    &disjoint_key,
                    &[(0, 8)],
                    pre_disjoint
                ));
                let existing_key = (42i64).to_le_bytes();
                let pre_existing = pk_handle.precheck_published_packed(&existing_key, &[(0, 8)]);
                assert!(pk_handle.any_key_present_packed_with_precheck(
                    &existing_key,
                    &[(0, 8)],
                    pre_existing
                ));
                let start_id = seed_batches * 100 + 1;
                let sqls: Arc<Vec<String>> = Arc::new(
                    (0..total_batches)
                        .map(|b| batch_sql(start_id + b * 100, &payload))
                        .collect(),
                );
                let rt = Arc::new(rt);
                let started = Instant::now();
                let handles: Vec<_> = (0..workers)
                    .map(|w| {
                        let (rt_c, sqls_c) = (Arc::clone(&rt), Arc::clone(&sqls));
                        spawn_big(move || {
                            let mut lats = Vec::new();
                            for idx in (w..sqls_c.len()).step_by(workers) {
                                let st = Instant::now();
                                rt_c.exec(&sqls_c[idx]);
                                lats.push(st.elapsed().as_micros() as f64 / 1000.0);
                            }
                            lats
                        })
                    })
                    .collect();
                let mut all_lats: Vec<f64> = handles
                    .into_iter()
                    .flat_map(|h| h.join().unwrap())
                    .collect();
                let elapsed = started.elapsed().as_secs_f64();
                all_lats.sort_by(|a, b| a.partial_cmp(b).unwrap());
                let (p50, p95, max) = (
                    all_lats[all_lats.len() / 2],
                    all_lats[(all_lats.len() * 95) / 100],
                    *all_lats.last().unwrap(),
                );
                let ckpts = rt.checkpoints_completed_for_test() - ckpts_before;
                let republished: Vec<String> = take_republished_collections()
                    .into_iter()
                    .filter(|e| e.starts_with("accounts:"))
                    .collect();
                let rows_per_s = (total_batches * 100) as f64 / elapsed.max(0.0001);
                let rdb_mb = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0) as f64
                    / (1024.0 * 1024.0);
                eprintln!(
                    "[B35a {label}] batches={total_batches} w={workers} rows/s={rows_per_s:.0} elapsed={elapsed:.3}s p50={p50:.2}ms p95={p95:.2}ms max={max:.2}ms | backing={backing_before}->{} ckpts={ckpts} rdb={rdb_mb:.1}MB republished={republished:?}",
                    mgr.has_backing()
                );
                assert_uniq_err(&rt.exec_err(&format!(
                    "INSERT INTO accounts (id, tenant, balance, payload) VALUES (42,'t-00',1,'{payload}'),(999998,'t-01',2,'{payload}')"
                )));
                let expected_total = (seed_batches + total_batches) * 100;
                assert_disp(
                    &rt.exec("SELECT COUNT(*) AS n FROM accounts"),
                    "n",
                    expected_total,
                );
                let expected_t07 = (1..=expected_total).filter(|i| i % 16 == 7).count();
                assert_disp(
                    &rt.exec("SELECT COUNT(*) AS n FROM accounts WHERE tenant = 't-07'"),
                    "n",
                    expected_t07,
                );
                for check_id in [42i64, expected_total as i64] {
                    assert_len(
                        &rt.exec_params(
                            "SELECT id, tenant FROM accounts WHERE id = $1",
                            &[vi(check_id)],
                        ),
                        1,
                    );
                }
                CaseSummary {
                    p50_ms: p50,
                    ckpts,
                    republished,
                }
            };
            let virgin = run_case("virgin_50b_w4", 160, false, false, 50, 4);
            let published = run_case("published_50b_w4", 160, true, false, 50, 4);
            let reopened = run_case("reopened_50b_w4", 160, true, true, 50, 4);
            let scale4 = run_case("scale4_32800_post_pub_240b_w8", 328, true, false, 240, 8);
            assert!(published.p50_ms <= virgin.p50_ms * 3.0 + 15.0);
            assert!(reopened.p50_ms <= virgin.p50_ms * 4.0 + 20.0);
            assert!(scale4.republished.is_empty() && scale4.ckpts <= 2);
        });
    }
    #[test]
    fn m15_slice2_preframed_parallel_batch_differential_checkpoint_and_reopen() {
        run_big(|| {
            use crate::storage::unified::store::take_republished_collections;
            fn ledger_lit_sql(base: usize) -> String {
                let vals: Vec<String> = (base..base + 100)
                    .map(|id| format!("({id},'t-{}',{},'note-{id}')", id % 8, id * 7))
                    .collect();
                format!(
                    "INSERT INTO ledger (id, tenant, amount, note) VALUES {}",
                    vals.join(",")
                )
            }
            for mode in [
                crate::api::DurabilityMode::WalDurableGrouped,
                crate::api::DurabilityMode::Strict,
            ] {
                let dir = tempfile::tempdir().unwrap();
                let mut options =
                    bounded_opts(&dir.path().join(format!("m15_slice2_{mode:?}.rdb")), 256)
                        .with_durability_mode(mode);
                options.group_commit.window_us_override = Some(0);
                let expected_sum: i64 = (1..=3_200i64).map(|id| id * 7).sum();
                {
                    let rt = Arc::new(RedDBRuntime::with_options(options.clone()).unwrap());
                    rt.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY, tenant TEXT, amount INTEGER, note TEXT)");
                    rt.exec("CREATE INDEX idx_ledger_tenant ON ledger (tenant)");
                    let rt_w = Arc::clone(&rt);
                    run_parallel(4, false, true, move |w| {
                        for b in 0..4usize {
                            assert_eq!(
                                rt_w.exec(&ledger_lit_sql((w * 4 + b) * 100 + 1))
                                    .affected_rows,
                                100
                            );
                        }
                    });
                    rt.checkpoint().unwrap();
                    let _ = take_republished_collections();
                    let param_sql = Arc::new(format!(
                        "INSERT INTO ledger (id, tenant, amount, note) VALUES {}",
                        param_placeholders(100, 4)
                    ));
                    let (rt_w, psql) = (Arc::clone(&rt), Arc::clone(&param_sql));
                    run_parallel(8, false, true, move |w| {
                        for b in 0..2usize {
                            let base = 1_601 + (w * 2 + b) * 100;
                            let res = if b == 0 {
                                rt_w.exec(&ledger_lit_sql(base))
                            } else {
                                let params: Vec<Value> = (base..base + 100)
                                    .flat_map(|i| {
                                        let id = i as i64;
                                        [
                                            vi(id),
                                            vt(format!("t-{}", id % 8)),
                                            vi(id * 7),
                                            vt(format!("note-{id}")),
                                        ]
                                    })
                                    .collect();
                                rt_w.exec_params(&psql, &params)
                            };
                            assert_eq!(res.affected_rows, 100);
                        }
                    });
                    assert!(rt.execute_query("INSERT INTO ledger (id, tenant, amount, note) VALUES (9001,'t-1',1,'a'),(9002,'t-2',2,'b'),(9001,'t-1',3,'dup')").is_err());
                    assert!(rt.execute_query("INSERT INTO ledger (id, tenant, amount, note) VALUES (9003,'t-1',1,'a'),(42,'t-2',2,'cold-dup')").is_err());
                    rt.checkpoint().unwrap();
                    assert!(take_republished_collections()
                        .into_iter()
                        .all(|e| !e.starts_with("ledger:")));
                }
                let reopened = RedDBRuntime::with_options(options).unwrap();
                let count = reopened.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM ledger");
                assert_disp(&count, "n", 3200);
                assert_disp(&count, "s", expected_sum);
                assert_disp(
                    &reopened.exec("SELECT COUNT(*) AS n FROM ledger WHERE tenant = 't-3'"),
                    "n",
                    400,
                );
            }
        });
    }
    #[test]
    fn b44_reopen_preserves_fast_pk_lookup_and_declared_schema_alignment() {
        let dir = tempfile::tempdir().unwrap();
        for (label, mode) in [
            ("embedded_no_ckpt", 0u8),
            ("embedded_with_ckpt", 1u8),
            ("persistent_no_ckpt", 2u8),
            ("persistent_with_ckpt", 3u8),
            ("bounded_with_ckpt", 4u8),
        ] {
            let path = dir.path().join(format!("{label}.rdb"));
            let open_opts = || match mode {
                0 | 1 => RedDBOptions::embedded_single_file(&path).unwrap(),
                2 | 3 => RedDBOptions::persistent(&path),
                _ => bounded_opts(&path, 64),
            };
            let rt = RedDBRuntime::with_options(open_opts()).unwrap();
            rt.exec("CREATE TABLE bench (id INTEGER PRIMARY KEY, grp INTEGER, val DOUBLE, payload TEXT)");
            for batch in 0..20 {
                insert_vals(
                    &rt,
                    "bench (id, grp, val, payload)",
                    (0..100).map(|j| {
                        let id = batch * 100 + j + 1;
                        format!("({id}, {}, {}.5, 'payload-{id}')", id % 32, id)
                    }),
                );
            }
            if matches!(mode, 1 | 3 | 4) {
                rt.checkpoint().unwrap();
            }
            let query = "SELECT id, grp, val, payload FROM bench WHERE id = $1";
            let verify = |phase: &str, runtime: &RedDBRuntime| -> f64 {
                let res = runtime
                    .try_fast_param_indexed_lookup(query, &[vi(42)])
                    .unwrap_or_else(|| panic!("{label} {phase}"))
                    .unwrap();
                assert_row1(
                    &res,
                    &[
                        ("id", vi(42)),
                        ("grp", vi(42 % 32)),
                        ("val", Value::Float(42.5)),
                        ("payload", vt("payload-42")),
                    ],
                );
                let lit = runtime
                    .try_fast_literal_indexed_lookup(
                        "SELECT id, grp, val, payload FROM bench WHERE id = 77",
                    )
                    .unwrap_or_else(|| panic!("{label} {phase}"))
                    .unwrap();
                assert_col(&lit, "id", &vi(77));
                assert_col(&lit, "grp", &vi(77 % 32));
                let t0 = std::time::Instant::now();
                for _ in 0..100 {
                    assert_row1(
                        &runtime.exec_params(query, &[vi(1)]),
                        &[("id", vi(1)), ("grp", vi(1))],
                    );
                }
                let us = t0.elapsed().as_micros() as f64 / 100.0;
                eprintln!("B44 [{label}:{phase}] us={us:.1} fast_hit=true");
                us
            };
            let before_us = verify("before", &rt);
            drop(rt);
            let reopened = RedDBRuntime::with_options(open_opts()).unwrap();
            if matches!(mode, 0 | 1 | 2) {
                let mgr = reopened.db().store().get_collection("bench").unwrap();
                let declared = mgr.column_schema().unwrap();
                assert_eq!(declared.as_slice(), &["id", "grp", "val", "payload"]);
                let mut checked = 0usize;
                mgr.for_each_entity(|entity| {
                    if let Some(row) = entity.data.as_row() {
                        assert!(row.named.is_none());
                        assert!(row
                            .schema
                            .as_ref()
                            .is_some_and(|s| Arc::ptr_eq(s, &declared)));
                        checked += 1;
                    }
                    checked < 16
                });
                assert_eq!(checked, 16);
            }
            let after_us = verify("after", &reopened);
            let upd = reopened
                .try_fast_param_update(
                    "UPDATE bench SET grp = $1 WHERE id = $2",
                    &[vi(999), vi(42)],
                )
                .unwrap_or_else(|| panic!("{label}"))
                .unwrap();
            assert_eq!(upd.affected_rows, 1);
            let after_upd = fast_pt(&reopened, query, vi(42));
            assert_col(&after_upd, "grp", &vi(999));
            assert_col(&after_upd, "val", &Value::Float(42.5));
            assert_col(&after_upd, "payload", &vt("payload-42"));
            eprintln!("B44 [{label}] before={before_us:.1}us after={after_us:.1}us");
        }
    }
    #[test]
    fn m14_published_single_pass_point_read_eliminates_duplicate_primary_btree_lookup() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m14_part2_published.rdb");
        {
            let rt = RedDBRuntime::with_options(bounded_opts(&path, 64)).unwrap();
            rt.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, payload TEXT)");
            rt.exec("CREATE INDEX idx_items_grp ON items USING HASH (grp)");
            for batch in 0..12 {
                insert_vals(
                    &rt,
                    "items (id, grp, payload)",
                    (0..100).map(|j| {
                        let id = batch * 100 + j + 1;
                        let grp = if id <= 12 { 9000 } else { (id - 13) / 4 + 1 };
                        format!("({id}, {grp}, 'item-payload-{id:04}')")
                    }),
                );
            }
            rt.exec_params(
                "INSERT INTO items (id, grp, payload) VALUES ($1, $2, $3)",
                &[vi(5000), vi(5000), vt("Z".repeat(80 * 1024))],
            );
            rt.checkpoint().unwrap();
        }
        let rt = Arc::new(RedDBRuntime::with_options(bounded_opts(&path, 64)).unwrap());
        let pk_sql = "SELECT id, grp, payload FROM items WHERE id = $1";
        let grp_sql = "SELECT id, grp, payload FROM items WHERE grp = $1";
        assert_row1(&fast_pt(&rt, pk_sql, vi(420)), &[("id", vi(420))]);
        let (fast_res, fast_metrics) =
            reddb_engine::storage::scan_metrics::capture(|| fast_pt(&rt, pk_sql, vi(420)));
        assert_row1(&fast_res, &[("payload", vt("item-payload-0420"))]);
        let manager = rt.db().store().get_collection("items").unwrap();
        let pk_idx_name = rt
            .index_store_ref()
            .find_hash_index_for_column("items", "id")
            .unwrap()
            .hash_lookup_name()
            .to_string();
        let pk_handle = rt
            .index_store_ref()
            .hash
            .index_handle("items", &pk_idx_name)
            .unwrap();
        let (_, double_probe_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            let ids = pk_handle
                .lookup_owned_direct(&420i64.to_le_bytes())
                .unwrap();
            assert_eq!(ids.len(), 1);
            assert_eq!(
                manager.try_get(ids[0], usize::MAX).unwrap().unwrap().id,
                ids[0]
            );
        });
        eprintln!(
            "M-14 Part 2 published PK logical_page_reads: single_pass={} vs double_probe={}",
            fast_metrics.logical_page_reads, double_probe_metrics.logical_page_reads
        );
        assert!(fast_metrics.logical_page_reads < double_probe_metrics.logical_page_reads);
        let big_res = fast_pt(&rt, pk_sql, vi(5000));
        assert_len(&big_res, 1);
        assert_eq!(
            big_res.result.records[0]
                .get("payload")
                .and_then(|v| match v {
                    Value::Text(s) => Some(s.len()),
                    _ => None,
                }),
            Some(80 * 1024)
        );
        assert_len(&fast_pt(&rt, pk_sql, vi(999_999)), 0);
        assert_len(&fast_pt(&rt, grp_sql, vi(10)), 4);
        assert_len(&fast_pt(&rt, grp_sql, vi(9000)), 12);
        rt.exec("UPDATE items SET payload = 'updated-420' WHERE id = 420");
        rt.exec("DELETE FROM items WHERE id = 421");
        rt.exec("INSERT INTO items (id, grp, payload) VALUES (6000, 10, 'new-6000')");
        assert_col(
            &fast_pt(&rt, pk_sql, vi(420)),
            "payload",
            &vt("updated-420"),
        );
        assert_len(&fast_pt(&rt, pk_sql, vi(421)), 0);
        assert_len(&fast_pt(&rt, grp_sql, vi(10)), 5);
        let rt_r = Arc::clone(&rt);
        run_parallel(8, false, true, move |tid| {
            for i in 0..200i64 {
                let id = ((tid as i64 * 131 + i * 7) % 1000) + 1;
                if id == 420 || id == 421 {
                    continue;
                }
                assert_row1(&fast_pt(&rt_r, pk_sql, vi(id)), &[("id", vi(id))]);
            }
        });
    }
    #[test]
    fn b72a_txn_prepared_insert_hits_fast_path_persists_and_enforces_mvcc() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b72a_txn_fast_insert.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&db_path).unwrap())
            .unwrap();
        rt.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, val TEXT, n INTEGER NOT NULL)");
        let sql = "INSERT INTO items (id, tag, val, n) VALUES ($1, $2, $3, $4)";
        let ins_range = |r: &RedDBRuntime, range: std::ops::RangeInclusive<i64>| {
            for i in range {
                assert_fast(
                    &r.exec_params(
                        sql,
                        &[
                            vi(i),
                            vt(format!("key-{i:03}")),
                            vt(format!("val-{i:03}")),
                            vi(i * 10),
                        ],
                    ),
                    1,
                );
            }
        };
        reset_fast_param_insert_test_counters();
        rt.exec("BEGIN");
        ins_range(&rt, 1..=100);
        assert_eq!(fast_param_insert_test_counters(), (100, 100));
        assert_cnt(&rt, "items", 100);
        assert_row1(
            &rt.exec("SELECT tag, val, n FROM items WHERE id = 57"),
            &[("tag", vt("key-057")), ("n", vi(570))],
        );
        let prev_conn = super::mvcc::current_connection_id();
        super::mvcc::set_current_connection_id(prev_conn.wrapping_add(777));
        assert_cnt(&rt, "items", 0);
        super::mvcc::set_current_connection_id(prev_conn);
        rt.exec("COMMIT");
        rt.checkpoint().unwrap();
        drop(rt);
        let rt2 = RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&db_path).unwrap())
            .unwrap();
        let after_reopen = rt2.exec("SELECT COUNT(*) AS n, SUM(n) AS total FROM items");
        assert_col(&after_reopen, "n", &vi(100));
        assert_col(&after_reopen, "total", &vi(50_500));
        reset_fast_param_insert_test_counters();
        rt2.exec("BEGIN");
        ins_range(&rt2, 101..=200);
        assert!(rt2
            .execute_query_with_params(sql, &[vi(10), vt("dup-cold"), vt("dup-cold"), vi(0)])
            .is_err());
        assert_eq!(fast_param_insert_test_counters(), (101, 101));
        rt2.exec("COMMIT");
        assert_cnt(&rt2, "items", 200);
    }
    #[test]
    fn b72a_txn_prepared_insert_pk_conflict_rollback_savepoint_and_readonly() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE entries (id INTEGER PRIMARY KEY, code TEXT NOT NULL, val INTEGER NOT NULL)");
        let sql = "INSERT INTO entries (id, code, val) VALUES ($1, $2, $3)";
        reset_fast_param_insert_test_counters();
        rt.exec("BEGIN");
        for i in 1..=49i64 {
            assert_eq!(
                rt.exec_params(sql, &[vi(i), vt(format!("c-{i}")), vi(i)])
                    .engine,
                "runtime-dml-fast"
            );
        }
        assert_uniq_err(
            &rt.execute_query_with_params(sql, &[vi(10), vt("dup-10"), vi(999)])
                .unwrap_err(),
        );
        assert_cnt(&rt, "entries", 49);
        let row10 = rt.exec("SELECT code, val FROM entries WHERE id = 10");
        assert_col(&row10, "code", &vt("c-10"));
        assert_col(&row10, "val", &vi(10));
        assert_eq!(fast_param_insert_test_counters(), (50, 50));
        rt.exec("ROLLBACK");
        assert_cnt(&rt, "entries", 0);
        rt.exec("BEGIN");
        rt.exec_params(sql, &[vi(10), vt("kept-10"), vi(100)]);
        rt.exec("SAVEPOINT sp_a");
        rt.exec_params(sql, &[vi(20), vt("discarded-20"), vi(200)]);
        rt.exec("ROLLBACK TO SAVEPOINT sp_a");
        rt.exec_params(sql, &[vi(20), vt("kept-20"), vi(202)]);
        rt.exec("COMMIT");
        let rows = rt.exec("SELECT id, code, val FROM entries ORDER BY id");
        assert_len(&rows, 2);
        assert_eq!(rows.result.records[0].get("code"), Some(&vt("kept-10")));
        assert_eq!(rows.result.records[1].get("code"), Some(&vt("kept-20")));
        assert_eq!(rows.result.records[1].get("val"), Some(&vi(202)));
        rt.exec("BEGIN READ ONLY");
        let ro_err = rt
            .execute_query_with_params(sql, &[vi(30), vt("ro"), vi(30)])
            .unwrap_err();
        assert!(
            matches!(ro_err, RedDBError::ReadOnly(_))
                || ro_err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("read-only")
        );
        rt.exec("ROLLBACK");
    }
    #[test]
    fn prepared_insert_moves_an_owned_identity_row_only_after_the_plan_matches() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE owned_rows (id INTEGER PRIMARY KEY, val TEXT)");
        let (_, token) = rt
            .resolve_prepared_fast_insert_token("INSERT INTO owned_rows (id, val) VALUES ($1, $2)")
            .unwrap();
        let mut row = std::borrow::Cow::Owned(vec![vi(1), vt("first")]);
        rt.exec("BEGIN");
        assert_eq!(
            rt.try_execute_prepared_fast_insert_binds(token.as_ref(), &mut row)
                .unwrap()
                .unwrap(),
            1
        );
        assert!(row.is_empty());
        rt.exec("COMMIT");
        assert_col(&rt.exec("SELECT val FROM owned_rows"), "val", &vt("first"));
        rt.exec("ALTER TABLE owned_rows ADD COLUMN extra INTEGER");
        let mut next = std::borrow::Cow::Owned(vec![vi(2), vt("second")]);
        assert!(rt
            .try_execute_prepared_fast_insert_binds(token.as_ref(), &mut next)
            .is_none());
        assert_eq!(next.as_ref(), &[vi(2), vt("second")]);
    }
    #[test]
    fn prepared_insert_batch_commits_columnar_and_rejects_duplicates_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let opts = crate::RedDBOptions::persistent(dir.path().join("batch_col.rdb"))
            .with_auto_checkpoint(0);
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            rt.exec("CREATE TABLE batch_col (id INTEGER PRIMARY KEY, val TEXT NOT NULL)");
            let sql = "INSERT INTO batch_col (id, val) VALUES ($1, $2)";
            let (_, token) = rt.resolve_prepared_fast_insert_token(sql).unwrap();

            // Standalone columnar batch moves owned rows and persists them.
            let mut rows = vec![
                vec![vi(1), vt("a")],
                vec![vi(2), vt("b")],
                vec![vi(3), vt("c")],
            ];
            assert_eq!(
                rt.try_execute_prepared_fast_insert_batch(token.as_ref(), &mut rows)
                    .unwrap()
                    .unwrap(),
                3
            );
            assert!(rows.is_empty());

            // Intra-batch duplicate rejects without inserting earlier rows in the batch.
            let mut intra_dup = vec![vec![vi(4), vt("d")], vec![vi(4), vt("dup")]];
            assert!(rt
                .try_execute_prepared_fast_insert_batch(token.as_ref(), &mut intra_dup)
                .unwrap()
                .is_err());

            // Duplicate against existing row rejects without inserting earlier rows in the batch.
            let mut existing_dup = vec![vec![vi(5), vt("e")], vec![vi(2), vt("dup")]];
            assert!(rt
                .try_execute_prepared_fast_insert_batch(token.as_ref(), &mut existing_dup)
                .unwrap()
                .is_err());

            // Nested transaction batch works and respects savepoint rollback.
            rt.exec("BEGIN");
            let mut tx_rows = vec![vec![vi(6), vt("f")], vec![vi(7), vt("g")]];
            assert_eq!(
                rt.try_execute_prepared_fast_insert_batch(token.as_ref(), &mut tx_rows)
                    .unwrap()
                    .unwrap(),
                2
            );
            rt.exec("SAVEPOINT sp_batch");
            let mut sp_rows = vec![vec![vi(8), vt("h")], vec![vi(9), vt("i")]];
            assert_eq!(
                rt.try_execute_prepared_fast_insert_batch(token.as_ref(), &mut sp_rows)
                    .unwrap()
                    .unwrap(),
                2
            );
            rt.exec("ROLLBACK TO SAVEPOINT sp_batch");
            rt.exec("RELEASE SAVEPOINT sp_batch");
            rt.exec("COMMIT");

            // Session read-only declines fast batch without touching rows.
            {
                let _ro = crate::runtime::execution_context::SessionReadOnlyGuard::install(true);
                let mut ro_rows = vec![vec![vi(10), vt("ro")]];
                assert!(rt
                    .try_execute_prepared_fast_insert_batch(token.as_ref(), &mut ro_rows)
                    .is_none());
                assert_eq!(ro_rows.len(), 1);
            }
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let res = rt.exec("SELECT id, val FROM batch_col ORDER BY id");
        let ids: Vec<i64> = res
            .result
            .records
            .iter()
            .map(|r| match r.get("id") {
                Some(Value::Integer(n)) => *n,
                other => panic!("unexpected id: {other:?}"),
            })
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 6, 7]);
    }
    #[test]
    fn prepared_fast_get_borrowed_supports_autocommit_and_sql_transactions() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE tx_get (id INTEGER PRIMARY KEY, val TEXT)");
        rt.exec("INSERT INTO tx_get (id, val) VALUES (1, 'one'), (2, 'two')");
        let sql = "SELECT id, val FROM tx_get WHERE id = $1";
        let (_, token) = rt.resolve_prepared_fast_select_token(sql).unwrap().unwrap();

        // Autocommit hit and miss.
        let mut got = None;
        let hit = rt
            .try_visit_prepared_fast_get_token::<()>(
                token.as_ref(),
                &vi(1),
                sql,
                false,
                |_, vals| {
                    got = Some(vals.iter().map(|v| (*v).clone()).collect::<Vec<_>>());
                    Ok(())
                },
            )
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(hit);
        assert_eq!(got, Some(vec![vi(1), vt("one")]));
        let miss = rt
            .try_visit_prepared_fast_get_token::<()>(token.as_ref(), &vi(99), sql, false, |_, _| {
                panic!("miss should not invoke callback")
            })
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!miss);

        // Inside SQL transaction: counts telemetry, sees committed rows, declines after dirty write.
        rt.exec("BEGIN");
        let before = rt.query_latency_rollup().count;
        let mut tx_got = None;
        let tx_hit = rt
            .try_visit_prepared_fast_get_token::<()>(
                token.as_ref(),
                &vi(2),
                sql,
                true,
                |_, vals| {
                    tx_got = Some(vals.iter().map(|v| (*v).clone()).collect::<Vec<_>>());
                    Ok(())
                },
            )
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(tx_hit);
        assert_eq!(tx_got, Some(vec![vi(2), vt("two")]));
        assert_eq!(rt.query_latency_rollup().count, before + 1);

        rt.exec("UPDATE tx_get SET val = 'updated' WHERE id = 2");
        let before_dirty = rt.query_latency_rollup().count;
        assert!(rt
            .try_visit_prepared_fast_get_token::<()>(token.as_ref(), &vi(2), sql, true, |_, _| {
                Ok(())
            })
            .is_none());
        assert_eq!(rt.query_latency_rollup().count, before_dirty);

        // Calling autocommit fast path while a SQL transaction is active must decline without on_row.
        assert!(rt
            .try_visit_prepared_fast_get_token::<()>(token.as_ref(), &vi(1), sql, false, |_, _| {
                panic!("autocommit fast get must decline while a SQL transaction is active")
            })
            .is_none());
        assert!(rt
            .try_execute_prepared_fast_get_token(token.as_ref(), &vi(1))
            .is_none());
        rt.exec("ROLLBACK");

        // Integrity tombstones must decline both autocommit and transactional fast gets before on_row.
        rt.record_integrity_tombstone("tx_get", 0, u64::MAX)
            .unwrap();
        assert!(rt
            .try_visit_prepared_fast_get_token::<()>(token.as_ref(), &vi(1), sql, false, |_, _| {
                panic!("tombstoned autocommit fast get must not invoke callback")
            })
            .is_none());
        assert!(rt
            .try_execute_prepared_fast_get_token(token.as_ref(), &vi(1))
            .is_none());
        rt.exec("BEGIN");
        assert!(rt
            .try_visit_prepared_fast_get_token::<()>(token.as_ref(), &vi(1), sql, true, |_, _| {
                panic!("tombstoned transactional fast get must not invoke callback")
            })
            .is_none());
        rt.exec("ROLLBACK");

        // max_result_bytes must disable both autocommit and transactional fast gets.
        let limited = RedDBRuntime::with_pool_and_limits(
            crate::RedDBOptions::in_memory(),
            crate::ConnectionPoolConfig::default(),
            crate::runtime::resource_limits::ResourceLimits {
                max_result_bytes: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        limited.exec("CREATE TABLE tx_get (id INTEGER PRIMARY KEY, val TEXT)");
        limited.exec("INSERT INTO tx_get (id, val) VALUES (1, 'one')");
        let (_, limited_token) = limited
            .resolve_prepared_fast_select_token(sql)
            .unwrap()
            .unwrap();
        assert!(limited
            .try_visit_prepared_fast_get_token::<()>(
                limited_token.as_ref(),
                &vi(1),
                sql,
                false,
                |_, _| panic!("max_result_bytes must decline autocommit fast get"),
            )
            .is_none());
        assert!(limited
            .try_execute_prepared_fast_get_token(limited_token.as_ref(), &vi(1))
            .is_none());
        limited.exec("BEGIN");
        assert!(limited
            .try_visit_prepared_fast_get_token::<()>(
                limited_token.as_ref(),
                &vi(1),
                sql,
                true,
                |_, _| panic!("max_result_bytes must decline transactional fast get"),
            )
            .is_none());
        limited.exec("ROLLBACK");
    }
    #[test]
    fn b72a_txn_prepared_insert_schema_change_invalidation_negative_control() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE drift (id INTEGER PRIMARY KEY, val TEXT NOT NULL)");
        let sql = "INSERT INTO drift (id, val) VALUES ($1, $2)";
        reset_fast_param_insert_test_counters();
        rt.exec("BEGIN");
        assert_eq!(
            rt.exec_params(sql, &[vi(1), vt("ok")]).engine,
            "runtime-dml-fast"
        );
        rt.exec("COMMIT");
        assert_eq!(fast_param_insert_test_counters(), (1, 1));
        rt.exec("ALTER TABLE drift ADD COLUMN extra INTEGER DEFAULT 77");
        reset_fast_param_insert_test_counters();
        rt.exec("BEGIN");
        assert_eq!(
            rt.exec_params(sql, &[vi(2), vt("after-alter")]).engine,
            "runtime-dml-fast"
        );
        rt.exec("COMMIT");
        assert_eq!(fast_param_insert_test_counters(), (1, 1));
        assert_row1(
            &rt.exec("SELECT id, val, extra FROM drift WHERE id = 2"),
            &[("val", vt("after-alter")), ("extra", vi(77))],
        );
        rt.exec("DROP TABLE drift");
        rt.exec("CREATE TABLE drift (id INTEGER PRIMARY KEY, val INTEGER NOT NULL UNIQUE)");
        rt.exec("BEGIN");
        assert!(rt
            .execute_query_with_params(sql, &[vi(1), vt("not-an-integer")])
            .is_err());
        rt.exec_params(sql, &[vi(1), vi(42)]);
        assert!(rt.execute_query_with_params(sql, &[vi(2), vi(42)]).is_err());
        rt.exec("COMMIT");
        assert_row1(&rt.exec("SELECT id, val FROM drift"), &[("val", vi(42))]);
    }
    #[test]
    fn prepared_fast_get_returns_only_unique_rows_and_declines_stale_tokens() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE get_rows (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)");
        rt.exec("CREATE INDEX by_grp ON get_rows (grp) USING HASH");
        rt.exec("INSERT INTO get_rows (id, grp, val) VALUES (1, 7, 'one'), (2, 7, 'two')");
        let resolve = |sql| {
            rt.resolve_prepared_fast_select_token(sql)
                .unwrap()
                .unwrap()
                .1
        };
        let unique = resolve("SELECT val AS label, id FROM get_rows WHERE id = $1 LIMIT 1");
        let get = |id| rt.try_execute_prepared_fast_get_token(unique.as_ref(), &vi(id));
        let (columns, row) = get(2).unwrap().unwrap();
        assert_eq!(&*columns[0], "label");
        assert_eq!(&*columns[1], "id");
        assert_eq!(row, Some(vec![vt("two"), vi(2)]));
        assert_eq!(get(3).unwrap().unwrap().1, None);
        let multi = resolve("SELECT id FROM get_rows WHERE grp = $1");
        assert!(rt
            .try_execute_prepared_fast_get_token(multi.as_ref(), &vi(7))
            .is_none());
        assert_eq!(
            rt.try_execute_prepared_fast_select_token(multi.as_ref(), &[vi(7)])
                .unwrap()
                .unwrap()
                .1
                .len(),
            2
        );
        assert!(RedDBRuntime::mem()
            .try_execute_prepared_fast_get_token(unique.as_ref(), &vi(2))
            .is_none());
        rt.exec("ALTER TABLE get_rows ADD COLUMN n INTEGER DEFAULT 0");
        assert!(get(2).is_none());
    }

    #[test]
    fn b80a_document_fast_point_lookup_and_token_guards() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE DOCUMENT items_doc");
        rt.exec(r#"INSERT INTO items_doc DOCUMENT VALUES ({"doc_id":"a1","region":"us","score":10,"meta":{"id":"m1","tier":"gold"}})"#);
        rt.exec(r#"INSERT INTO items_doc DOCUMENT VALUES ({"doc_id":"a2","region":"eu","score":20,"meta":{"id":"m2","tier":"silver"}})"#);
        rt.exec("CREATE INDEX idx_items_doc_id ON items_doc (doc_id) USING HASH");
        rt.exec("CREATE INDEX idx_items_meta_id ON items_doc (meta.id)");
        reset_fast_point_lookup_test_counters();
        let sql =
            "SELECT doc_id, region, score, meta.tier, missing FROM items_doc WHERE doc_id = $1";
        let run_tok = |q: &str, p: Value, exp_cols: &[&str], exp_rows: Vec<Vec<Value>>| {
            let (epoch, token) = rt.resolve_prepared_fast_select_token(q).unwrap().unwrap();
            assert_eq!(epoch, rt.ddl_epoch());
            let (cols, rows, is_doc) = rt
                .try_execute_prepared_fast_select_token(token.as_ref(), &[p])
                .unwrap()
                .unwrap();
            assert!(is_doc);
            assert_eq!(
                cols.iter().map(AsRef::as_ref).collect::<Vec<&str>>(),
                exp_cols
            );
            assert_eq!(rows, exp_rows);
            token
        };
        let token = run_tok(
            sql,
            vt("a1"),
            &["doc_id", "region", "score", "meta.tier", "missing"],
            vec![vec![vt("a1"), vt("us"), vi(10), vt("gold"), Value::Null]],
        );
        assert_eq!(fast_point_lookup_test_counters(), (1, 1));
        run_tok(
            "SELECT doc_id, meta.tier AS tier FROM items_doc WHERE meta.id = $1",
            vt("m2"),
            &["doc_id", "tier"],
            vec![vec![vt("a2"), vt("silver")]],
        );
        assert_eq!(fast_point_lookup_test_counters(), (2, 2));
        assert_row1(&rt.exec_params(sql, &[vt("a2")]), &[("region", vt("eu"))]);
        assert_eq!(fast_point_lookup_test_counters(), (3, 3));
        rt.exec("DROP INDEX idx_items_doc_id ON items_doc");
        assert!(rt
            .try_execute_prepared_fast_select_token(token.as_ref(), &[vt("a1")])
            .is_none());
        assert!(rt
            .resolve_prepared_fast_select_token(sql)
            .unwrap()
            .is_none());
        rt.exec("CREATE TABLE pii_guard (id INTEGER PRIMARY KEY, email TEXT MASKED WITH EMAIL)");
        rt.exec("INSERT INTO pii_guard (id, email) VALUES (1, 'bob@example.com')");
        assert!(rt
            .resolve_prepared_fast_select_token("SELECT id, email FROM pii_guard WHERE id = $1")
            .unwrap()
            .is_none());
        super::execution_context::set_anonymous_request(true);
        let masked_res = rt.exec_params("SELECT id, email FROM pii_guard WHERE id = $1", &[vi(1)]);
        super::execution_context::set_anonymous_request(false);
        assert_ne!(
            masked_res.result.records[0].get("email"),
            Some(&vt("bob@example.com"))
        );
    }

    #[test]
    fn b114a_swar_literal_scan_matches_reference_across_720_cases() {
        let ref_find = |b: &[u8], s: usize| {
            b[s..]
                .iter()
                .position(|&c| c == b'\'' || c == b'\\')
                .map(|o| s + o)
        };
        let mut swar_cases = 0usize;
        for len in 0..=40usize {
            for pos in 0..=len {
                for tb in [b'\'', b'\\'] {
                    let mut buf = vec![b'a'; len];
                    if pos < len {
                        buf[pos] = tb;
                    }
                    if pos + 3 < len {
                        buf[pos + 3] = if tb == b'\'' { b'\\' } else { b'\'' };
                    }
                    for start in 0..=len.min(9) {
                        assert_eq!(
                            find_quote_or_backslash_swar(&buf, start),
                            ref_find(&buf, start)
                        );
                        swar_cases += 1;
                    }
                }
            }
        }
        assert!(swar_cases > 720);
        let mut parse_cases = 0usize;
        for p in [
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
        ] {
            for m in [
                "",
                "''",
                "''''",
                "a''b",
                "café''東京''🚀",
                "plain_payload_0123456789",
                "''''''",
                "o''clock",
            ] {
                for s in ["", "z", "é", "中", "🎉", "tail12345678"] {
                    let raw = format!("{p}{m}{s}");
                    let exp = raw.replace("''", "'");
                    let sql = format!("INSERT INTO items (id, body, score, ok, opt) VALUES (42, '{raw}', 3.5, TRUE, NULL), (-7, '{raw}', -1.25e2, FALSE, NULL)");
                    let parsed =
                        parse_fast_literal_batch_insert(&sql).unwrap_or_else(|| panic!("{raw}"));
                    assert_eq!(parsed.table, "items");
                    assert_eq!(parsed.columns, ["id", "body", "score", "ok", "opt"]);
                    assert_eq!(
                        parsed.rows,
                        vec![
                            vec![
                                vi(42),
                                vt(exp.as_str()),
                                Value::Float(3.5),
                                Value::Boolean(true),
                                Value::Null
                            ],
                            vec![
                                vi(-7),
                                vt(exp.as_str()),
                                Value::Float(-125.0),
                                Value::Boolean(false),
                                Value::Null
                            ],
                        ]
                    );
                    parse_cases += 1;
                }
            }
        }
        assert!(parse_cases >= 576);
        for offset in [0usize, 1, 7, 8, 9, 4095, 4096, 8184, 8191] {
            let mut body = "a".repeat(8192);
            body.insert_str(offset, "''🚀東京''");
            let parsed = parse_fast_literal_batch_insert(&format!(
                "INSERT INTO big (id, payload) VALUES (1, '{body}')"
            ))
            .unwrap();
            assert_eq!(parsed.rows[0][1], vt(body.replace("''", "'")));
            parse_cases += 1;
        }
        for pad in 0..=24usize {
            for pq in [false, true] {
                let sql = format!(
                    "INSERT INTO esc (id, body) VALUES (1, '{}{}\\n_tail')",
                    "q".repeat(pad),
                    if pq { "''" } else { "" }
                );
                assert!(parse_fast_literal_batch_insert(&sql).is_none());
                parse_cases += 1;
            }
        }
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
            assert!(parse_fast_literal_batch_insert(bad).is_none());
            parse_cases += 1;
        }
        assert!(parse_cases >= 640);
    }
    #[test]
    fn prepared_fast_update_token_executes_and_invalidates_on_ddl_tx_and_rls() {
        let rt = RedDBRuntime::mem();
        let sql = "UPDATE upd_tok SET val = $1, score = score + $2 WHERE id = $3";
        // Before the table exists, resolution returns Ok(None) (no table contract yet).
        assert!(rt
            .resolve_prepared_fast_update_token(sql)
            .expect("resolve before create")
            .is_none());

        rt.exec("CREATE TABLE upd_tok (id BIGINT PRIMARY KEY, val TEXT NOT NULL, score BIGINT NOT NULL)");
        rt.exec("INSERT INTO upd_tok (id, val, score) VALUES (1, 'v1', 10), (2, 'v2', 20)");
        let (epoch, token) = rt
            .resolve_prepared_fast_update_token(sql)
            .expect("resolve ok")
            .expect("eligible fast update token");
        assert_eq!(epoch, rt.ddl_epoch());

        let affected = rt
            .try_execute_prepared_fast_update_token(token.as_ref(), &[vt("v1-fast"), vb(5), vb(1)])
            .expect("fast update hit")
            .expect("fast update ok");
        assert_eq!(affected, 1);
        assert_row1(
            &rt.exec("SELECT val, score FROM upd_tok WHERE id = 1"),
            &[("val", vt("v1-fast")), ("score", vb(15))],
        );

        // Missing PK safely falls back (returns None).
        assert!(rt
            .try_execute_prepared_fast_update_token(
                token.as_ref(),
                &[vt("missing"), vb(1), vb(999)],
            )
            .is_none());

        // Inside active transaction, token safely falls back (returns None).
        rt.exec("BEGIN");
        assert!(rt
            .try_execute_prepared_fast_update_token(token.as_ref(), &[vt("in-tx"), vb(1), vb(1)],)
            .is_none());
        rt.exec("ROLLBACK");

        // DDL epoch bump invalidates the old token; re-resolving succeeds and hits on matching schema.
        rt.exec("CREATE TABLE unrelated_ddl (id INTEGER PRIMARY KEY)");
        assert!(rt
            .try_execute_prepared_fast_update_token(token.as_ref(), &[vt("stale"), vb(1), vb(1)])
            .is_none());
        let (new_epoch, fresh_token) = rt
            .resolve_prepared_fast_update_token(sql)
            .expect("re-resolve ok")
            .expect("eligible after ddl");
        assert_ne!(new_epoch, epoch);
        assert_eq!(
            rt.try_execute_prepared_fast_update_token(
                fresh_token.as_ref(),
                &[vt("v2-fast"), vb(7), vb(2)],
            )
            .expect("fresh token hit")
            .expect("fresh token ok"),
            1
        );
        assert_row1(
            &rt.exec("SELECT val, score FROM upd_tok WHERE id = 2"),
            &[("val", vt("v2-fast")), ("score", vb(27))],
        );

        // ALTER TABLE ADD COLUMN invalidates the previous token and preserves backfilled columns via fallback.
        rt.exec("ALTER TABLE upd_tok ADD COLUMN extra TEXT DEFAULT 'e'");
        assert!(rt
            .try_execute_prepared_fast_update_token(
                fresh_token.as_ref(),
                &[vt("stale-alter"), vb(1), vb(2)],
            )
            .is_none());
        rt.exec_params(sql, &[vt("v2-alter"), vb(3), vb(2)]);
        assert_row1(
            &rt.exec("SELECT val, score, extra FROM upd_tok WHERE id = 2"),
            &[
                ("val", vt("v2-alter")),
                ("score", vb(30)),
                ("extra", vt("e")),
            ],
        );

        // Enabling RLS blocks token execution and re-resolution.
        rt.exec("CREATE POLICY p_upd ON upd_tok FOR ALL USING (id = 1)");
        rt.exec("ALTER TABLE upd_tok ENABLE ROW LEVEL SECURITY");
        assert!(rt
            .try_execute_prepared_fast_update_token(
                fresh_token.as_ref(),
                &[vt("rls"), vb(1), vb(1)],
            )
            .is_none());
        assert!(rt
            .resolve_prepared_fast_update_token(sql)
            .expect("resolve under rls")
            .is_none());
    }

    #[test]
    fn readonly_and_non_dirtying_tx_fast_point_lookup_mvcc_invariants() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        struct ResetConn;
        impl Drop for ResetConn {
            fn drop(&mut self) {
                clear_current_connection_id();
            }
        }
        let _reset = ResetConn;
        let dir = tempfile::tempdir().expect("invariant: tempdir must succeed");
        let mut rt = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join("fast_ro_mvcc.rdb"),
        ))
        .expect("invariant: persistent runtime must open");
        rt.stop_background_tasks_for_test();
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt.exec(
            "CREATE TABLE target (id INTEGER PRIMARY KEY, grp INTEGER, score INTEGER, val TEXT)",
        );
        rt.exec("CREATE INDEX idx_target_grp ON target (grp) USING HASH");
        rt.exec("CREATE INDEX idx_target_grp_score ON target (grp, score) USING BTREE");
        rt.exec("CREATE TABLE other (id INTEGER PRIMARY KEY, val TEXT)");
        for i in 1..=20_i64 {
            rt.exec(&format!(
                "INSERT INTO target (id, grp, score, val) VALUES ({i}, {}, {}, 'v{i}')",
                i % 4,
                i * 10
            ));
        }
        rt.exec("INSERT INTO other (id, val) VALUES (1, 'o1')");
        let pk_param_sql = "SELECT id, val FROM target WHERE id = $1";
        let pk_lit_sql = "SELECT id, val FROM target WHERE id = 5";
        let non_uniq_sql = "SELECT id, val FROM target WHERE grp = $1";
        let in_sql = "SELECT id, val FROM target WHERE id IN (1, 5, 9)";
        let range_sql =
            "SELECT id, score FROM target WHERE grp = $1 AND score BETWEEN $2 AND $3 ORDER BY score LIMIT 3";
        let (_, token) = rt
            .resolve_prepared_fast_select_token(pk_param_sql)
            .expect("invariant: token resolve must succeed")
            .expect("invariant: plan must compile");
        let hits = || FAST_POINT_LOOKUP_HITS.with(|c| c.get());

        // 1a. Verify in-memory int-IN and range-limit fast paths under BEGIN READ ONLY,
        //     unrelated writes, target writes (SI fallback), own writes, and SERIALIZABLE.
        {
            let mem = RedDBRuntime::mem();
            mem.exec(
                "CREATE TABLE target (id BIGINT PRIMARY KEY, grp BIGINT, score BIGINT, val TEXT)",
            );
            mem.exec("CREATE INDEX idx_target_grp ON target (grp) USING HASH");
            mem.exec("CREATE INDEX idx_target_grp_score ON target (grp, score) USING BTREE");
            mem.exec("CREATE TABLE other (id BIGINT PRIMARY KEY, val TEXT)");
            for i in 1..=20_i64 {
                mem.exec(&format!(
                    "INSERT INTO target (id, grp, score, val) VALUES ({i}, {}, {}, 'v{i}')",
                    i % 4,
                    i * 10
                ));
            }
            mem.exec("INSERT INTO other (id, val) VALUES (1, 'o1')");
            set_current_connection_id(91_101);
            mem.exec("BEGIN READ ONLY");
            let r_in = mem
                .try_fast_literal_in_lookup(in_sql)
                .expect("invariant: int-IN fast path must hit in BEGIN READ ONLY")
                .expect("invariant: int-IN execution must succeed");
            assert_eq!(r_in.result.records.len(), 3);
            let r_range = mem
                .try_fast_param_range_limit_lookup(range_sql, &[vi(1), vi(10), vi(200)])
                .expect("invariant: range-limit fast path must hit in BEGIN READ ONLY")
                .expect("invariant: range-limit execution must succeed");
            assert_eq!(r_range.result.records.len(), 3);

            // Unrelated write on `other` must NOT disable int-IN or range-limit on `target`.
            set_current_connection_id(91_102);
            mem.exec("BEGIN");
            mem.exec("UPDATE other SET val = 'dirty' WHERE id = 1");
            set_current_connection_id(91_101);
            assert!(mem.try_fast_literal_in_lookup(in_sql).is_some());
            assert!(mem
                .try_fast_param_range_limit_lookup(range_sql, &[vi(1), vi(10), vi(200)])
                .is_some());
            set_current_connection_id(91_102);
            mem.exec("ROLLBACK");

            // Concurrent delete on `target` after BEGIN READ ONLY forces SI fallback on miss/range.
            set_current_connection_id(91_102);
            mem.exec("DELETE FROM target WHERE id = 5");
            mem.exec("INSERT INTO target (id, grp, score, val) VALUES (99, 1, 15, 'phantom')");
            set_current_connection_id(91_101);
            assert!(mem
                .try_fast_param_range_limit_lookup(range_sql, &[vi(1), vi(10), vi(200)])
                .is_none());
            assert_eq!(mem.exec(in_sql).result.records.len(), 3);
            mem.exec("COMMIT");

            // SERIALIZABLE stays excluded from int-IN and range-limit fast paths.
            set_current_connection_id(91_103);
            mem.exec("BEGIN ISOLATION LEVEL SERIALIZABLE");
            assert!(mem.try_fast_literal_in_lookup(in_sql).is_none());
            assert!(mem
                .try_fast_param_range_limit_lookup(range_sql, &[vi(1), vi(10), vi(200)])
                .is_none());
            mem.exec("COMMIT");
        }

        // 1b. BEGIN READ ONLY on conn A hits fast point lookup (param, literal, token),
        //     keeps batch-insert preparsing disabled in tx,
        //     and does NOT block autocommit fast point lookup on conn B.
        set_current_connection_id(91_001);
        rt.exec("BEGIN READ ONLY");
        assert!(!rt.can_preparse_fast_literal_batch_insert());
        assert!(rt.snapshot_manager().is_idle_for_point_read());
        assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        let before = hits();
        let r_param = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(hits(), before + 1);
        assert_eq!(r_param.result.records.len(), 1);
        assert_eq!(r_param.result.records[0].get("val"), Some(&vt("v5")));

        let before = hits();
        let r_lit = rt.exec(pk_lit_sql);
        assert_eq!(hits(), before + 1);
        assert_eq!(r_lit.result.records[0].get("val"), Some(&vt("v5")));

        let before = hits();
        let (_, tok_rows, _) = rt
            .try_execute_prepared_fast_select_token(token.as_ref(), &[vi(5)])
            .expect("invariant: prepared token must hit in BEGIN READ ONLY")
            .expect("invariant: prepared token execution must succeed");
        assert_eq!(hits(), before + 1);
        assert_eq!(tok_rows, vec![vec![vi(5), vt("v5")]]);

        // Conn B autocommit still hits fast point lookup while conn A holds BEGIN READ ONLY.
        set_current_connection_id(91_002);
        let before = hits();
        let r_b = rt.exec_params(pk_param_sql, &[vi(7)]);
        assert_eq!(hits(), before + 1);
        assert_eq!(r_b.result.records[0].get("val"), Some(&vt("v7")));

        // 2. Active write tx on unrelated `other` does NOT disable fast point lookup on `target`
        //    (for autocommit OR for conn A's BEGIN READ ONLY).
        set_current_connection_id(91_003);
        rt.exec("BEGIN");
        rt.exec("UPDATE other SET val = 'dirty' WHERE id = 1");
        assert!(!rt.snapshot_manager().has_active_real_writers_of("target"));
        assert!(rt.snapshot_manager().has_active_real_writers_of("other"));

        set_current_connection_id(91_002);
        let before = hits();
        let r_auto_miss = rt.exec_params(pk_param_sql, &[vi(999)]);
        assert_eq!(hits(), before + 1);
        assert!(r_auto_miss.result.records.is_empty());
        let before = hits();
        let r_auto_grp = rt.exec_params(non_uniq_sql, &[vi(1)]);
        assert_eq!(hits(), before + 1);
        assert_eq!(r_auto_grp.result.records.len(), 5);

        set_current_connection_id(91_001);
        let before = hits();
        let r_ro_grp = rt.exec_params(non_uniq_sql, &[vi(1)]);
        assert_eq!(hits(), before + 1);
        assert_eq!(r_ro_grp.result.records.len(), 5);

        set_current_connection_id(91_003);
        rt.exec("ROLLBACK");

        // 3. Concurrent write to `target` (UPDATE + DELETE + autocommit INSERT + checkpoint)
        //    while conn A holds BEGIN READ ONLY preserves exact Snapshot Isolation.
        set_current_connection_id(91_002);
        rt.exec("UPDATE target SET val = 'updated-5' WHERE id = 5");
        rt.exec("DELETE FROM target WHERE id = 9");
        rt.exec("INSERT INTO target (id, grp, score, val) VALUES (201, 1, 15, 'phantom')");
        rt.flush().expect("invariant: checkpoint must succeed");

        set_current_connection_id(91_001);
        let si_5 = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(si_5.result.records.len(), 1);
        assert_eq!(si_5.result.records[0].get("val"), Some(&vt("v5")));

        let si_9 = rt.exec_params(pk_param_sql, &[vi(9)]);
        assert_eq!(si_9.result.records.len(), 1);
        assert_eq!(si_9.result.records[0].get("val"), Some(&vt("v9")));

        let si_phantom = rt.exec_params(pk_param_sql, &[vi(201)]);
        assert!(si_phantom.result.records.is_empty());

        let si_grp = rt.exec_params(non_uniq_sql, &[vi(1)]);
        let mut si_grp_ids: Vec<i64> = si_grp
            .result
            .records
            .iter()
            .filter_map(|r| match r.get("id") {
                Some(Value::Integer(n)) => Some(*n),
                _ => None,
            })
            .collect();
        si_grp_ids.sort_unstable();
        assert_eq!(si_grp_ids, vec![1, 5, 9, 13, 17]);

        let si_in = rt.exec(in_sql);
        assert_eq!(si_in.result.records.len(), 3);
        rt.exec("COMMIT");

        // 4. Caller's own write to `target` (including rolled-back savepoint) falls back
        //    and sees own writes / rollback cleanly.
        set_current_connection_id(91_004);
        rt.exec("BEGIN");
        assert!(!rt.can_preparse_fast_literal_batch_insert());
        let before = hits();
        let pre_dirty = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(hits(), before + 1);
        assert_eq!(
            pre_dirty.result.records[0].get("val"),
            Some(&vt("updated-5"))
        );

        rt.exec("UPDATE target SET val = 'own-5' WHERE id = 5");
        let before = hits();
        let own_read = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(hits(), before);
        assert_eq!(own_read.result.records[0].get("val"), Some(&vt("own-5")));

        rt.exec("SAVEPOINT sp1");
        rt.exec("UPDATE target SET val = 'sp-5' WHERE id = 5");
        let sp_read = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(sp_read.result.records[0].get("val"), Some(&vt("sp-5")));
        rt.exec("ROLLBACK TO SAVEPOINT sp1");
        let after_sp = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(after_sp.result.records[0].get("val"), Some(&vt("own-5")));
        rt.exec("ROLLBACK");

        // Savepoint-only write followed by rollback to savepoint under SI must also fall back.
        set_current_connection_id(91_004);
        rt.exec("BEGIN");
        rt.exec("SAVEPOINT sp_only");
        rt.exec("DELETE FROM target WHERE id = 1");
        assert!(rt
            .exec_params(pk_param_sql, &[vi(1)])
            .result
            .records
            .is_empty());
        rt.exec("ROLLBACK TO SAVEPOINT sp_only");
        let restored = rt.exec_params(pk_param_sql, &[vi(1)]);
        assert_eq!(restored.result.records.len(), 1);
        assert_eq!(restored.result.records[0].get("val"), Some(&vt("v1")));
        rt.exec("ROLLBACK");

        // 5. READ COMMITTED sees newly committed writes and hides uncommitted ones.
        set_current_connection_id(91_005);
        rt.exec("BEGIN ISOLATION LEVEL READ COMMITTED");
        let before = hits();
        let rc_first = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(hits(), before + 1);
        assert_eq!(
            rc_first.result.records[0].get("val"),
            Some(&vt("updated-5"))
        );
        set_current_connection_id(91_006);
        rt.exec("BEGIN");
        rt.exec("UPDATE target SET val = 'rc-uncommitted' WHERE id = 5");
        set_current_connection_id(91_005);
        let rc_during = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(
            rc_during.result.records[0].get("val"),
            Some(&vt("updated-5"))
        );
        set_current_connection_id(91_006);
        rt.exec("COMMIT");
        set_current_connection_id(91_005);
        let rc_after = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(
            rc_after.result.records[0].get("val"),
            Some(&vt("rc-uncommitted"))
        );
        rt.exec("COMMIT");

        // 6. Local tenant override disables fast point lookup.
        set_current_connection_id(91_007);
        rt.exec("BEGIN READ ONLY");
        rt.inner
            .transaction_state
            .set_local_tenant(91_007, Some("tenant-x".into()));
        let before = hits();
        let _ = rt.exec_params(pk_param_sql, &[vi(5)]);
        assert_eq!(hits(), before);
        rt.exec("ROLLBACK");

        // 7. SERIALIZABLE stays excluded AND still detects classic write-skew.
        rt.exec("CREATE TABLE ssi_accounts (id INTEGER PRIMARY KEY, bal INTEGER)");
        rt.exec("INSERT INTO ssi_accounts (id, bal) VALUES (1, 100), (2, 100)");
        let ssi_sql = "SELECT id, bal FROM ssi_accounts WHERE id = $1";
        set_current_connection_id(91_010);
        rt.exec("BEGIN ISOLATION LEVEL SERIALIZABLE");
        let before = hits();
        let _ = rt.exec_params(ssi_sql, &[vi(1)]);
        assert_eq!(hits(), before);
        set_current_connection_id(91_011);
        rt.exec("BEGIN ISOLATION LEVEL SERIALIZABLE");
        let before = hits();
        let _ = rt.exec_params(ssi_sql, &[vi(2)]);
        assert_eq!(hits(), before);
        set_current_connection_id(91_010);
        rt.exec("UPDATE ssi_accounts SET bal = 0 WHERE id = 2");
        rt.exec("COMMIT");
        set_current_connection_id(91_011);
        rt.exec("UPDATE ssi_accounts SET bal = 0 WHERE id = 1");
        let skew_err = rt.execute_query("COMMIT");
        assert!(
            skew_err.is_err(),
            "invariant: serializable write-skew must be aborted"
        );
    }

    #[test]
    fn concurrent_writers_preserve_si_under_readonly_fast_point_lookup() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let dir = tempfile::tempdir().expect("invariant: tempdir must succeed");
        let mut rt = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join("fast_ro_conc.rdb"),
        ))
        .expect("invariant: persistent runtime must open");
        rt.stop_background_tasks_for_test();
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt.exec("CREATE TABLE kv_si (id INTEGER PRIMARY KEY, ver INTEGER)");
        for i in 1..=32_i64 {
            rt.exec(&format!("INSERT INTO kv_si (id, ver) VALUES ({i}, 0)"));
        }
        rt.flush().expect("invariant: initial flush must succeed");
        let stop = Arc::new(AtomicBool::new(false));
        let writer_rt = rt.clone();
        let writer_stop = Arc::clone(&stop);
        let writer = spawn_big(move || {
            set_current_connection_id(92_000);
            let mut round = 1_i64;
            while !writer_stop.load(Ordering::Relaxed) {
                let id = (round % 32) + 1;
                writer_rt.exec(&format!("UPDATE kv_si SET ver = {round} WHERE id = {id}"));
                if round % 16 == 0 {
                    let _ = writer_rt.flush();
                }
                round += 1;
            }
            clear_current_connection_id();
        });
        let reader_handles: Vec<_> = (0..2_u64)
            .map(|idx| {
                let r_rt = rt.clone();
                spawn_big(move || {
                    set_current_connection_id(92_100 + idx);
                    let sql = "SELECT id, ver FROM kv_si WHERE id = $1";
                    for iter in 0..80_i64 {
                        let key = (iter % 32) + 1;
                        r_rt.exec("BEGIN READ ONLY");
                        let first = r_rt.exec_params(sql, &[vi(key)]);
                        std::thread::yield_now();
                        let second = r_rt.exec_params(sql, &[vi(key)]);
                        r_rt.exec("COMMIT");
                        assert_eq!(first.result.records.len(), 1);
                        assert_eq!(second.result.records.len(), 1);
                        assert_eq!(
                            first.result.records[0].get("ver"),
                            second.result.records[0].get("ver"),
                            "snapshot isolation broken across two fast point reads in one BEGIN READ ONLY"
                        );
                    }
                    clear_current_connection_id();
                })
            })
            .collect();
        for h in reader_handles {
            h.join().expect("invariant: reader thread must not panic");
        }
        stop.store(true, Ordering::Relaxed);
        writer
            .join()
            .expect("invariant: writer thread must not panic");
    }

    #[test]
    fn non_unique_hash_index_fast_point_update_hits_unique_row_and_falls_back_on_duplicates_or_misses(
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join("non_unique_update.rdb"),
        ))
        .expect("runtime");
        rt.exec("CREATE TABLE orders (id INT, amount INT, note TEXT)");
        rt.exec("CREATE INDEX orders_id ON orders USING HASH (id)");
        rt.exec(
            "INSERT INTO orders (id, amount, note) VALUES \
             (1, 10, 'a'), (2, 20, 'b'), (2, 30, 'c')",
        );
        let hits = || FAST_PARAM_UPDATE_HITS.with(|h| h.get());

        // Single matching row via literal point update hits fast path.
        let before = hits();
        let res = rt.exec("UPDATE orders SET amount = amount + 5 WHERE id = 1");
        assert_eq!(res.affected_rows, 1);
        assert_eq!(hits(), before + 1);
        let row = rt.exec("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(row.result.records.len(), 1);
        assert_eq!(row.result.records[0].get("amount"), Some(&vi(15)));

        // Single matching row via parameterized point update hits fast path.
        let before = hits();
        let res = rt.exec_params(
            "UPDATE orders SET amount = amount + $2 WHERE id = $1",
            &[vi(1), vi(3)],
        );
        assert_eq!(res.affected_rows, 1);
        assert_eq!(hits(), before + 1);
        let row = rt.exec("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(row.result.records[0].get("amount"), Some(&vi(18)));

        // Duplicate key (2 live rows with id = 2) must fall back and update both rows.
        let before = hits();
        let res = rt.exec("UPDATE orders SET amount = amount + 1 WHERE id = 2");
        assert_eq!(res.affected_rows, 2);
        assert_eq!(hits(), before);
        let mut amounts: Vec<i64> = rt
            .exec("SELECT amount FROM orders WHERE id = 2")
            .result
            .records
            .iter()
            .filter_map(|r| match r.get("amount") {
                Some(Value::Integer(v) | Value::BigInt(v)) => Some(*v),
                _ => None,
            })
            .collect();
        amounts.sort_unstable();
        assert_eq!(amounts, vec![21, 31]);

        // Missing key falls back cleanly with 0 affected rows.
        let before = hits();
        let res = rt.exec("UPDATE orders SET amount = amount + 1 WHERE id = 999");
        assert_eq!(res.affected_rows, 0);
        assert_eq!(hits(), before);

        // Updating the indexed column itself must fall back and keep index consistent.
        let before = hits();
        let res = rt.exec("UPDATE orders SET id = 10 WHERE id = 1");
        assert_eq!(res.affected_rows, 1);
        assert_eq!(hits(), before);
        assert!(rt
            .exec("SELECT amount FROM orders WHERE id = 1")
            .result
            .records
            .is_empty());
        let moved = rt.exec("SELECT amount FROM orders WHERE id = 10");
        assert_eq!(moved.result.records.len(), 1);
        assert_eq!(moved.result.records[0].get("amount"), Some(&vi(18)));
    }

    #[test]
    fn fast_point_update_falls_back_on_open_explicit_tx_without_dirty_write() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join("open_tx_update.rdb"),
        ))
        .expect("runtime");
        rt.exec("CREATE TABLE orders (id INT, amount INT, note TEXT)");
        rt.exec("CREATE INDEX orders_id ON orders USING HASH (id)");
        rt.exec("INSERT INTO orders (id, amount, note) VALUES (1, 10, 'init')");

        // Conn A opens an explicit transaction and updates id = 1 without committing.
        set_current_connection_id(99_001);
        rt.exec("BEGIN");
        rt.exec("UPDATE orders SET amount = 99 WHERE id = 1");

        // Conn B runs an autocommit point update on id = 1; it must NOT hit the fast path
        // and must NOT read Conn A's uncommitted amount = 99 or duplicate the row.
        set_current_connection_id(99_002);
        let hits_before = FAST_PARAM_UPDATE_HITS.with(|h| h.get());
        let conn_b_res = rt.execute_query("UPDATE orders SET amount = amount + 5 WHERE id = 1");
        assert_eq!(FAST_PARAM_UPDATE_HITS.with(|h| h.get()), hits_before);

        // Conn A rolls back. Regardless of whether Conn B conflicted or waited/updated v1,
        // there must be exactly ONE visible row and its value must never reflect 99 (no dirty write).
        set_current_connection_id(99_001);
        rt.exec("ROLLBACK");
        clear_current_connection_id();

        let rows = rt.exec("SELECT amount FROM orders WHERE id = 1");
        assert_eq!(rows.result.records.len(), 1);
        let amount = rows.result.records[0].get("amount");
        if conn_b_res.is_ok() {
            assert_eq!(amount, Some(&vi(15)));
        } else {
            assert_eq!(amount, Some(&vi(10)));
        }
    }
}
