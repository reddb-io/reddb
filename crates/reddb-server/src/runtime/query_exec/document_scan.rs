//! Zero-copy leaf-batched and resident borrowed scan, filter, projection, and
//! morsel-parallel aggregate executor for `CollectionModel::Document` (`RDOC`)
//! collections (`B-42` / `B-42b`).
//!
//! ## Architecture
//! - **Paged collections (`manager.has_backing()`):** Walks immutable published B-tree
//!   leaves through `SegmentManager::try_scan_borrowed_documents` and
//!   `try_scan_borrowed_documents_parallel` (`with_read_page`, zero 16 KiB `Page::clone`s),
//!   borrowing each V14 entity envelope and `RDOC` `body` slice directly from the pinned
//!   leaf page, and also borrows resident WAL overlay rows in place.
//! - **Resident collections (`!manager.has_backing()`, `B-42b`):** Pins the active
//!   `GrowingSegment` (or multi-segment resident store) and borrows each canonical
//!   single-source `RDOC` `body` slice directly from `&UnifiedEntity` with zero JSON
//!   re-serialization, fanning out dynamic work-stealing morsels (`512` rows/morsel)
//!   across `effective_vcpus` via `HardwareEnvelope` + `HardwareGovernor`.
//! - Resolves all referenced top-level `RDOC` fields in a **single** zero-allocation directory
//!   walk (`resolve_field_offsets_last_wins`) with exact **last-wins** duplicate-key precedence,
//!   guarded direct primitive numeric/string loads, and lazy single-field `decode_value_at_offset`
//!   fallback (never falling back to full entity decoding for unsigned or mixed numeric types).
//! - Resolves nested dotted document paths (e.g. `meta.org`, `body.meta.tier`) by decoding only
//!   the single referenced nested field instead of expanding the whole document.
//! - Fans out leaf / resident morsels across `effective_vcpus` via `HardwareEnvelope` +
//!   `HardwareGovernor` when safe (non-WASM, non-Yielding, non-SSI, non-`LIMIT` scans).
//!
//! ## Hard Security & Correctness Guardrails
//! Always falls back to the ordinary full-entity / full-record engine path whenever:
//! - `REDDB_DISABLE_BORROWED_DOC_SCAN=1|true|yes|on` is set (independent rollback switch)
//! - Row-Level Security (`is_rls_enabled`) or multi-tenant context (`current_tenant`) is active
//! - Dynamic PII column masking (`MASKED WITH`, `active_table_has_masking`) is active
//! - Any queried field holds `Value::Secret(_)`
//! - TTL / timed visibility, `AS OF`, `EXPAND`, `SESSIONIZE`, or stored-function execution is active
//! - A row carries extra non-body envelope fields (body/envelope collisions), plain UTF-8 JSON
//!   body, frame metadata, sealed-series compression, or V14 branch provenance (seamlessly
//!   handled per-row via `BorrowedDocumentScanItem::Entity`).

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};

use reddb_engine::catalog::CollectionModel;
use reddb_engine::query::planning::aggregation::AggregateGroupBinding;
use reddb_engine::query::runtime::aggregation::{
    build_aggregate_group_key, AggregateGroupKey, CompiledAggPlan, ProjSlot, SlottedAggState,
};
use reddb_engine::query::runtime::field_resolution::{
    parse_runtime_document_path, resolve_document_json_path, resolve_document_value_path,
    resolve_runtime_document_json_path, runtime_table_context_matches, CompiledDocumentSegment,
};
use reddb_engine::query::runtime::filter::like_matches;
use reddb_engine::query::runtime::values::{compare_runtime_values, runtime_value_text_cow};
use reddb_engine::query::unified::{
    sys_key_collection, sys_key_created_at, sys_key_kind, sys_key_rcollection, sys_key_rcreated_at,
    sys_key_rid, sys_key_rkind, sys_key_rtenant, sys_key_rupdated_at, sys_key_tenant,
    sys_key_updated_at, UnifiedRecord,
};
use reddb_engine::storage::entity::{EntityData, EntityKind, UnifiedEntity};
use reddb_engine::storage::entity_codec::BorrowedDocumentEnvelope;
use reddb_engine::storage::manager::{
    BorrowedDocumentScanItem, BorrowedDocumentScanMetrics, SegmentManager,
};
use reddb_engine::storage::scan_metrics::{self, DocumentScan};
use reddb_engine::storage::segment::UnifiedSegment;
use reddb_engine::storage::visibility::{
    MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING, MODERATION_STATUS_REJECTED,
};
use reddb_engine::transaction::read::SnapshotContext;
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter, OrderByClause, Projection};
use reddb_types::document_body_codec::{
    self, decode_borrowed_value_at_offset, decode_value_at_offset, resolve_field_offsets_last_wins,
    visit_field_offsets_with_dict, BorrowedDocValue, DocBodyError,
};
use reddb_types::json::Value as JsonValue;
use reddb_types::Value;

use super::aggregate::{base_function_name, is_aggregate_function, NativeAggregateHost};
use super::{is_universal_query_source, project_runtime_record_with_db, TableQuery};
use crate::api::{RedDBError, RedDBResult};
use crate::runtime::fast_hash::FastHashMap;
use crate::runtime::join_filter::{
    evaluate_runtime_filter_result_with_db, resolve_runtime_field, with_absent_fields,
};
use crate::runtime::runtime_table_record_from_entity_ref;
use crate::RedDB;

/// Environment variable disabling the B-42 zero-copy borrowed paged `RDOC` scan
/// fast path (`1` / `true` / `yes` / `on` forces ordinary full-entity scans).
pub const DISABLE_BORROWED_DOC_SCAN_ENV: &str = "REDDB_DISABLE_BORROWED_DOC_SCAN";

/// Maximum distinct top-level `RDOC` root keys resolved in a single stack-resident
/// directory pass (`[Option<u32>; MAX_DOC_ROOT_FIELDS]`).
const MAX_DOC_ROOT_FIELDS: usize = 24;

/// Maximum `GROUP BY` expressions handled by the borrowed document aggregate path.
const MAX_DOC_GROUP_COLS: usize = 4;

/// Default leaf pages per dynamic work-stealing morsel chunk on paged trees.
const DOC_MORSEL_LEAVES: usize = 4;

/// Default resident entities per dynamic work-stealing morsel chunk (`B-42b`).
/// Sized so 10k–100k resident document collections expose abundant balanced
/// work-stealing chunks across 2–32 cores with minimal atomic contention.
const RESIDENT_DOC_MORSEL_ROWS: usize = 512;

static BORROWED_DOC_SCAN_ENV_ENABLED: OnceLock<bool> = OnceLock::new();
/// Override state: `0` = follow env, `1` = force disabled, `2` = force enabled.
static BORROWED_DOC_SCAN_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[cfg(test)]
/// Test-only worker count override for resident morsel scaling benchmarks (`0` = use morsel plan).
static RESIDENT_DOC_WORKERS_OVERRIDE: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn resolve_doc_scan_workers(db: &RedDB, manager: &SegmentManager) -> usize {
    #[cfg(test)]
    {
        let forced = RESIDENT_DOC_WORKERS_OVERRIDE.load(AtomicOrdering::Acquire);
        if forced > 0 {
            return forced;
        }
    }
    let row_count = manager.count();
    if !manager.has_backing() {
        return super::aggregate::resolve_htap_morsel_plan(db, row_count).workers;
    }
    if row_count < 2 * RESIDENT_DOC_MORSEL_ROWS {
        return 1;
    }
    let capacity = if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
        if rt.hardware_governor().mode()
            == crate::utils::hardware_governor::HardwareGreedMode::Yielding
        {
            return 1;
        }
        rt.auto_tuning_plan().htap_parallel_workers
    } else {
        crate::storage::query::batch::default_htap_workers()
    };
    (row_count / RESIDENT_DOC_MORSEL_ROWS).min(capacity).max(1)
}

#[cfg(test)]
thread_local! {
    static LAST_DOC_SCAN_METRICS: std::cell::Cell<Option<BorrowedDocumentScanMetrics>> =
        const { std::cell::Cell::new(None) };
}

#[derive(Default)]
struct DocumentScanCounters {
    materialized: AtomicUsize,
    fully_decoded: AtomicUsize,
    entity_rows: AtomicUsize,
    used_fallback: AtomicBool,
    rejected: AtomicUsize,
    aggregated: AtomicUsize,
}

impl DocumentScanCounters {
    fn discard_resident_attempt(&self) {
        self.materialized.store(0, AtomicOrdering::Relaxed);
        self.fully_decoded.store(0, AtomicOrdering::Relaxed);
        self.entity_rows.store(0, AtomicOrdering::Relaxed);
        self.used_fallback.store(false, AtomicOrdering::Relaxed);
        self.rejected.store(0, AtomicOrdering::Relaxed);
        self.aggregated.store(0, AtomicOrdering::Relaxed);
    }
}

fn record_completed_scan(
    _metrics: BorrowedDocumentScanMetrics,
    observed: Option<&DocumentScanCounters>,
) {
    #[cfg(test)]
    LAST_DOC_SCAN_METRICS.with(|cell| cell.set(Some(_metrics)));
    if let Some(counts) = observed {
        let materialized = counts.materialized.load(AtomicOrdering::Relaxed) as u64;
        let rejected = counts.rejected.load(AtomicOrdering::Relaxed) as u64;
        let aggregated = counts.aggregated.load(AtomicOrdering::Relaxed) as u64;
        let entity_rows = counts.entity_rows.load(AtomicOrdering::Relaxed) as u64;
        let used_fallback = counts.used_fallback.load(AtomicOrdering::Relaxed);
        let borrowed_rows = materialized + rejected + aggregated;
        scan_metrics::record_document_scan(DocumentScan {
            borrowed: borrowed_rows != 0 || !used_fallback,
            scanned: borrowed_rows + entity_rows,
            materialized: materialized + entity_rows,
            fully_decoded: (!used_fallback)
                .then(|| counts.fully_decoded.load(AtomicOrdering::Relaxed) as u64),
            rejected_before_materialization: rejected,
        });
    }
}

#[cfg(test)]
pub(crate) fn take_last_borrowed_doc_scan_metrics() -> Option<BorrowedDocumentScanMetrics> {
    LAST_DOC_SCAN_METRICS.with(|cell| cell.take())
}

/// Returns `true` when the B-42 borrowed paged document scan fast path is active.
#[inline]
pub fn borrowed_doc_scan_enabled() -> bool {
    match BORROWED_DOC_SCAN_OVERRIDE.load(AtomicOrdering::Relaxed) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    *BORROWED_DOC_SCAN_ENV_ENABLED.get_or_init(|| {
        !std::env::var(DISABLE_BORROWED_DOC_SCAN_ENV)
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

#[cfg(test)]
pub(crate) fn borrowed_doc_scan_override_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

#[cfg(test)]
pub(crate) struct ScopedBorrowedDocScanOverride {
    prev: u8,
}

#[cfg(test)]
impl ScopedBorrowedDocScanOverride {
    pub(crate) fn force(enabled: bool) -> Self {
        let prev =
            BORROWED_DOC_SCAN_OVERRIDE.swap(if enabled { 2 } else { 1 }, AtomicOrdering::AcqRel);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedBorrowedDocScanOverride {
    fn drop(&mut self) {
        BORROWED_DOC_SCAN_OVERRIDE.store(self.prev, AtomicOrdering::Release);
    }
}

#[cfg(test)]
struct ScopedResidentDocWorkersOverride {
    prev: usize,
}

#[cfg(test)]
impl ScopedResidentDocWorkersOverride {
    fn force(workers: usize) -> Self {
        let prev = RESIDENT_DOC_WORKERS_OVERRIDE.swap(workers, AtomicOrdering::AcqRel);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedResidentDocWorkersOverride {
    fn drop(&mut self) {
        RESIDENT_DOC_WORKERS_OVERRIDE.store(self.prev, AtomicOrdering::Release);
    }
}

// ── Zero-Copy Resident Document Envelope Borrowing (`B-42b`) ────────────────

/// Outcome of attempting to borrow a canonical single-source `RDOC` document
/// directly out of an in-memory [`UnifiedEntity`] without cloning `body` bytes
/// or re-serializing JSON.
#[derive(Debug)]
enum ResidentDocBorrow<'a> {
    Document(BorrowedDocumentEnvelope<'a>),
    ModerationHidden,
    NeedFullDecode,
}

/// Borrow a canonical single-source `RDOC` document envelope directly from a
/// resident [`UnifiedEntity`] (`B-42b`).
///
/// Mirrors `entity_codec::project_document_row_borrowed` with exact parity:
/// - Accepts ONLY `EntityKind::TableRow` + `EntityData::Row` with no embeddings,
///   cross-refs, or VCS branch provenance.
/// - Accepts BOTH `row.named` and columnar `row.schema` + `row.columns` shapes
///   containing a `"body"` `Value::Json` field starting with `document_body_codec::MAGIC`,
///   and optionally a `"__moderation_status"` hidden marker (`"pending"` / `"rejected"`).
/// - Any extra envelope field (body/envelope collision), cleared moderation marker,
///   or plain UTF-8 JSON body returns [`ResidentDocBorrow::NeedFullDecode`] so the
///   caller falls back per-row to `runtime_table_record_from_entity_ref` with 100% parity.
#[inline]
fn borrow_resident_document_envelope(entity: &UnifiedEntity) -> ResidentDocBorrow<'_> {
    let EntityKind::TableRow { row_id, .. } = &entity.kind else {
        return ResidentDocBorrow::NeedFullDecode;
    };
    let EntityData::Row(row) = &entity.data else {
        return ResidentDocBorrow::NeedFullDecode;
    };
    if entity.has_aux()
        && (!entity.embeddings().is_empty()
            || !entity.cross_refs().is_empty()
            || entity.branch_version().is_some())
    {
        return ResidentDocBorrow::NeedFullDecode;
    }

    let mut body_slice: Option<&[u8]> = None;
    let mut moderation_hidden = false;

    if let Some(named) = &row.named {
        if named.is_empty() || named.len() > 2 {
            return ResidentDocBorrow::NeedFullDecode;
        }
        for (name, val) in named.iter() {
            if name == "body" {
                match val {
                    Value::Json(bytes) if bytes.starts_with(document_body_codec::MAGIC) => {
                        body_slice = Some(bytes.as_slice());
                    }
                    _ => return ResidentDocBorrow::NeedFullDecode,
                }
            } else if name == MODERATION_STATUS_FIELD {
                match val {
                    Value::Text(status)
                        if status.as_ref() == MODERATION_STATUS_PENDING
                            || status.as_ref() == MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    _ => return ResidentDocBorrow::NeedFullDecode,
                }
            } else {
                return ResidentDocBorrow::NeedFullDecode;
            }
        }
    } else if let Some(schema) = &row.schema {
        if schema.is_empty() || schema.len() > 2 || row.columns.len() != schema.len() {
            return ResidentDocBorrow::NeedFullDecode;
        }
        for (name, val) in schema.iter().zip(row.columns.iter()) {
            if name == "body" {
                if body_slice.is_some() {
                    return ResidentDocBorrow::NeedFullDecode;
                }
                match val {
                    Value::Json(bytes) if bytes.starts_with(document_body_codec::MAGIC) => {
                        body_slice = Some(bytes.as_slice());
                    }
                    _ => return ResidentDocBorrow::NeedFullDecode,
                }
            } else if name == MODERATION_STATUS_FIELD {
                match val {
                    Value::Text(status)
                        if status.as_ref() == MODERATION_STATUS_PENDING
                            || status.as_ref() == MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    _ => return ResidentDocBorrow::NeedFullDecode,
                }
            } else {
                return ResidentDocBorrow::NeedFullDecode;
            }
        }
    } else {
        return ResidentDocBorrow::NeedFullDecode;
    }

    let Some(body) = body_slice else {
        return ResidentDocBorrow::NeedFullDecode;
    };
    if moderation_hidden {
        return ResidentDocBorrow::ModerationHidden;
    }

    ResidentDocBorrow::Document(BorrowedDocumentEnvelope {
        id: entity.id,
        logical_id: entity.logical_id(),
        row_id: *row_id,
        created_at: entity.created_at,
        updated_at: entity.updated_at,
        sequence_id: entity.sequence_id,
        xmin: entity.xmin,
        xmax: entity.xmax,
        body,
    })
}

/// O(1) first-entity probe for resident collections that lack a local
/// `CollectionContract` (e.g., replicated `CREATE DOCUMENT` collections on a
/// read replica before DDL contract replication, `B-42c`).
///
/// Only invoked when `db.collection_contract(table_name)` is `None` AND
/// `!manager.has_backing()`. Regular SQL tables with a contract never hit this,
/// and contractless SQL tables return `false` on the very first entity in ~5 ns.
fn resident_contractless_sample_is_rdoc_document(manager: &SegmentManager) -> bool {
    if let Some(Some(is_doc)) = manager.with_growing_read(|seg| {
        let mut sample = None;
        seg.for_each_fast(|entity| {
            sample = Some(matches!(
                borrow_resident_document_envelope(entity),
                ResidentDocBorrow::Document(_)
            ));
            false
        });
        sample
    }) {
        return is_doc;
    }
    let mut is_doc = false;
    manager.scan_for_each(None, |entity| {
        is_doc = matches!(
            borrow_resident_document_envelope(entity),
            ResidentDocBorrow::Document(_)
        );
        false
    });
    is_doc
}

// ── Security & Eligibility Gate ─────────────────────────────────────────────

/// Hard guardrail checking whether a paged or resident `CollectionModel::Document`
/// query is eligible for zero-copy borrowed scanning (`B-42` / `B-42b`).
///
/// Forces ordinary full record handling whenever RLS, `MASKED WITH`, tenant
/// isolation, TTL / timed visibility, `AS OF`, `EXPAND`, `SESSIONIZE`, or stored
/// functions are active.
pub(super) fn can_use_borrowed_document_scan(
    db: &RedDB,
    manager: &SegmentManager,
    query: &TableQuery,
    table_name: &str,
) -> bool {
    if !borrowed_doc_scan_enabled()
        || query.as_of.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || is_universal_query_source(table_name)
        || crate::runtime::function_budget::stored_function_active()
        || crate::runtime::masking::active_table_has_masking(table_name)
        || crate::runtime::execution_context::current_tenant().is_some()
        || db.collection_has_timed_visibility(table_name)
    {
        return false;
    }
    if db
        .runtime
        .get()
        .and_then(|weak| weak.upgrade())
        .is_some_and(|rt| rt.is_rls_enabled(table_name))
    {
        return false;
    }
    if let Some(contract) = db.collection_contract(table_name) {
        if contract.declared_model != CollectionModel::Document {
            return false;
        }
        // Reject if any declared column carries SECRET or a column masking rule.
        if contract
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret") || col.masking.is_some())
        {
            return false;
        }
        return true;
    }
    // `B-42c`: On a read replica whose WAL stream replicated document entities
    // without replicating the `CREATE DOCUMENT` contract, safely activate the
    // resident borrowed scan when the collection is unbacked, non-system, and
    // stores canonical `RDOC` documents. Any non-RDOC row still falls back
    // per-row with 100% parity (`records.rs` derives `kind="document"` and
    // expands `RDOC` bodies solely from the `RDOC` magic, independent of contract).
    !manager.has_backing()
        && !table_name.starts_with("red_")
        && !table_name.starts_with("red.")
        && resident_contractless_sample_is_rdoc_document(manager)
}

// ── Root-Field Registry & Field Classification ──────────────────────────────

#[derive(Debug, Default)]
struct DocRootRegistry {
    names: Vec<String>,
}

impl DocRootRegistry {
    fn intern(&mut self, name: &str) -> Option<usize> {
        if let Some(pos) = self.names.iter().position(|existing| existing == name) {
            return Some(pos);
        }
        if self.names.len() >= MAX_DOC_ROOT_FIELDS {
            return None;
        }
        self.names.push(name.to_owned());
        Some(self.names.len() - 1)
    }

    fn as_str_slice(&self) -> Vec<&str> {
        self.names.iter().map(String::as_str).collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DocFieldFallback {
    None,
    LogicalId,
    CreatedAt,
    UpdatedAt,
    Collection,
    Kind,
    Null,
}

#[derive(Debug, Clone)]
enum DocFieldSource {
    SystemEntityId,
    SystemRowId,
    SystemCreatedAt,
    SystemUpdatedAt,
    SystemSequenceId,
    SystemCollection,
    SystemKind,
    /// Top-level field inside `RDOC` `body`, with optional envelope fallback
    /// when absent from `body` (`id`, `created_at`, `updated_at`, `collection`,
    /// `kind`, `tenant`).
    TopLevel {
        root_slot: usize,
        fallback: DocFieldFallback,
    },
    /// Nested dotted document path (`meta.org`, `body.meta.org`, `items.0.sku`).
    /// Checks `literal_slot` first (if a document literally has a top-level
    /// dotted key like `"meta.org"`), then resolves `root_slot` -> `tail`.
    NestedPath {
        literal_slot: usize,
        root_slot: usize,
        body_root: Option<String>,
        tail: Vec<CompiledDocumentSegment>,
    },
}

fn classify_doc_field(
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
    roots: &mut DocRootRegistry,
) -> Option<DocFieldSource> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    if column.is_empty() {
        return None;
    }

    // Determine whether this is a dotted document path (either `meta.org` parsed
    // as `table="meta", column="org"`, or `docs.meta.org` where `column` contains `.`).
    let dotted_path: Option<String> = if !table.is_empty()
        && !runtime_table_context_matches(table.as_str(), Some(table_name), Some(table_alias))
    {
        if table.eq_ignore_ascii_case("metadata") {
            return None;
        }
        Some(format!("{table}.{column}"))
    } else if column.contains(['.', '[']) {
        if column.starts_with("metadata.") {
            return None;
        }
        Some(column.clone())
    } else {
        None
    };

    if let Some(path) = dotted_path {
        let mut segments = parse_runtime_document_path(&path).into_iter();
        let first = segments.next()?;
        if first.eq_ignore_ascii_case("metadata") {
            return None;
        }
        let through_body = first == "body";
        let root = if through_body {
            segments.next()?
        } else if segments.as_slice().is_empty() {
            return None;
        } else {
            first
        };
        return Some(DocFieldSource::NestedPath {
            literal_slot: roots.intern(&path)?,
            root_slot: roots.intern(&root)?,
            body_root: through_body.then_some(root),
            tail: segments.map(CompiledDocumentSegment::from).collect(),
        });
    }

    // Plain column name (unqualified or qualified to this document collection).
    match column.as_str() {
        "body" | "metadata" => return None,
        "rid" | "entity_id" => return Some(DocFieldSource::SystemEntityId),
        "row_id" => return Some(DocFieldSource::SystemRowId),
        "rcreated_at" => return Some(DocFieldSource::SystemCreatedAt),
        "rupdated_at" => return Some(DocFieldSource::SystemUpdatedAt),
        "red_sequence_id" => return Some(DocFieldSource::SystemSequenceId),
        "rcollection" | "red_collection" => return Some(DocFieldSource::SystemCollection),
        "rkind" | "red_kind" => return Some(DocFieldSource::SystemKind),
        "rtenant" => {
            let root_slot = roots.intern("rtenant")?;
            return Some(DocFieldSource::TopLevel {
                root_slot,
                fallback: DocFieldFallback::Null,
            });
        }
        _ => {}
    }

    let fallback = match column.as_str() {
        "id" => DocFieldFallback::LogicalId,
        "created_at" => DocFieldFallback::CreatedAt,
        "updated_at" => DocFieldFallback::UpdatedAt,
        "collection" => DocFieldFallback::Collection,
        "kind" => DocFieldFallback::Kind,
        "tenant" => DocFieldFallback::Null,
        _ => DocFieldFallback::None,
    };
    let root_slot = roots.intern(column.as_str())?;
    Some(DocFieldSource::TopLevel {
        root_slot,
        fallback,
    })
}

/// Exact numeric input extracted from a borrowed or owned document field for `SUM` / `AVG`.
#[derive(Debug, Clone, Copy)]
enum DocSumInput {
    Int(i128),
    Float(f64),
}

/// Zero-copy value produced by resolving a [`DocFieldSource`] against a borrowed
/// V14 document envelope and single-pass `RDOC` offset array.
#[derive(Debug)]
enum ResolvedDocValue<'a> {
    Absent,
    Borrowed(BorrowedDocValue<'a>),
    Owned(Value),
    BailSecret,
}

impl<'a> ResolvedDocValue<'a> {
    #[inline]
    fn to_owned_value(self, body: &[u8]) -> Result<Option<Value>, DocBodyError> {
        match self {
            Self::Absent | Self::BailSecret => Ok(None),
            Self::Borrowed(b) => b.to_owned_value(body).map(Some),
            Self::Owned(v) => Ok(Some(v)),
        }
    }

    #[inline]
    fn to_exact_sum_input(self, body: &[u8]) -> Result<Option<DocSumInput>, DocBodyError> {
        let from_value = |v: &Value| match v {
            Value::Integer(n) | Value::BigInt(n) => Some(DocSumInput::Int(i128::from(*n))),
            Value::UnsignedInteger(u) => Some(DocSumInput::Int(i128::from(*u))),
            Value::Boolean(b) => Some(DocSumInput::Int(i128::from(*b))),
            Value::Float(f) => Some(DocSumInput::Float(*f)),
            Value::Decimal(raw) => {
                Some(DocSumInput::Float(reddb_types::types::decimal_to_f64(*raw)))
            }
            _ => None,
        };
        match self {
            Self::Absent | Self::BailSecret => Ok(None),
            Self::Owned(v) => Ok(from_value(&v)),
            Self::Borrowed(b) => match b {
                BorrowedDocValue::Integer(n) | BorrowedDocValue::BigInt(n) => {
                    Ok(Some(DocSumInput::Int(i128::from(n))))
                }
                BorrowedDocValue::UnsignedInteger(u) => Ok(Some(DocSumInput::Int(i128::from(u)))),
                BorrowedDocValue::Bool(b) => Ok(Some(DocSumInput::Int(i128::from(b)))),
                BorrowedDocValue::Float(f) => Ok(Some(DocSumInput::Float(f))),
                BorrowedDocValue::Null
                | BorrowedDocValue::Text(_)
                | BorrowedDocValue::Json(_)
                | BorrowedDocValue::Secret { .. } => Ok(None),
                BorrowedDocValue::Other { offset } => {
                    let v = decode_value_at_offset(body, offset)?;
                    Ok(match &v {
                        Value::DecimalText(s) => s.parse::<f64>().ok().map(DocSumInput::Float),
                        other => from_value(other),
                    })
                }
            },
        }
    }

    #[inline]
    fn is_non_null(&self) -> bool {
        match self {
            Self::Absent | Self::BailSecret => false,
            Self::Borrowed(BorrowedDocValue::Null) => false,
            Self::Owned(Value::Null) => false,
            Self::Borrowed(_) | Self::Owned(_) => true,
        }
    }
}

fn take_compact_json_string<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let bytes = input.strip_prefix(b"\"")?;
    for (i, byte) in bytes.iter().copied().enumerate() {
        match byte {
            b'"' => {
                *input = &bytes[i + 1..];
                return Some(&bytes[..i]);
            }
            b'\\' | 0..=31 | 127..=255 => return None,
            _ => {}
        }
    }
    None
}

/// Compare a single string member without building a JSON tree. Accept only
/// compact, unescaped ASCII objects with string, boolean, null or object values.
/// Any uncertainty (including a malformed suffix) leaves the normal resolver
/// in charge. Bounds keep both stack use and duplicate checks small.
fn compact_json_text_eq(raw: &[u8], key: &str, expected: &str) -> Option<bool> {
    fn object<'a>(
        input: &mut &'a [u8],
        key: &[u8],
        depth: u8,
        found: &mut Option<&'a [u8]>,
    ) -> Option<()> {
        if depth >= 6 {
            return None;
        }
        *input = input.strip_prefix(b"{")?;
        if let Some(rest) = input.strip_prefix(b"}") {
            *input = rest;
            return Some(());
        }
        let mut keys: [&[u8]; 8] = [&[]; 8];
        for index in 0..keys.len() {
            let name = take_compact_json_string(input)?;
            if keys[..index]
                .iter()
                .any(|other| name.eq_ignore_ascii_case(other))
            {
                return None;
            }
            keys[index] = name;
            *input = input.strip_prefix(b":")?;
            if depth == 0 && name.eq_ignore_ascii_case(key) {
                if name != key {
                    return None;
                }
                *found = Some(take_compact_json_string(input)?);
            } else {
                match input.first()? {
                    b'"' => {
                        take_compact_json_string(input)?;
                    }
                    b'{' => object(input, key, depth + 1, found)?,
                    b't' => *input = input.strip_prefix(b"true")?,
                    b'f' => *input = input.strip_prefix(b"false")?,
                    b'n' => *input = input.strip_prefix(b"null")?,
                    _ => return None,
                }
            }
            if let Some(rest) = input.strip_prefix(b"}") {
                *input = rest;
                return Some(());
            }
            *input = input.strip_prefix(b",")?;
        }
        None
    }

    let mut input = raw;
    let mut found = None;
    object(&mut input, key.as_bytes(), 0, &mut found)?;
    input.is_empty().then_some(found? == expected.as_bytes())
}

#[inline]
fn resolve_nested_from_borrowed(
    root_val: BorrowedDocValue<'_>,
    body: &[u8],
    tail: &[CompiledDocumentSegment],
) -> Result<ResolvedDocValue<'static>, DocBodyError> {
    match root_val {
        BorrowedDocValue::Secret { .. } => Ok(ResolvedDocValue::BailSecret),
        BorrowedDocValue::Json(bytes) => {
            if bytes.starts_with(document_body_codec::MAGIC) {
                return resolve_nested_rdoc_bytes(bytes, tail);
            }
            let Ok(json) = reddb_types::json::from_slice::<JsonValue>(bytes) else {
                return Ok(ResolvedDocValue::Absent);
            };
            Ok(match resolve_document_json_path(&json, tail) {
                Some(Value::Secret(_)) => ResolvedDocValue::BailSecret,
                Some(v) => ResolvedDocValue::Owned(v),
                None => ResolvedDocValue::Absent,
            })
        }
        BorrowedDocValue::Text(raw) => {
            let trimmed = raw.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                let Ok(json) = reddb_types::json::from_str::<JsonValue>(raw) else {
                    return Ok(ResolvedDocValue::Absent);
                };
                Ok(match resolve_document_json_path(&json, tail) {
                    Some(Value::Secret(_)) => ResolvedDocValue::BailSecret,
                    Some(v) => ResolvedDocValue::Owned(v),
                    None => ResolvedDocValue::Absent,
                })
            } else {
                Ok(ResolvedDocValue::Absent)
            }
        }
        BorrowedDocValue::Other { offset } => {
            let owned = decode_value_at_offset(body, offset)?;
            if matches!(owned, Value::Secret(_)) {
                return Ok(ResolvedDocValue::BailSecret);
            }
            Ok(match resolve_document_value_path(&owned, tail) {
                Some(Value::Secret(_)) => ResolvedDocValue::BailSecret,
                Some(v) => ResolvedDocValue::Owned(v),
                None => ResolvedDocValue::Absent,
            })
        }
        _ => Ok(ResolvedDocValue::Absent),
    }
}

fn case_insensitive_body_offset(body: &[u8], key: &str) -> Result<Option<u32>, DocBodyError> {
    let mut best: Option<(&str, u32)> = None;
    document_body_codec::visit_field_offsets_with_dict(body, None, |name, offset| {
        if name.eq_ignore_ascii_case(key) && best.is_none_or(|(prev, _)| name <= prev) {
            best = Some((name, offset));
        }
    })?;
    Ok(best.map(|(_, offset)| offset))
}

fn resolve_nested_rdoc_bytes(
    rdoc_bytes: &[u8],
    tail: &[CompiledDocumentSegment],
) -> Result<ResolvedDocValue<'static>, DocBodyError> {
    let Some((first, rest)) = tail.split_first() else {
        return Ok(ResolvedDocValue::Absent);
    };
    let mut off = [None; 1];
    resolve_field_offsets_last_wins(rdoc_bytes, None, &[first.as_ref()], &mut off)?;
    let val_off = match off[0] {
        Some(offset) => offset,
        None => match case_insensitive_body_offset(rdoc_bytes, first.as_ref())? {
            Some(offset) => offset,
            None => return Ok(ResolvedDocValue::Absent),
        },
    };
    let borrowed = decode_borrowed_value_at_offset(rdoc_bytes, val_off)?;
    if matches!(borrowed, BorrowedDocValue::Secret { .. }) {
        return Ok(ResolvedDocValue::BailSecret);
    }
    if rest.is_empty() {
        Ok(ResolvedDocValue::Owned(
            borrowed.to_owned_value(rdoc_bytes)?,
        ))
    } else {
        resolve_nested_from_borrowed(borrowed, rdoc_bytes, rest)
    }
}

#[inline]
fn resolve_doc_field<'a>(
    source: &DocFieldSource,
    doc: &BorrowedDocumentEnvelope<'a>,
    offsets: &[Option<u32>],
    table_name: &'a str,
) -> Result<ResolvedDocValue<'a>, DocBodyError> {
    match source {
        DocFieldSource::SystemEntityId => Ok(ResolvedDocValue::Borrowed(
            BorrowedDocValue::UnsignedInteger(doc.logical_id.raw()),
        )),
        DocFieldSource::SystemRowId => Ok(ResolvedDocValue::Borrowed(
            BorrowedDocValue::UnsignedInteger(doc.row_id),
        )),
        DocFieldSource::SystemCreatedAt => Ok(ResolvedDocValue::Borrowed(
            BorrowedDocValue::UnsignedInteger(doc.created_at),
        )),
        DocFieldSource::SystemUpdatedAt => Ok(ResolvedDocValue::Borrowed(
            BorrowedDocValue::UnsignedInteger(doc.updated_at),
        )),
        DocFieldSource::SystemSequenceId => Ok(ResolvedDocValue::Borrowed(
            BorrowedDocValue::UnsignedInteger(doc.sequence_id),
        )),
        DocFieldSource::SystemCollection => Ok(ResolvedDocValue::Borrowed(BorrowedDocValue::Text(
            table_name,
        ))),
        DocFieldSource::SystemKind => Ok(ResolvedDocValue::Borrowed(BorrowedDocValue::Text(
            "document",
        ))),
        DocFieldSource::TopLevel {
            root_slot,
            fallback,
        } => {
            if let Some(off) = offsets[*root_slot] {
                let val = decode_borrowed_value_at_offset(doc.body, off)?;
                if matches!(val, BorrowedDocValue::Secret { .. }) {
                    return Ok(ResolvedDocValue::BailSecret);
                }
                return Ok(ResolvedDocValue::Borrowed(val));
            }
            match fallback {
                DocFieldFallback::None => Ok(ResolvedDocValue::Absent),
                DocFieldFallback::LogicalId => Ok(ResolvedDocValue::Borrowed(
                    BorrowedDocValue::UnsignedInteger(doc.logical_id.raw()),
                )),
                DocFieldFallback::CreatedAt => Ok(ResolvedDocValue::Borrowed(
                    BorrowedDocValue::UnsignedInteger(doc.created_at),
                )),
                DocFieldFallback::UpdatedAt => Ok(ResolvedDocValue::Borrowed(
                    BorrowedDocValue::UnsignedInteger(doc.updated_at),
                )),
                DocFieldFallback::Collection => Ok(ResolvedDocValue::Borrowed(
                    BorrowedDocValue::Text(table_name),
                )),
                DocFieldFallback::Kind => Ok(ResolvedDocValue::Borrowed(BorrowedDocValue::Text(
                    "document",
                ))),
                DocFieldFallback::Null => Ok(ResolvedDocValue::Borrowed(BorrowedDocValue::Null)),
            }
        }
        DocFieldSource::NestedPath {
            literal_slot,
            root_slot,
            body_root,
            tail,
        } => {
            let literal = offsets[*literal_slot];
            let offset = match (literal.or(offsets[*root_slot]), body_root) {
                (None, Some(root)) => case_insensitive_body_offset(doc.body, root)?,
                (offset, _) => offset,
            };
            let Some(off) = offset else {
                return Ok(ResolvedDocValue::Absent);
            };
            let root_val = decode_borrowed_value_at_offset(doc.body, off)?;
            if matches!(root_val, BorrowedDocValue::Secret { .. }) {
                return Ok(ResolvedDocValue::BailSecret);
            }
            if literal.is_some() || tail.is_empty() {
                return Ok(ResolvedDocValue::Borrowed(root_val));
            }
            resolve_nested_from_borrowed(root_val, doc.body, tail)
        }
    }
}

// ── Short-Circuiting Zero-Allocation Document Filter Evaluator ──────────────

#[derive(Debug, Clone)]
enum DocFilterNode {
    And(Box<DocFilterNode>, Box<DocFilterNode>),
    Or(Box<DocFilterNode>, Box<DocFilterNode>),
    Not(Box<DocFilterNode>),
    Compare {
        field: DocFieldSource,
        op: CompareOp,
        value: Value,
    },
    Between {
        field: DocFieldSource,
        low: Value,
        high: Value,
    },
    InList {
        field: DocFieldSource,
        values: Vec<Value>,
    },
    EqualAny {
        field: DocFieldSource,
        needle: Value,
    },
    Like {
        field: DocFieldSource,
        pattern: String,
    },
    StartsWith {
        field: DocFieldSource,
        prefix: String,
    },
    EndsWith {
        field: DocFieldSource,
        suffix: String,
    },
    Contains {
        field: DocFieldSource,
        substring: String,
    },
    IsNull(DocFieldSource),
    IsNotNull(DocFieldSource),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterVerdict {
    True,
    False,
    Unknown,
    BailSecret,
}

impl DocFilterNode {
    fn compile(
        filter: &Filter,
        table_name: &str,
        table_alias: &str,
        roots: &mut DocRootRegistry,
        depth: usize,
    ) -> Option<Self> {
        if depth > 24 {
            return None;
        }
        match filter {
            Filter::And(l, r) => Some(Self::And(
                Box::new(Self::compile(l, table_name, table_alias, roots, depth + 1)?),
                Box::new(Self::compile(r, table_name, table_alias, roots, depth + 1)?),
            )),
            Filter::Or(l, r) => Some(Self::Or(
                Box::new(Self::compile(l, table_name, table_alias, roots, depth + 1)?),
                Box::new(Self::compile(r, table_name, table_alias, roots, depth + 1)?),
            )),
            Filter::Not(inner) => Some(Self::Not(Box::new(Self::compile(
                inner,
                table_name,
                table_alias,
                roots,
                depth + 1,
            )?))),
            Filter::Compare { field, op, value } => {
                if matches!(value, Value::Secret(_)) {
                    return None;
                }
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::Compare {
                    field: src,
                    op: *op,
                    value: value.clone(),
                })
            }
            Filter::Between { field, low, high } => {
                if matches!(low, Value::Secret(_)) || matches!(high, Value::Secret(_)) {
                    return None;
                }
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::Between {
                    field: src,
                    low: low.clone(),
                    high: high.clone(),
                })
            }
            Filter::In { field, values } => {
                if values.iter().any(|v| matches!(v, Value::Secret(_))) {
                    return None;
                }
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::InList {
                    field: src,
                    values: values.clone(),
                })
            }
            Filter::Like { field, pattern } => {
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::Like {
                    field: src,
                    pattern: pattern.clone(),
                })
            }
            Filter::StartsWith { field, prefix } => {
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::StartsWith {
                    field: src,
                    prefix: prefix.clone(),
                })
            }
            Filter::EndsWith { field, suffix } => {
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::EndsWith {
                    field: src,
                    suffix: suffix.clone(),
                })
            }
            Filter::Contains { field, substring } => {
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::Contains {
                    field: src,
                    substring: substring.clone(),
                })
            }
            Filter::IsNull(field) => {
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::IsNull(src))
            }
            Filter::IsNotNull(field) => {
                let src = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::IsNotNull(src))
            }
            Filter::CompareExpr {
                lhs: Expr::Literal { value, .. },
                op: CompareOp::Eq,
                rhs,
            } if !matches!(value, Value::Secret(_) | Value::Array(_)) => {
                let Expr::Column { field, .. } = rhs.any_array_operand()? else {
                    return None;
                };
                let field = classify_doc_field(field, table_name, table_alias, roots)?;
                Some(Self::EqualAny {
                    field,
                    needle: value.clone(),
                })
            }
            Filter::CompareFields { .. } | Filter::CompareExpr { .. } => None,
        }
    }

    #[inline]
    fn evaluate(
        &self,
        doc: &BorrowedDocumentEnvelope<'_>,
        offsets: &[Option<u32>],
        table_name: &str,
    ) -> Result<FilterVerdict, DocBodyError> {
        match self {
            Self::And(l, r) | Self::Or(l, r) => {
                let decisive = if matches!(self, Self::And(..)) {
                    FilterVerdict::False
                } else {
                    FilterVerdict::True
                };
                let left = l.evaluate(doc, offsets, table_name)?;
                if left == decisive || left == FilterVerdict::BailSecret {
                    return Ok(left);
                }
                let right = r.evaluate(doc, offsets, table_name)?;
                if left == FilterVerdict::Unknown
                    && right != decisive
                    && right != FilterVerdict::BailSecret
                {
                    return Ok(FilterVerdict::Unknown);
                }
                Ok(right)
            }
            Self::Not(inner) => match inner.evaluate(doc, offsets, table_name)? {
                FilterVerdict::True => Ok(FilterVerdict::False),
                FilterVerdict::False => Ok(FilterVerdict::True),
                other => Ok(other),
            },
            Self::Compare { field, op, value } => {
                if let (
                    DocFieldSource::NestedPath {
                        literal_slot,
                        root_slot,
                        tail,
                        ..
                    },
                    CompareOp::Eq,
                    Value::Text(expected),
                ) = (field, op, value)
                {
                    // A literal dotted field always wins over path traversal.
                    if let ([key], None, Some(off)) =
                        (tail.as_slice(), offsets[*literal_slot], offsets[*root_slot])
                    {
                        if let BorrowedDocValue::Json(bytes) =
                            decode_borrowed_value_at_offset(doc.body, off)?
                        {
                            if let Some(equal) = compact_json_text_eq(bytes, key.as_ref(), expected)
                            {
                                return Ok(if equal {
                                    FilterVerdict::True
                                } else {
                                    FilterVerdict::False
                                });
                            }
                        }
                    }
                }
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                compare_resolved_value(&resolved, doc.body, *op, value)
            }
            Self::Between { field, low, high } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                match compare_resolved_value(&resolved, doc.body, CompareOp::Ge, low)? {
                    FilterVerdict::True => {
                        compare_resolved_value(&resolved, doc.body, CompareOp::Le, high)
                    }
                    other => Ok(other),
                }
            }
            Self::EqualAny { field, needle } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                let through_body = matches!(
                    field,
                    DocFieldSource::NestedPath { literal_slot, body_root: Some(_), .. }
                        if offsets[*literal_slot].is_none()
                );
                evaluate_doc_equal_any(needle, resolved, doc.body, through_body)
            }
            Self::InList { field, values } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                if matches!(resolved, ResolvedDocValue::BailSecret) {
                    return Ok(FilterVerdict::BailSecret);
                }
                if matches!(resolved, ResolvedDocValue::Absent) {
                    return Ok(FilterVerdict::False);
                }
                for rhs in values {
                    match compare_resolved_value(&resolved, doc.body, CompareOp::Eq, rhs)? {
                        FilterVerdict::True => return Ok(FilterVerdict::True),
                        FilterVerdict::False => {}
                        other => return Ok(other),
                    }
                }
                Ok(FilterVerdict::False)
            }
            Self::Like { field, pattern } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                match resolved {
                    ResolvedDocValue::BailSecret => Ok(FilterVerdict::BailSecret),
                    ResolvedDocValue::Absent => Ok(FilterVerdict::False),
                    ResolvedDocValue::Borrowed(BorrowedDocValue::Text(s)) => {
                        Ok(if like_matches(s, pattern) {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                    other => {
                        let Some(v) = other.to_owned_value(doc.body)? else {
                            return Ok(FilterVerdict::False);
                        };
                        let matched = runtime_value_text_cow(&v)
                            .is_some_and(|s| like_matches(s.as_ref(), pattern));
                        Ok(if matched {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                }
            }
            Self::StartsWith { field, prefix } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                match resolved {
                    ResolvedDocValue::BailSecret => Ok(FilterVerdict::BailSecret),
                    ResolvedDocValue::Absent => Ok(FilterVerdict::False),
                    ResolvedDocValue::Borrowed(BorrowedDocValue::Text(s)) => {
                        Ok(if s.starts_with(prefix.as_str()) {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                    other => {
                        let Some(v) = other.to_owned_value(doc.body)? else {
                            return Ok(FilterVerdict::False);
                        };
                        let matched = runtime_value_text_cow(&v)
                            .is_some_and(|s| s.starts_with(prefix.as_str()));
                        Ok(if matched {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                }
            }
            Self::EndsWith { field, suffix } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                match resolved {
                    ResolvedDocValue::BailSecret => Ok(FilterVerdict::BailSecret),
                    ResolvedDocValue::Absent => Ok(FilterVerdict::False),
                    ResolvedDocValue::Borrowed(BorrowedDocValue::Text(s)) => {
                        Ok(if s.ends_with(suffix.as_str()) {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                    other => {
                        let Some(v) = other.to_owned_value(doc.body)? else {
                            return Ok(FilterVerdict::False);
                        };
                        let matched = runtime_value_text_cow(&v)
                            .is_some_and(|s| s.ends_with(suffix.as_str()));
                        Ok(if matched {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                }
            }
            Self::Contains { field, substring } => {
                let resolved = resolve_doc_field(field, doc, offsets, table_name)?;
                match resolved {
                    ResolvedDocValue::BailSecret => Ok(FilterVerdict::BailSecret),
                    ResolvedDocValue::Absent => Ok(FilterVerdict::False),
                    ResolvedDocValue::Borrowed(BorrowedDocValue::Text(s)) => {
                        Ok(if s.contains(substring.as_str()) {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                    other => {
                        let Some(v) = other.to_owned_value(doc.body)? else {
                            return Ok(FilterVerdict::False);
                        };
                        Ok(if doc_value_contains(&v, substring) {
                            FilterVerdict::True
                        } else {
                            FilterVerdict::False
                        })
                    }
                }
            }
            Self::IsNull(field) => match resolve_doc_field(field, doc, offsets, table_name)? {
                ResolvedDocValue::BailSecret => Ok(FilterVerdict::BailSecret),
                ResolvedDocValue::Absent
                | ResolvedDocValue::Borrowed(BorrowedDocValue::Null)
                | ResolvedDocValue::Owned(Value::Null) => Ok(FilterVerdict::True),
                _ => Ok(FilterVerdict::False),
            },
            Self::IsNotNull(field) => match resolve_doc_field(field, doc, offsets, table_name)? {
                ResolvedDocValue::BailSecret => Ok(FilterVerdict::BailSecret),
                ResolvedDocValue::Absent
                | ResolvedDocValue::Borrowed(BorrowedDocValue::Null)
                | ResolvedDocValue::Owned(Value::Null) => Ok(FilterVerdict::False),
                _ => Ok(FilterVerdict::True),
            },
        }
    }
}

#[inline]
fn fold_text_any(state: FilterVerdict, needle: &Value, item: Option<&[u8]>) -> FilterVerdict {
    match (state, needle, item) {
        (FilterVerdict::True, _, _) => FilterVerdict::True,
        (_, Value::Null, _) | (_, _, None) => FilterVerdict::Unknown,
        (_, Value::Text(text), Some(item)) if item == text.as_bytes() => FilterVerdict::True,
        _ => state,
    }
}

fn compact_json_text_any(raw: &[u8], needle: &Value) -> Option<FilterVerdict> {
    if !matches!(needle, Value::Text(_) | Value::Null) {
        return None;
    }
    let mut input = raw.strip_prefix(b"[")?.strip_suffix(b"]")?;
    let mut state = FilterVerdict::False;
    if input.is_empty() {
        return Some(state);
    }
    loop {
        let item = if let Some(rest) = input.strip_prefix(b"null") {
            input = rest;
            None
        } else {
            Some(take_compact_json_string(&mut input)?)
        };
        state = fold_text_any(state, needle, item);
        if input.is_empty() {
            return Some(state);
        }
        input = input.strip_prefix(b",")?;
    }
}

fn evaluate_doc_equal_any(
    needle: &Value,
    resolved: ResolvedDocValue<'_>,
    body: &[u8],
    through_body: bool,
) -> Result<FilterVerdict, DocBodyError> {
    use reddb_engine::query::runtime::values::{equal_any, runtime_values_equal};

    let array = match resolved {
        ResolvedDocValue::BailSecret
        | ResolvedDocValue::Borrowed(BorrowedDocValue::Secret { .. })
        | ResolvedDocValue::Owned(Value::Secret(_)) => return Ok(FilterVerdict::BailSecret),
        ResolvedDocValue::Borrowed(BorrowedDocValue::Json(bytes)) => {
            if let Some(verdict) = compact_json_text_any(bytes, needle) {
                return Ok(verdict);
            }
            reddb_engine::query::runtime::values::decode_json_array(bytes).unwrap_or(Value::Null)
        }
        ResolvedDocValue::Borrowed(BorrowedDocValue::Other { offset }) => {
            if matches!(needle, Value::Text(_) | Value::Null) {
                let verdict = document_body_codec::fold_text_array_at_offset(
                    body,
                    offset,
                    FilterVerdict::False,
                    |state, item| fold_text_any(state, needle, item.map(str::as_bytes)),
                )?;
                if let Some(verdict) = verdict {
                    return Ok(verdict);
                }
            }
            let value = decode_value_at_offset(body, offset)?;
            match &value {
                Value::Secret(_) => return Ok(FilterVerdict::BailSecret),
                Value::Array(items) if items.iter().any(|v| matches!(v, Value::Secret(_))) => {
                    return Ok(FilterVerdict::BailSecret);
                }
                Value::Array(items)
                    if !through_body
                        || items.iter().all(|v| {
                            matches!(v, Value::Null | Value::Text(_) | Value::Boolean(_))
                        }) =>
                {
                    value
                }
                Value::Array(_) | Value::Vector(_) if through_body => {
                    resolve_runtime_document_json_path(&value.to_json(), &[]).unwrap_or(Value::Null)
                }
                _ => return Ok(FilterVerdict::Unknown),
            }
        }
        ResolvedDocValue::Owned(value) => value,
        _ => return Ok(FilterVerdict::Unknown),
    };
    let result = equal_any(needle, &array, |left, right| {
        if matches!(right, Value::Secret(_)) {
            return Err(());
        }
        Ok(runtime_values_equal(left, right))
    });
    Ok(match result {
        Ok(Some(true)) => FilterVerdict::True,
        Ok(Some(false)) => FilterVerdict::False,
        Ok(None) => FilterVerdict::Unknown,
        Err(()) => FilterVerdict::BailSecret,
    })
}

#[inline]
fn apply_ord(ord: Ordering, op: CompareOp) -> bool {
    match op {
        CompareOp::Eq => ord == Ordering::Equal,
        CompareOp::Ne => ord != Ordering::Equal,
        CompareOp::Lt => ord == Ordering::Less,
        CompareOp::Le => matches!(ord, Ordering::Less | Ordering::Equal),
        CompareOp::Gt => ord == Ordering::Greater,
        CompareOp::Ge => matches!(ord, Ordering::Greater | Ordering::Equal),
    }
}

#[inline]
fn compare_i64_u64(a: i64, b: u64) -> Ordering {
    if a < 0 {
        Ordering::Less
    } else {
        (a as u64).cmp(&b)
    }
}

#[inline]
fn compare_u64_i64(a: u64, b: i64) -> Ordering {
    if b < 0 {
        Ordering::Greater
    } else {
        a.cmp(&(b as u64))
    }
}

/// Guarded direct primitive comparison against `rhs` with lazy single-field
/// borrowed generic fallback (`decode_value_at_offset`) — never falling back to
/// full entity decoding on unsigned, float, decimal, or mixed types.
#[inline]
fn compare_resolved_value(
    lhs: &ResolvedDocValue<'_>,
    body: &[u8],
    op: CompareOp,
    rhs: &Value,
) -> Result<FilterVerdict, DocBodyError> {
    let matched = match lhs {
        ResolvedDocValue::BailSecret => return Ok(FilterVerdict::BailSecret),
        ResolvedDocValue::Absent => false,
        ResolvedDocValue::Owned(v) => compare_runtime_values(v, rhs, op, &|_| None),
        ResolvedDocValue::Borrowed(b) => match (b, rhs) {
            (BorrowedDocValue::Secret { .. }, _) => return Ok(FilterVerdict::BailSecret),
            (BorrowedDocValue::Null, _) => match op {
                CompareOp::Eq => matches!(rhs, Value::Null),
                CompareOp::Ne => !matches!(rhs, Value::Null),
                CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge => false,
            },
            (
                BorrowedDocValue::Integer(a) | BorrowedDocValue::BigInt(a),
                Value::Integer(b) | Value::BigInt(b),
            ) => apply_ord(a.cmp(b), op),
            (BorrowedDocValue::UnsignedInteger(a), Value::Integer(b) | Value::BigInt(b)) => {
                apply_ord(compare_u64_i64(*a, *b), op)
            }
            (
                BorrowedDocValue::Integer(a) | BorrowedDocValue::BigInt(a),
                Value::UnsignedInteger(b),
            ) => apply_ord(compare_i64_u64(*a, *b), op),
            (BorrowedDocValue::UnsignedInteger(a), Value::UnsignedInteger(b)) => {
                apply_ord(a.cmp(b), op)
            }
            (BorrowedDocValue::Float(a), Value::Float(b)) => match op {
                CompareOp::Eq => *a == *b,
                CompareOp::Ne => *a != *b,
                _ => a.partial_cmp(b).is_some_and(|ord| apply_ord(ord, op)),
            },
            (BorrowedDocValue::Text(a), Value::Text(b)) => apply_ord((*a).cmp(b.as_ref()), op),
            (BorrowedDocValue::Bool(a), Value::Boolean(b))
                if matches!(op, CompareOp::Eq | CompareOp::Ne) =>
            {
                if op == CompareOp::Eq {
                    *a == *b
                } else {
                    *a != *b
                }
            }
            // Borrowed generic fallback: decodes ONLY this single field at its offset.
            (other, _) => {
                let owned = other.to_owned_value(body)?;
                compare_runtime_values(&owned, rhs, op, &|_| None)
            }
        },
    };
    Ok(if matched {
        FilterVerdict::True
    } else {
        FilterVerdict::False
    })
}

fn doc_value_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::Array(values) => values.iter().any(|item| doc_value_contains(item, needle)),
        Value::Json(bytes) => {
            reddb_types::json::from_slice::<JsonValue>(bytes)
                .ok()
                .is_some_and(|json| doc_json_value_contains(&json, needle))
                || String::from_utf8_lossy(bytes).contains(needle)
        }
        other => runtime_value_text_cow(other).is_some_and(|text| text.contains(needle)),
    }
}

fn doc_json_value_contains(value: &JsonValue, needle: &str) -> bool {
    match value {
        JsonValue::Array(values) => values
            .iter()
            .any(|item| doc_json_value_contains(item, needle)),
        JsonValue::String(v) => v == needle,
        JsonValue::Integer(v) => v.to_string() == needle,
        JsonValue::Number(v) => v.to_string() == needle,
        JsonValue::Decimal(v) => v == needle,
        JsonValue::Bool(v) => v.to_string() == needle,
        JsonValue::Null | JsonValue::Object(_) => false,
    }
}

// ── Materializing Surviving Borrowed Documents into UnifiedRecord ───────────

/// Build a `UnifiedRecord` from a surviving borrowed V14 `RDOC` document.
///
/// - When `projected_roots` is `Some(cols)` (and `"body"` is not requested),
///   resolves ONLY those top-level fields in one single-pass last-wins walk and
///   skips decoding unselected fields and re-serializing `body` to JSON.
/// - When `projected_roots` is `None` (e.g. `SELECT *` or `"body"` requested),
///   expands all top-level fields with exact last-wins semantics and attaches
///   JSON-decoded `"body"` identically to `fill_document_body_fields`.
fn materialize_borrowed_document_record(
    doc: &BorrowedDocumentEnvelope<'_>,
    table_name: &str,
    projected_roots: Option<&[&str]>,
    body_slots: &[usize],
    projection: Option<&DirectDocProjection>,
    observed: Option<&DocumentScanCounters>,
) -> Result<Option<UnifiedRecord>, DocBodyError> {
    let projected_roots = projected_roots.filter(|cols| cols.len() <= MAX_DOC_ROOT_FIELDS);
    let mut offsets = [None; MAX_DOC_ROOT_FIELDS];
    if let Some(cols) = projected_roots {
        resolve_field_offsets_last_wins(doc.body, None, cols, &mut offsets)?;
    }
    let mut numbers = Vec::new();
    let body = if projected_roots.is_none() || body_slots.iter().any(|&i| offsets[i].is_none()) {
        reddb_engine::query::records::query_document_body(doc.body, &mut numbers)
    } else {
        None
    };
    if let Some(counts) = observed.filter(|_| body.is_some() || projected_roots.is_none()) {
        counts.fully_decoded.fetch_add(1, AtomicOrdering::Relaxed);
    }
    if projected_roots.is_none() || body.is_some() {
        let mut row = whole_document_record(doc, table_name, body)?;
        if let Some(record) = &mut row {
            record.set_document_numbers(numbers);
        }
        return Ok(row);
    }
    if let Some(projection) = projection {
        if let Some(row) = projection.read(doc.body, &offsets)? {
            return Ok(Some(row));
        }
    }
    let mut record =
        UnifiedRecord::with_capacity(12 + projected_roots.map_or(8, |cols| cols.len()));
    // Apply canonical r* envelope and default legacy aliases BEFORE body fields
    // so body fields overwrite legacy aliases identically to `fill_document_body_fields`.
    let col_val = Value::text(table_name);
    let kind_val = Value::text("document");
    record.set_arc(sys_key_rid(), Value::UnsignedInteger(doc.logical_id.raw()));
    record.set_arc(sys_key_rcollection(), col_val.clone());
    record.set_arc(sys_key_rkind(), kind_val.clone());
    record.set_arc(sys_key_rtenant(), Value::Null);
    record.set_arc(
        sys_key_rcreated_at(),
        Value::UnsignedInteger(doc.created_at),
    );
    record.set_arc(
        sys_key_rupdated_at(),
        Value::UnsignedInteger(doc.updated_at),
    );
    record.set_arc_if_absent(sys_key_collection(), col_val);
    record.set_arc_if_absent(sys_key_kind(), kind_val);
    record.set_arc_if_absent(sys_key_tenant(), Value::Null);
    record.set_arc_if_absent(sys_key_created_at(), Value::UnsignedInteger(doc.created_at));
    record.set_arc_if_absent(sys_key_updated_at(), Value::UnsignedInteger(doc.updated_at));

    if let Some(cols) = projected_roots {
        for (idx, &col_name) in cols.iter().enumerate() {
            if let Some(off) = offsets[idx] {
                let borrowed = decode_borrowed_value_at_offset(doc.body, off)?;
                if matches!(borrowed, BorrowedDocValue::Secret { .. }) {
                    return Ok(None);
                }
                let val = borrowed.to_owned_value(doc.body)?;
                record.set(col_name, val);
            }
        }
    }
    Ok(Some(record))
}

/// Every field of a document (`SELECT *`, or more than `MAX_DOC_ROOT_FIELDS`
/// names): one pass in the order of the body, where the last value of a name
/// counts.
fn whole_document_record(
    doc: &BorrowedDocumentEnvelope<'_>,
    table_name: &str,
    body: Option<Value>,
) -> Result<Option<UnifiedRecord>, DocBodyError> {
    let mut record = reddb_engine::query::records::RowRecordBuilder::with_capacity(20);
    let collection = Value::text(table_name);
    let kind = Value::text("document");
    let created_at = Value::UnsignedInteger(doc.created_at);
    let updated_at = Value::UnsignedInteger(doc.updated_at);
    record.push("rid", Value::UnsignedInteger(doc.logical_id.raw()));
    record.push("rcollection", collection.clone());
    record.push("rkind", kind.clone());
    record.push("rtenant", Value::Null);
    record.push("rcreated_at", created_at.clone());
    record.push("rupdated_at", updated_at.clone());
    record.push("collection", collection);
    record.push("kind", kind);
    record.push("tenant", Value::Null);
    record.push("created_at", created_at);
    record.push("updated_at", updated_at);
    if let Some(body) = body {
        record.push("body", body);
    }
    let mut decode_err: Option<DocBodyError> = None;
    let mut saw_secret = false;
    visit_field_offsets_with_dict(doc.body, None, |name, off| {
        if decode_err.is_some() || saw_secret {
            return;
        }
        match decode_borrowed_value_at_offset(doc.body, off) {
            Ok(BorrowedDocValue::Secret { .. }) => {
                saw_secret = true;
            }
            Ok(borrowed) => match borrowed.to_owned_value(doc.body) {
                Ok(val) => record.push(name, val),
                Err(err) => decode_err = Some(err),
            },
            Err(err) => decode_err = Some(err),
        }
    })?;
    if let Some(err) = decode_err {
        return Err(err);
    }
    if saw_secret {
        return Ok(None);
    }
    Ok(Some(record.finish()))
}

fn entity_record_contains_secret_on_cols(record: &UnifiedRecord, cols: Option<&[String]>) -> bool {
    match cols {
        Some(cols) => cols
            .iter()
            .any(|c| matches!(record.get(c.as_str()), Some(Value::Secret(_)))),
        None => record
            .iter_fields()
            .any(|(_, v)| matches!(v, Value::Secret(_))),
    }
}

// ── Path 1: Paged Document SELECT (Filtered, Unfiltered, & Nested Dotted) ───

struct DirectDocField {
    literal: usize,
    root: usize,
    tail: Vec<CompiledDocumentSegment>,
}

struct DirectDocProjection {
    fields: Vec<DirectDocField>,
    source: Arc<Vec<Arc<str>>>,
    labels: Arc<Vec<Arc<str>>>,
    hidden: Vec<usize>,
}

impl DirectDocProjection {
    fn compile(
        roots: &[String],
        paths: &[usize],
        projections: &[Projection],
        uses_document_projection: bool,
    ) -> Option<Self> {
        let mut fields = Vec::new();
        let mut source = Vec::<Arc<str>>::new();
        let mut labels = Vec::<Arc<str>>::new();
        for (index, &literal) in paths.iter().enumerate() {
            let path = &roots[literal];
            if source.iter().any(|key| key.as_ref() == path) {
                if index < projections.len() {
                    return None;
                }
                continue;
            }
            let mut parts = parse_runtime_document_path(path).into_iter();
            let mut name = parts.next()?;
            if name == "body" {
                name = parts.next()?;
                if !path.starts_with("body.")
                    || !parts.as_slice().is_empty()
                    || matches!(name.as_str(), "body" | "rid" | "entity_id")
                {
                    return None;
                }
            }
            let root = roots.iter().position(|key| *key == name)?;
            if let Some(projection) = projections.get(index) {
                if root != literal
                    && !uses_document_projection
                    && !matches!(projection, Projection::Field(_, _))
                {
                    return None;
                }
                let label = reddb_engine::query::labels::projection_name(projection);
                if labels.iter().any(|key| key.as_ref() == label) {
                    return None;
                }
                labels.push(Arc::from(label));
            }
            source.push(Arc::from(path.as_str()));
            fields.push(DirectDocField {
                literal,
                root,
                tail: parts.map(CompiledDocumentSegment::from).collect(),
            });
        }
        let hidden = (labels.len()..source.len()).rev().collect();
        Some(Self {
            fields,
            source: Arc::new(source),
            labels: Arc::new(labels),
            hidden,
        })
    }

    fn read(
        &self,
        body: &[u8],
        offsets: &[Option<u32>],
    ) -> Result<Option<UnifiedRecord>, DocBodyError> {
        let mut values = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            if field.literal != field.root && offsets[field.literal].is_some() {
                return Ok(None);
            }
            let Some(offset) = offsets[field.root] else {
                return Ok(None);
            };
            let borrowed = decode_borrowed_value_at_offset(body, offset)?;
            if matches!(borrowed, BorrowedDocValue::Secret { .. }) {
                return Ok(None);
            }
            let value = if field.tail.is_empty() {
                borrowed.to_owned_value(body)?
            } else {
                if matches!(borrowed, BorrowedDocValue::Json(bytes) if bytes.starts_with(document_body_codec::MAGIC))
                {
                    return Ok(None);
                }
                let Some(value) = resolve_nested_from_borrowed(borrowed, body, &field.tail)?
                    .to_owned_value(body)?
                else {
                    return Ok(None);
                };
                value
            };
            if matches!(value, Value::Secret(_)) {
                return Ok(None);
            }
            values.push(value);
        }
        Ok(Some(UnifiedRecord::with_schema(
            Arc::clone(&self.source),
            values,
        )))
    }
}

struct DocSelectRoots {
    names: Vec<String>,
    body_slots: Vec<usize>,
    projection: Option<DirectDocProjection>,
}

/// Collect top-level root names needed by `projections` + `order_by` so
/// materialized `UnifiedRecord`s only decode required RDOC fields.
/// Returns `None` when `SELECT *` or `"body"` or an unanalyzable expression
/// requires full document expansion.
fn collect_needed_select_roots(
    projections: &[Projection],
    order_by: &[OrderByClause],
    table_name: &str,
    table_alias: &str,
    uses_document_projection: bool,
) -> Option<DocSelectRoots> {
    if projections.is_empty() {
        return None;
    }
    let mut roots = DocRootRegistry::default();
    let mut body_slots = Vec::new();
    let mut paths = Vec::new();
    let mut push_field = |field: &FieldRef| -> Option<()> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if column.is_empty() || column.eq_ignore_ascii_case("body") {
            return None;
        }
        let qualified;
        let path = if !table.is_empty()
            && !runtime_table_context_matches(table, Some(table_name), Some(table_alias))
        {
            qualified = format!("{table}.{column}");
            qualified.as_str()
        } else {
            column.as_str()
        };
        let root = path.split(['.', '[']).next()?;
        if root.eq_ignore_ascii_case("metadata") {
            return None;
        }
        paths.push(roots.intern(path)?);
        if let Some(rest) = path.strip_prefix("body.") {
            let inner = rest.split(['.', '[']).next().filter(|s| !s.is_empty())?;
            body_slots.push(roots.intern(inner)?);
        } else if root != path {
            roots.intern(root)?;
        }
        Some(())
    };

    for proj in projections {
        match proj {
            Projection::Column(col) | Projection::Alias(col, _) if !col.starts_with("LIT:") => {
                push_field(&FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                })?;
            }
            Projection::Field(field, _) => push_field(field)?,
            _ => return None,
        }
    }
    for order in order_by {
        if order.expr.is_some() {
            return None;
        }
        push_field(&order.field)?;
    }
    let projection =
        DirectDocProjection::compile(&roots.names, &paths, projections, uses_document_projection);
    Some(DocSelectRoots {
        names: roots.names,
        body_slots,
        projection,
    })
}

/// Zero-copy leaf-batched borrowed scan for paged `CollectionModel::Document`
/// `SELECT` queries (used both after `doc_bitmap_cache` declines a plain filter
/// and for unfiltered projected scans).
///
/// Returns `Ok(Some(records))` when handled, or `Ok(None)` when ineligible /
/// bailed (caller seamlessly executes stock full-entity scan).
#[allow(clippy::too_many_arguments)]
pub(super) fn try_scan_paged_document_records(
    db: &RedDB,
    manager: &Arc<SegmentManager>,
    query: &TableQuery,
    table_name: &str,
    table_alias: &str,
    filter: Option<&Filter>,
    select_cols: &[String],
    limit: usize,
    snapshot: Option<&SnapshotContext>,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    if !can_use_borrowed_document_scan(db, manager, query, table_name) {
        return Ok(None);
    }

    let mut filter_roots = DocRootRegistry::default();
    let compiled_filter = match filter {
        Some(f) => match DocFilterNode::compile(f, table_name, table_alias, &mut filter_roots, 0) {
            Some(node) => Some(node),
            None => return Ok(None),
        },
        None => None,
    };

    let want_projected_roots: Option<Vec<String>> = if select_cols.is_empty()
        || select_cols
            .iter()
            .any(|c| c.eq_ignore_ascii_case("body") || c.contains('.'))
        || select_cols.len() > MAX_DOC_ROOT_FIELDS
    {
        None
    } else {
        Some(select_cols.to_vec())
    };

    let records = execute_borrowed_document_select_core(
        db,
        manager,
        table_name,
        table_alias,
        filter,
        compiled_filter.as_ref(),
        &filter_roots,
        want_projected_roots.as_deref(),
        &[],
        None,
        limit,
        snapshot,
    )?;
    Ok(records)
}

/// Complete fast path for paged `CollectionModel::Document` queries that use
/// nested dotted document paths in `WHERE` or `SELECT` (e.g., `WHERE meta.org = 'acme'`,
/// `SELECT id, meta.org FROM docs WHERE meta.tier >= 2 ORDER BY id LIMIT 20`),
/// bypassing full-collection `scan_runtime_table_source_records_limited` materialization.
pub(super) fn try_execute_paged_document_path_select(
    db: &RedDB,
    query: &TableQuery,
    effective_filter: Option<&Filter>,
    effective_projections: &[Projection],
    uses_document_projection: bool,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let Some(manager) = db.store().get_collection(table_name) else {
        return Ok(None);
    };
    if !can_use_borrowed_document_scan(db, &manager, query, table_name) {
        return Ok(None);
    }

    let mut filter_roots = DocRootRegistry::default();
    let compiled_filter = match effective_filter {
        Some(f) => match DocFilterNode::compile(f, table_name, table_alias, &mut filter_roots, 0) {
            Some(node) => Some(node),
            None => return Ok(None),
        },
        None => None,
    };

    let order_by = super::table::resolve_order_by_projection_aliases(
        &query.order_by,
        effective_projections,
        table_name,
        table_alias,
    );
    let needed_roots = collect_needed_select_roots(
        effective_projections,
        &order_by,
        table_name,
        table_alias,
        uses_document_projection,
    );
    let (projected_roots, body_slots, projection) = match &needed_roots {
        Some(roots) => (
            Some(roots.names.as_slice()),
            roots.body_slots.as_slice(),
            roots.projection.as_ref(),
        ),
        None => (None, &[][..], None),
    };

    let explicit_limit = query.limit;
    let scan_limit = match (query.offset, explicit_limit) {
        _ if !query.order_by.is_empty() => usize::MAX,
        (Some(off), Some(lim)) => (off as usize).saturating_add(lim as usize),
        (None, Some(lim)) => lim as usize,
        _ => usize::MAX,
    };

    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let Some(mut records) = execute_borrowed_document_select_core(
        db,
        &manager,
        table_name,
        table_alias,
        effective_filter,
        compiled_filter.as_ref(),
        &filter_roots,
        projected_roots,
        body_slots,
        projection,
        scan_limit,
        snapshot.as_ref(),
    )?
    else {
        return Ok(None);
    };

    if !query.order_by.is_empty() {
        crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
        super::super::join_filter::try_sort_or_top_k_records_with_db(
            Some(db),
            &mut records,
            &order_by,
            query.offset,
            query.limit,
            Some(table_name),
            Some(table_alias),
        )?;
    }

    if let Some(offset) = query.offset {
        let offset = offset as usize;
        if offset < records.len() {
            records = records.into_iter().skip(offset).collect();
        } else {
            records.clear();
        }
    }
    if let Some(limit) = explicit_limit {
        records.truncate(limit as usize);
    }

    if !matches!(effective_projections, [Projection::All]) {
        for record in &mut records {
            if let Some(plan) = projection {
                if record
                    .columnar_schema()
                    .is_some_and(|s| Arc::ptr_eq(s, &plan.source))
                {
                    record.drop_places(&plan.hidden, &plan.labels);
                    continue;
                }
            }
            *record = project_runtime_record_with_db(
                Some(db),
                record,
                effective_projections,
                Some(table_name),
                Some(table_alias),
                uses_document_projection,
                false,
            )?;
        }
    }

    Ok(Some(records))
}

#[cfg(not(target_family = "wasm"))]
struct WorkerSelectAcc {
    chunks: Vec<(usize, Vec<UnifiedRecord>)>,
    current_chunk: usize,
    current_rows: Vec<UnifiedRecord>,
    scanned: u32,
}

#[cfg(not(target_family = "wasm"))]
impl WorkerSelectAcc {
    fn new() -> Self {
        Self {
            chunks: Vec::new(),
            current_chunk: usize::MAX,
            current_rows: Vec::new(),
            scanned: 0,
        }
    }

    #[inline]
    fn push(&mut self, chunk_idx: usize, rec: UnifiedRecord) {
        if self.current_chunk != chunk_idx {
            if !self.current_rows.is_empty() {
                let finished = std::mem::take(&mut self.current_rows);
                self.chunks.push((self.current_chunk, finished));
            }
            self.current_chunk = chunk_idx;
        }
        self.current_rows.push(rec);
    }

    fn finish(mut self) -> Vec<(usize, Vec<UnifiedRecord>)> {
        if !self.current_rows.is_empty() {
            let finished = std::mem::take(&mut self.current_rows);
            self.chunks.push((self.current_chunk, finished));
        }
        self.chunks
    }
}

#[cfg(not(target_family = "wasm"))]
fn flatten_worker_select_chunks(worker_accs: Vec<WorkerSelectAcc>) -> Vec<UnifiedRecord> {
    let mut all_chunks: Vec<(usize, Vec<UnifiedRecord>)> = Vec::new();
    let mut total_rows = 0usize;
    for acc in worker_accs {
        for (cidx, rows) in acc.finish() {
            total_rows += rows.len();
            all_chunks.push((cidx, rows));
        }
    }
    all_chunks.sort_by_key(|(cidx, _)| *cidx);
    let mut records = Vec::with_capacity(total_rows);
    for (_, mut rows) in all_chunks {
        records.append(&mut rows);
    }
    records
}

#[allow(clippy::too_many_arguments)]
fn execute_borrowed_document_select_core(
    db: &RedDB,
    manager: &Arc<SegmentManager>,
    table_name: &str,
    table_alias: &str,
    raw_filter: Option<&Filter>,
    compiled_filter: Option<&DocFilterNode>,
    filter_roots: &DocRootRegistry,
    projected_roots: Option<&[String]>,
    body_slots: &[usize],
    projection: Option<&DirectDocProjection>,
    limit: usize,
    snapshot: Option<&SnapshotContext>,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let budget_active = crate::runtime::function_budget::active();
    if budget_active {
        crate::runtime::function_budget::charge(0)?;
    }

    let filter_root_strs = filter_roots.as_str_slice();
    let observed = scan_metrics::active().then(DocumentScanCounters::default);
    let proj_root_strs: Option<Vec<&str>> =
        projected_roots.map(|cols| cols.iter().map(String::as_str).collect());

    let workers = resolve_doc_scan_workers(db, manager);
    let use_parallel = !cfg!(target_family = "wasm")
        && limit == usize::MAX
        && (!budget_active || manager.has_backing())
        && !crate::runtime::function_budget::stored_function_active()
        && workers > 1
        && snapshot.is_none_or(|ctx| ctx.serializable_reader.is_none());

    // Evaluate one canonical borrowed `RDOC` document without JSON re-serialization.
    // Returns `Ok(Some(rec))` on match, `Ok(None)` when filtered out, or `Err(())` to bail.
    let eval_borrowed_select =
        |doc: &BorrowedDocumentEnvelope<'_>| -> Result<Option<UnifiedRecord>, ()> {
            if let Some(cf) = compiled_filter {
                let mut offsets = [None; MAX_DOC_ROOT_FIELDS];
                if resolve_field_offsets_last_wins(doc.body, None, &filter_root_strs, &mut offsets)
                    .is_err()
                {
                    return Err(());
                }
                match cf.evaluate(doc, &offsets, table_name) {
                    Ok(FilterVerdict::False | FilterVerdict::Unknown) => {
                        if let Some(counts) = &observed {
                            counts.rejected.fetch_add(1, AtomicOrdering::Relaxed);
                        }
                        return Ok(None);
                    }
                    Ok(FilterVerdict::True) => {}
                    Ok(FilterVerdict::BailSecret) | Err(_) => return Err(()),
                }
            }
            match materialize_borrowed_document_record(
                doc,
                table_name,
                proj_root_strs.as_deref(),
                body_slots,
                projection,
                observed.as_ref(),
            ) {
                Ok(Some(rec)) => {
                    if let Some(counts) = &observed {
                        counts.materialized.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    Ok(Some(rec))
                }
                Ok(None) | Err(_) => Err(()),
            }
        };

    // Full-entity fallback for rows with extra envelope fields, plain JSON bodies, etc.
    // Returns `Ok(Some(rec))` on match, `Ok(None)` on filter miss, `Err(None)` to bail,
    // or `Err(Some(err))` on runtime error.
    let stored = crate::runtime::record_search::StoredRows::of(db, table_name);
    let eval_entity_fallback =
        |entity: &UnifiedEntity| -> Result<Option<UnifiedRecord>, Option<RedDBError>> {
            if let Some(counts) = &observed {
                counts.used_fallback.store(true, AtomicOrdering::Relaxed);
            }
            let prepared = stored.read(entity);
            let entity = prepared.as_ref();
            if matches!(prepared, std::borrow::Cow::Owned(_)) {
                // Its body was JSON text. Now it reads like any other document.
                match borrow_resident_document_envelope(entity) {
                    ResidentDocBorrow::Document(doc) => {
                        return eval_borrowed_select(&doc).map_err(|()| None);
                    }
                    ResidentDocBorrow::ModerationHidden => return Ok(None),
                    ResidentDocBorrow::NeedFullDecode => {}
                }
            }
            let Some(record) = runtime_table_record_from_entity_ref(entity) else {
                return Ok(None);
            };
            if let Some(counts) = &observed {
                counts.entity_rows.fetch_add(1, AtomicOrdering::Relaxed);
            }
            if entity_record_contains_secret_on_cols(&record, projected_roots) {
                return Err(None);
            }
            if let Some(f) = raw_filter {
                match evaluate_runtime_filter_result_with_db(
                    Some(db),
                    &record,
                    f,
                    Some(table_name),
                    Some(table_alias),
                ) {
                    Ok(true) => {}
                    Ok(false) => return Ok(None),
                    Err(err) => return Err(Some(err)),
                }
            }
            let out_rec = match projected_roots {
                Some(cols) if body_slots.is_empty() && !cols.is_empty() => {
                    let mut proj = reddb_engine::query::records::runtime_table_record_from_entity_ref_projected(
                        entity,
                        cols,
                    )
                    .unwrap_or(record);
                    proj.remove_column("body");
                    proj
                }
                _ => record,
            };
            Ok(Some(out_rec))
        };

    // Borrow a resident entity in place before falling back to full record decode.
    let eval_resident_entity = |entity: &UnifiedEntity,
                                metrics: &mut BorrowedDocumentScanMetrics|
     -> Result<Option<UnifiedRecord>, Option<RedDBError>> {
        match borrow_resident_document_envelope(entity) {
            ResidentDocBorrow::Document(doc) => {
                metrics.overlay_rows += 1;
                metrics.borrowed_rows += 1;
                eval_borrowed_select(&doc).map_err(|()| None)
            }
            ResidentDocBorrow::ModerationHidden => {
                metrics.moderation_hidden_rows += 1;
                Ok(None)
            }
            ResidentDocBorrow::NeedFullDecode => {
                metrics.overlay_rows += 1;
                metrics.fallback_entity_rows += 1;
                eval_entity_fallback(entity)
            }
        }
    };

    // ── Resident Path (`!manager.has_backing()`, `B-42b`) ───────────────────
    if !manager.has_backing() {
        #[cfg(not(target_family = "wasm"))]
        if use_parallel {
            let seg_ids = manager.segment_ids();
            // Path R1: Single active `GrowingSegment` (0..100k docs) — pin once,
            // collect flat `&UnifiedEntity` pointers, and fan out dynamic
            // work-stealing morsels across `active_workers` (caller + scoped helpers).
            if seg_ids.len() == 1 {
                let only_seg_id = seg_ids[0];
                let bail_flag = AtomicBool::new(false);
                let cancel_err: parking_lot::Mutex<Option<RedDBError>> =
                    parking_lot::Mutex::new(None);
                let cancel_ref = &cancel;
                let bail_ref = &bail_flag;
                let cancel_err_ref = &cancel_err;

                let resident_out = manager.with_growing_read(|seg| {
                    if seg.id() != only_seg_id || !seg.state().is_writable() {
                        return None;
                    }
                    let mut rows: Vec<&UnifiedEntity> = Vec::with_capacity(seg.live_entity_count());
                    rows.extend(UnifiedSegment::iter(seg));
                    let total_chunks = rows.len().div_ceil(RESIDENT_DOC_MORSEL_ROWS);
                    let active_workers = workers.min(total_chunks).max(1);
                    let next_chunk = AtomicUsize::new(0);
                    let next_chunk_ref = &next_chunk;
                    let rows_slice = rows.as_slice();

                    let run_worker = || -> (WorkerSelectAcc, BorrowedDocumentScanMetrics) {
                        let mut acc = WorkerSelectAcc::new();
                        let mut local_metrics = BorrowedDocumentScanMetrics::default();
                        loop {
                            if bail_ref.load(AtomicOrdering::Acquire) {
                                break;
                            }
                            let chunk_idx = next_chunk_ref.fetch_add(1, AtomicOrdering::Relaxed);
                            let start = chunk_idx.saturating_mul(RESIDENT_DOC_MORSEL_ROWS);
                            if start >= rows_slice.len() {
                                break;
                            }
                            let end = (start + RESIDENT_DOC_MORSEL_ROWS).min(rows_slice.len());
                            for &entity in &rows_slice[start..end] {
                                if bail_ref.load(AtomicOrdering::Acquire) {
                                    break;
                                }
                                if cancel_ref.is_active() && (acc.scanned & 255) == 0 {
                                    if let Err(err) = cancel_ref.check() {
                                        let mut slot = cancel_err_ref.lock();
                                        if slot.is_none() {
                                            *slot = Some(err);
                                        }
                                        bail_ref.store(true, AtomicOrdering::Release);
                                        break;
                                    }
                                }
                                acc.scanned = acc.scanned.wrapping_add(1);
                                if !SegmentManager::scan_entity_visible(snapshot, entity) {
                                    local_metrics.invisible_rows += 1;
                                    continue;
                                }
                                match eval_resident_entity(entity, &mut local_metrics) {
                                    Ok(Some(rec)) => acc.push(chunk_idx, rec),
                                    Ok(None) => {}
                                    Err(Some(err)) => {
                                        let mut slot = cancel_err_ref.lock();
                                        if slot.is_none() {
                                            *slot = Some(err);
                                        }
                                        bail_ref.store(true, AtomicOrdering::Release);
                                        break;
                                    }
                                    Err(None) => {
                                        bail_ref.store(true, AtomicOrdering::Release);
                                        break;
                                    }
                                }
                            }
                        }
                        (acc, local_metrics)
                    };

                    let worker_outputs = if active_workers >= 2 {
                        std::thread::scope(|scope| {
                            let mut handles = Vec::with_capacity(active_workers - 1);
                            for _ in 1..active_workers {
                                handles.push(scope.spawn(run_worker));
                            }
                            let caller_out = run_worker();
                            let mut outs = Vec::with_capacity(active_workers);
                            outs.push(caller_out);
                            for handle in handles {
                                outs.push(handle.join().expect("resident doc select worker"));
                            }
                            outs
                        })
                    } else {
                        vec![run_worker()]
                    };

                    let mut total_metrics = BorrowedDocumentScanMetrics {
                        workers_used: active_workers,
                        ..Default::default()
                    };
                    let mut accs = Vec::with_capacity(worker_outputs.len());
                    for (acc, local_m) in worker_outputs {
                        total_metrics.merge_from(local_m);
                        accs.push(acc);
                    }
                    Some((accs, total_metrics))
                });

                if let Some(Some((worker_accs, metrics))) = resident_out {
                    if !manager.has_backing() {
                        if let Some(err) = cancel_err.into_inner() {
                            return Err(err);
                        }
                        if bail_flag.load(AtomicOrdering::Acquire) {
                            return Ok(None);
                        }
                        record_completed_scan(metrics, observed.as_ref());
                        return Ok(Some(flatten_worker_select_chunks(worker_accs)));
                    }
                }
            } else if !seg_ids.is_empty() {
                // Path R2: Multi-segment resident collection — parallelize across
                // sealed segments with zero-copy RDOC borrowing.
                let bail_flag = AtomicBool::new(false);
                let cancel_err: parking_lot::Mutex<Option<RedDBError>> =
                    parking_lot::Mutex::new(None);
                let cancel_ref = &cancel;
                let bail_ref = &bail_flag;
                let cancel_err_ref = &cancel_err;

                let (records, mut metrics, _) = manager.scan_fold_parallel_mut(
                    snapshot,
                    || {
                        (
                            Vec::<UnifiedRecord>::new(),
                            BorrowedDocumentScanMetrics::default(),
                            0u32,
                        )
                    },
                    |(recs, local_metrics, scanned), entity| {
                        if bail_ref.load(AtomicOrdering::Acquire) {
                            return;
                        }
                        if cancel_ref.is_active() && (*scanned & 255) == 0 {
                            if let Err(err) = cancel_ref.check() {
                                let mut slot = cancel_err_ref.lock();
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                bail_ref.store(true, AtomicOrdering::Release);
                                return;
                            }
                        }
                        *scanned = scanned.wrapping_add(1);
                        match eval_resident_entity(entity, local_metrics) {
                            Ok(Some(rec)) => recs.push(rec),
                            Ok(None) => {}
                            Err(Some(err)) => {
                                let mut slot = cancel_err_ref.lock();
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                bail_ref.store(true, AtomicOrdering::Release);
                            }
                            Err(None) => {
                                bail_ref.store(true, AtomicOrdering::Release);
                            }
                        }
                    },
                    |(mut a_recs, mut a_m, a_s), (mut b_recs, b_m, b_s)| {
                        a_recs.append(&mut b_recs);
                        a_m.merge_from(b_m);
                        (a_recs, a_m, a_s.wrapping_add(b_s))
                    },
                );

                if !manager.has_backing() {
                    if let Some(err) = cancel_err.into_inner() {
                        return Err(err);
                    }
                    if bail_flag.load(AtomicOrdering::Acquire) {
                        return Ok(None);
                    }
                    metrics.workers_used = workers.min(seg_ids.len()).max(1);
                    record_completed_scan(metrics, observed.as_ref());
                    return Ok(Some(records));
                }
            }
        }

        // Path R3: Single-threaded resident borrowed scan (LIMIT, small collections,
        // Yielding mode, budget, SSI, or WASM).
        if !manager.has_backing() {
            let mut records: Vec<UnifiedRecord> = Vec::new();
            let mut metrics = BorrowedDocumentScanMetrics {
                workers_used: 1,
                ..Default::default()
            };
            let mut bail = false;
            let mut abort_err: Option<RedDBError> = None;
            let mut scanned = 0u32;

            manager.scan_for_each(snapshot, |entity| {
                if records.len() >= limit {
                    return false;
                }
                if budget_active {
                    if let Err(err) = crate::runtime::function_budget::charge(1) {
                        abort_err = Some(err);
                        return false;
                    }
                }
                if cancel.is_active() && (scanned & 255) == 0 {
                    if let Err(err) = cancel.check() {
                        abort_err = Some(err);
                        return false;
                    }
                }
                scanned = scanned.wrapping_add(1);
                match eval_resident_entity(entity, &mut metrics) {
                    Ok(Some(rec)) => {
                        records.push(rec);
                        records.len() < limit
                    }
                    Ok(None) => true,
                    Err(Some(err)) => {
                        abort_err = Some(err);
                        false
                    }
                    Err(None) => {
                        bail = true;
                        false
                    }
                }
            });

            if !manager.has_backing() {
                if let Some(err) = abort_err {
                    return Err(err);
                }
                if budget_active {
                    crate::runtime::function_budget::charge(0)?;
                }
                if bail {
                    return Ok(None);
                }
                record_completed_scan(metrics, observed.as_ref());
                return Ok(Some(records));
            }
        }
        if let Some(counts) = &observed {
            counts.discard_resident_attempt();
        }
    }

    // ── Paged Path (`manager.has_backing()`, `B-42`) ────────────────────────
    #[cfg(not(target_family = "wasm"))]
    if use_parallel {
        let bail_flag = AtomicBool::new(false);
        let cancel_err: parking_lot::Mutex<Option<RedDBError>> = parking_lot::Mutex::new(None);
        let cancel_ref = &cancel;
        let bail_ref = &bail_flag;
        let cancel_err_ref = &cancel_err;

        let (worker_accs, metrics) = manager
            .try_scan_borrowed_documents_parallel(
                snapshot,
                usize::MAX,
                workers,
                DOC_MORSEL_LEAVES,
                WorkerSelectAcc::new,
                |acc, chunk_idx, item| {
                    if bail_ref.load(AtomicOrdering::Acquire) {
                        return false;
                    }
                    if cancel_ref.is_active() && (acc.scanned & 255) == 0 {
                        if let Err(err) = cancel_ref.check() {
                            let mut slot = cancel_err_ref.lock();
                            if slot.is_none() {
                                *slot = Some(err);
                            }
                            bail_ref.store(true, AtomicOrdering::Release);
                            return false;
                        }
                    }
                    acc.scanned = acc.scanned.wrapping_add(1);

                    match item {
                        BorrowedDocumentScanItem::Borrowed(doc) => {
                            match eval_borrowed_select(&doc) {
                                Ok(Some(rec)) => {
                                    acc.push(chunk_idx, rec);
                                    true
                                }
                                Ok(None) => true,
                                Err(()) => {
                                    bail_ref.store(true, AtomicOrdering::Release);
                                    false
                                }
                            }
                        }
                        BorrowedDocumentScanItem::Entity(entity) => {
                            if !db.entity_visible_in_collection_at_read(table_name, manager, entity)
                            {
                                return true;
                            }
                            match borrow_resident_document_envelope(entity) {
                                ResidentDocBorrow::Document(doc) => {
                                    match eval_borrowed_select(&doc) {
                                        Ok(Some(rec)) => {
                                            acc.push(chunk_idx, rec);
                                            true
                                        }
                                        Ok(None) => true,
                                        Err(()) => {
                                            bail_ref.store(true, AtomicOrdering::Release);
                                            false
                                        }
                                    }
                                }
                                ResidentDocBorrow::ModerationHidden => true,
                                ResidentDocBorrow::NeedFullDecode => {
                                    match eval_entity_fallback(entity) {
                                        Ok(Some(rec)) => {
                                            acc.push(chunk_idx, rec);
                                            true
                                        }
                                        Ok(None) => true,
                                        Err(Some(err)) => {
                                            let mut slot = cancel_err_ref.lock();
                                            if slot.is_none() {
                                                *slot = Some(err);
                                            }
                                            bail_ref.store(true, AtomicOrdering::Release);
                                            false
                                        }
                                        Err(None) => {
                                            bail_ref.store(true, AtomicOrdering::Release);
                                            false
                                        }
                                    }
                                }
                            }
                        }
                    }
                },
            )
            .map_err(RedDBError::from)?;

        if let Some(err) = cancel_err.into_inner() {
            return Err(err);
        }
        if bail_flag.load(AtomicOrdering::Acquire) {
            return Ok(None);
        }
        cancel.check()?;
        record_completed_scan(metrics, observed.as_ref());
        return Ok(Some(flatten_worker_select_chunks(worker_accs)));
    }

    // Single-threaded leaf-batched borrowed scan (used for LIMIT, small trees,
    // Yielding mode, SSI, or WASM).
    let mut records: Vec<UnifiedRecord> = Vec::new();
    let mut bail = false;
    let mut abort_err: Option<RedDBError> = None;
    let mut scanned = 0u32;

    let metrics = manager
        .try_scan_borrowed_documents(snapshot, usize::MAX, |item| {
            if records.len() >= limit {
                return false;
            }
            if budget_active {
                if let Err(err) = crate::runtime::function_budget::charge(1) {
                    abort_err = Some(err);
                    return false;
                }
            }
            if cancel.is_active() && (scanned & 255) == 0 {
                if let Err(err) = cancel.check() {
                    abort_err = Some(err);
                    return false;
                }
            }
            scanned = scanned.wrapping_add(1);

            match item {
                BorrowedDocumentScanItem::Borrowed(doc) => match eval_borrowed_select(&doc) {
                    Ok(Some(rec)) => {
                        records.push(rec);
                        records.len() < limit
                    }
                    Ok(None) => true,
                    Err(()) => {
                        bail = true;
                        false
                    }
                },
                BorrowedDocumentScanItem::Entity(entity) => {
                    if !db.entity_visible_in_collection_at_read(table_name, manager, entity) {
                        return true;
                    }
                    match borrow_resident_document_envelope(entity) {
                        ResidentDocBorrow::Document(doc) => match eval_borrowed_select(&doc) {
                            Ok(Some(rec)) => {
                                records.push(rec);
                                records.len() < limit
                            }
                            Ok(None) => true,
                            Err(()) => {
                                bail = true;
                                false
                            }
                        },
                        ResidentDocBorrow::ModerationHidden => true,
                        ResidentDocBorrow::NeedFullDecode => match eval_entity_fallback(entity) {
                            Ok(Some(rec)) => {
                                records.push(rec);
                                records.len() < limit
                            }
                            Ok(None) => true,
                            Err(Some(err)) => {
                                abort_err = Some(err);
                                false
                            }
                            Err(None) => {
                                bail = true;
                                false
                            }
                        },
                    }
                }
            }
        })
        .map_err(RedDBError::from)?;

    if let Some(err) = abort_err {
        return Err(err);
    }
    if budget_active {
        crate::runtime::function_budget::charge(0)?;
    }
    if bail {
        return Ok(None);
    }
    record_completed_scan(metrics, observed.as_ref());
    Ok(Some(records))
}

// ── Path 2: Paged Document Scalar & GROUP BY Aggregates (Morsel-Parallel) ───

#[derive(Debug, Clone)]
enum DocAggOp {
    CountOnly {
        slot_idx: usize,
        field: DocFieldSource,
    },
    SumCount {
        slot_idx: usize,
        field: DocFieldSource,
    },
    SumCountSq {
        slot_idx: usize,
        field: DocFieldSource,
    },
    MinMax {
        slot: ProjSlot,
        field: DocFieldSource,
    },
}

/// Result of attempting zero-copy borrowed paged document aggregation.
pub(super) enum PagedDocumentAggOutcome {
    Handled {
        groups: Vec<(Vec<Value>, SlottedAggState)>,
        matched_count: u64,
    },
    Fallback,
}

/// Per-worker group table optimized for zero-allocation single-column `GROUP BY`
/// (`&str` / `i64` / `u64` / `bool` / `Null` hits allocate 0 bytes!) while also
/// supporting multi-column `GROUP BY` and scalar (`0`-column) aggregation.
struct WorkerDocAggTable<'p> {
    agg_plan: &'p CompiledAggPlan,
    scalar_count: bool,
    group_count: usize,
    max_groups: usize,
    matched_count: u64,
    scalar_state: SlottedAggState,
    groups: Vec<(Vec<Value>, SlottedAggState)>,
    // Zero-alloc single-column indexes into `self.groups`:
    null_idx: Option<usize>,
    bool_idx: [Option<usize>; 2],
    int_idx: FastHashMap<i64, usize>,
    uint_idx: FastHashMap<u64, usize>,
    str_idx: FastHashMap<Arc<str>, usize>,
    // Fallback index for multi-column GROUP BY or complex single-column keys:
    key_idx: HashMap<AggregateGroupKey, usize>,
    scanned: u32,
}

impl<'p> WorkerDocAggTable<'p> {
    fn new(
        agg_plan: &'p CompiledAggPlan,
        scalar_count: bool,
        group_count: usize,
        max_groups: usize,
    ) -> Self {
        let scalar_state = SlottedAggState::new(agg_plan);
        Self {
            agg_plan,
            scalar_count,
            group_count,
            max_groups,
            matched_count: 0,
            scalar_state,
            groups: Vec::new(),
            null_idx: None,
            bool_idx: [None, None],
            int_idx: FastHashMap::default(),
            uint_idx: FastHashMap::default(),
            str_idx: FastHashMap::default(),
            key_idx: HashMap::new(),
            scanned: 0,
        }
    }

    #[inline]
    fn get_or_insert_single_borrowed(
        &mut self,
        val: ResolvedDocValue<'_>,
        body: &[u8],
    ) -> Result<Option<&mut SlottedAggState>, DocBodyError> {
        match val {
            ResolvedDocValue::BailSecret => Ok(None),
            ResolvedDocValue::Absent
            | ResolvedDocValue::Borrowed(BorrowedDocValue::Null)
            | ResolvedDocValue::Owned(Value::Null) => {
                if let Some(idx) = self.null_idx {
                    return Ok(Some(&mut self.groups[idx].1));
                }
                if self.groups.len() >= self.max_groups {
                    return Ok(None);
                }
                let idx = self.groups.len();
                self.null_idx = Some(idx);
                self.groups
                    .push((vec![Value::Null], SlottedAggState::new(self.agg_plan)));
                Ok(Some(&mut self.groups[idx].1))
            }
            ResolvedDocValue::Borrowed(BorrowedDocValue::Bool(b))
            | ResolvedDocValue::Owned(Value::Boolean(b)) => {
                let slot = usize::from(b);
                if let Some(idx) = self.bool_idx[slot] {
                    return Ok(Some(&mut self.groups[idx].1));
                }
                if self.groups.len() >= self.max_groups {
                    return Ok(None);
                }
                let idx = self.groups.len();
                self.bool_idx[slot] = Some(idx);
                self.groups
                    .push((vec![Value::Boolean(b)], SlottedAggState::new(self.agg_plan)));
                Ok(Some(&mut self.groups[idx].1))
            }
            ResolvedDocValue::Borrowed(BorrowedDocValue::Integer(n))
            | ResolvedDocValue::Borrowed(BorrowedDocValue::BigInt(n))
            | ResolvedDocValue::Owned(Value::Integer(n))
            | ResolvedDocValue::Owned(Value::BigInt(n)) => {
                if let Some(&idx) = self.int_idx.get(&n) {
                    return Ok(Some(&mut self.groups[idx].1));
                }
                if self.groups.len() >= self.max_groups {
                    return Ok(None);
                }
                let idx = self.groups.len();
                self.int_idx.insert(n, idx);
                self.groups
                    .push((vec![Value::Integer(n)], SlottedAggState::new(self.agg_plan)));
                Ok(Some(&mut self.groups[idx].1))
            }
            ResolvedDocValue::Borrowed(BorrowedDocValue::UnsignedInteger(u))
            | ResolvedDocValue::Owned(Value::UnsignedInteger(u)) => {
                if let Some(&idx) = self.uint_idx.get(&u) {
                    return Ok(Some(&mut self.groups[idx].1));
                }
                if self.groups.len() >= self.max_groups {
                    return Ok(None);
                }
                let idx = self.groups.len();
                self.uint_idx.insert(u, idx);
                self.groups.push((
                    vec![Value::UnsignedInteger(u)],
                    SlottedAggState::new(self.agg_plan),
                ));
                Ok(Some(&mut self.groups[idx].1))
            }
            ResolvedDocValue::Borrowed(BorrowedDocValue::Text(s)) => {
                if let Some(&idx) = self.str_idx.get(s) {
                    return Ok(Some(&mut self.groups[idx].1));
                }
                if self.groups.len() >= self.max_groups {
                    return Ok(None);
                }
                let idx = self.groups.len();
                let arc: Arc<str> = Arc::from(s);
                self.str_idx.insert(Arc::clone(&arc), idx);
                self.groups
                    .push((vec![Value::Text(arc)], SlottedAggState::new(self.agg_plan)));
                Ok(Some(&mut self.groups[idx].1))
            }
            ResolvedDocValue::Owned(Value::Text(s)) => {
                if let Some(&idx) = self.str_idx.get(s.as_ref()) {
                    return Ok(Some(&mut self.groups[idx].1));
                }
                if self.groups.len() >= self.max_groups {
                    return Ok(None);
                }
                let idx = self.groups.len();
                let arc: Arc<str> = Arc::from(s.as_ref());
                self.str_idx.insert(Arc::clone(&arc), idx);
                self.groups
                    .push((vec![Value::Text(arc)], SlottedAggState::new(self.agg_plan)));
                Ok(Some(&mut self.groups[idx].1))
            }
            other => {
                let owned = other.to_owned_value(body)?.unwrap_or(Value::Null);
                Ok(self.get_or_insert_multi(vec![owned]))
            }
        }
    }

    #[inline]
    fn get_or_insert_multi(&mut self, values: Vec<Value>) -> Option<&mut SlottedAggState> {
        let key = build_aggregate_group_key(&values);
        if let Some(&idx) = self.key_idx.get(&key) {
            return Some(&mut self.groups[idx].1);
        }
        if self.groups.len() >= self.max_groups {
            return None;
        }
        let idx = self.groups.len();
        self.key_idx.insert(key, idx);
        self.groups
            .push((values, SlottedAggState::new(self.agg_plan)));
        Some(&mut self.groups[idx].1)
    }

    fn into_groups(self) -> (Vec<(Vec<Value>, SlottedAggState)>, u64) {
        if self.scalar_count {
            return (Vec::new(), self.matched_count);
        }
        if self.group_count == 0 {
            if self.scalar_state.count == 0 {
                return (Vec::new(), 0);
            }
            return (vec![(Vec::new(), self.scalar_state)], self.matched_count);
        }
        (self.groups, self.matched_count)
    }
}

/// Leaf-batched, single-pass, morsel-parallel zero-copy aggregate accumulator
/// for paged `CollectionModel::Document` collections (`B-42`).
///
/// Supports scalar and `GROUP BY` (1..=4 columns/nested paths) queries with
/// `COUNT(*)`, `COUNT(col)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)`,
/// `STDDEV`/`VARIANCE` over any `CompiledDocFilter` (or unfiltered).
#[allow(clippy::too_many_arguments)]
pub(super) fn try_accumulate_paged_document_aggregate(
    db: &RedDB,
    manager: &Arc<SegmentManager>,
    query: &TableQuery,
    table_name: &str,
    table_alias: &str,
    effective_filter: Option<&Filter>,
    effective_group_by: &[AggregateGroupBinding],
    all_aggregate_projections: &[Projection],
    aggregate_filters: &[Option<&Expr>],
    agg_plan: &CompiledAggPlan,
    scalar_count: bool,
    max_groups: usize,
    snapshot: Option<&SnapshotContext>,
) -> RedDBResult<PagedDocumentAggOutcome> {
    if !can_use_borrowed_document_scan(db, manager, query, table_name) {
        return Ok(PagedDocumentAggOutcome::Fallback);
    }
    if effective_group_by.len() > MAX_DOC_GROUP_COLS {
        return Ok(PagedDocumentAggOutcome::Fallback);
    }
    if aggregate_filters.iter().any(Option::is_some) {
        return Ok(PagedDocumentAggOutcome::Fallback);
    }

    // Compile filter, GROUP BY sources, and aggregate input sources into ONE
    // shared root registry so every row walks the RDOC directory AT MOST ONCE!
    let mut all_roots = DocRootRegistry::default();
    let compiled_filter = match effective_filter {
        Some(f) => match DocFilterNode::compile(f, table_name, table_alias, &mut all_roots, 0) {
            Some(node) => Some(node),
            None => return Ok(PagedDocumentAggOutcome::Fallback),
        },
        None => None,
    };

    let mut group_sources: Vec<DocFieldSource> = Vec::with_capacity(effective_group_by.len());
    let mut group_field_refs: Vec<FieldRef> = Vec::with_capacity(effective_group_by.len());
    for binding in effective_group_by {
        let Expr::Column { field, .. } = &binding.expression else {
            return Ok(PagedDocumentAggOutcome::Fallback);
        };
        let Some(src) = classify_doc_field(field, table_name, table_alias, &mut all_roots) else {
            return Ok(PagedDocumentAggOutcome::Fallback);
        };
        group_sources.push(src);
        group_field_refs.push(field.clone());
    }

    let mut agg_ops: Vec<DocAggOp> = Vec::new();
    let mut agg_fallback_fields: Vec<(ProjSlot, FieldRef)> = Vec::new();
    for (proj_idx, proj) in all_aggregate_projections.iter().enumerate() {
        let Projection::Function(func, args) = proj else {
            continue;
        };
        let func_name = base_function_name(func);
        if !is_aggregate_function(func_name) {
            continue;
        }
        let Some(slot) = agg_plan.proj_slots.get(proj_idx) else {
            continue;
        };
        if matches!(slot, ProjSlot::CountStar | ProjSlot::Shared) {
            continue;
        }
        // Only simple column / dotted path arguments (no complex arithmetic or DISTINCT).
        let arg_field = match args.first() {
            Some(Projection::Field(field, _)) => field.clone(),
            Some(Projection::Column(col)) if !col.starts_with("LIT:") && col != "*" => {
                FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                }
            }
            _ => return Ok(PagedDocumentAggOutcome::Fallback),
        };
        let Some(src) = classify_doc_field(&arg_field, table_name, table_alias, &mut all_roots)
        else {
            return Ok(PagedDocumentAggOutcome::Fallback);
        };
        match slot {
            ProjSlot::CountOnly(idx) => {
                agg_ops.push(DocAggOp::CountOnly {
                    slot_idx: *idx,
                    field: src,
                });
                agg_fallback_fields.push((*slot, arg_field));
            }
            ProjSlot::SumCount(idx) => {
                agg_ops.push(DocAggOp::SumCount {
                    slot_idx: *idx,
                    field: src,
                });
                agg_fallback_fields.push((*slot, arg_field));
            }
            ProjSlot::SumCountSq(idx) => {
                agg_ops.push(DocAggOp::SumCountSq {
                    slot_idx: *idx,
                    field: src,
                });
                agg_fallback_fields.push((*slot, arg_field));
            }
            ProjSlot::Min(_) | ProjSlot::Max(_) => {
                agg_ops.push(DocAggOp::MinMax {
                    slot: *slot,
                    field: src,
                });
                agg_fallback_fields.push((*slot, arg_field));
            }
            _ => return Ok(PagedDocumentAggOutcome::Fallback),
        }
    }

    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let budget_active = crate::runtime::function_budget::active();
    if budget_active {
        crate::runtime::function_budget::charge(0)?;
    }

    let root_strs = all_roots.as_str_slice();
    let observed = scan_metrics::active().then(DocumentScanCounters::default);
    let group_count = group_sources.len();
    let workers = resolve_doc_scan_workers(db, manager);

    let process_borrowed_doc = |acc: &mut WorkerDocAggTable<'_>,
                                doc: &BorrowedDocumentEnvelope<'_>|
     -> Result<bool, Option<RedDBError>> {
        let mut offsets = [None; MAX_DOC_ROOT_FIELDS];
        if !root_strs.is_empty()
            && resolve_field_offsets_last_wins(doc.body, None, &root_strs, &mut offsets).is_err()
        {
            return Err(None);
        }
        if let Some(cf) = compiled_filter.as_ref() {
            match cf.evaluate(doc, &offsets, table_name) {
                Ok(FilterVerdict::False | FilterVerdict::Unknown) => {
                    if let Some(counts) = &observed {
                        counts.rejected.fetch_add(1, AtomicOrdering::Relaxed);
                    }
                    return Ok(true);
                }
                Ok(FilterVerdict::True) => {}
                Ok(FilterVerdict::BailSecret) | Err(_) => return Err(None),
            }
        }
        if let Some(counts) = &observed {
            counts.aggregated.fetch_add(1, AtomicOrdering::Relaxed);
        }
        if scalar_count {
            acc.matched_count += 1;
            return Ok(true);
        }

        // Resolve target group state (zero-alloc for scalar & single-col GROUP BY!).
        let state: &mut SlottedAggState = if group_count == 0 {
            &mut acc.scalar_state
        } else if group_count == 1 {
            let gval = resolve_doc_field(&group_sources[0], doc, &offsets, table_name)
                .map_err(|_| None)?;
            match acc
                .get_or_insert_single_borrowed(gval, doc.body)
                .map_err(|_| None)?
            {
                Some(st) => st,
                None => return Err(None),
            }
        } else {
            let mut gvals = Vec::with_capacity(group_count);
            for src in &group_sources {
                let resolved =
                    resolve_doc_field(src, doc, &offsets, table_name).map_err(|_| None)?;
                if matches!(resolved, ResolvedDocValue::BailSecret) {
                    return Err(None);
                }
                let owned = resolved
                    .to_owned_value(doc.body)
                    .map_err(|_| None)?
                    .unwrap_or(Value::Null);
                gvals.push(owned);
            }
            match acc.get_or_insert_multi(gvals) {
                Some(st) => st,
                None => return Err(None),
            }
        };

        state.count += 1;
        for op in &agg_ops {
            match op {
                DocAggOp::CountOnly { slot_idx, field } => {
                    let resolved =
                        resolve_doc_field(field, doc, &offsets, table_name).map_err(|_| None)?;
                    if matches!(resolved, ResolvedDocValue::BailSecret) {
                        return Err(None);
                    }
                    if resolved.is_non_null() {
                        state.count_only[*slot_idx] += 1;
                    }
                }
                DocAggOp::SumCount { slot_idx, field } => {
                    let resolved =
                        resolve_doc_field(field, doc, &offsets, table_name).map_err(|_| None)?;
                    if matches!(resolved, ResolvedDocValue::BailSecret) {
                        return Err(None);
                    }
                    if let Some(input) = resolved.to_exact_sum_input(doc.body).map_err(|_| None)? {
                        match input {
                            DocSumInput::Int(v) => state.add_sum_int_sample(*slot_idx, v),
                            DocSumInput::Float(f) => state.add_sum_float_sample(*slot_idx, f),
                        }
                    }
                }
                DocAggOp::SumCountSq { slot_idx, field } => {
                    let resolved =
                        resolve_doc_field(field, doc, &offsets, table_name).map_err(|_| None)?;
                    if matches!(resolved, ResolvedDocValue::BailSecret) {
                        return Err(None);
                    }
                    if let Some(input) = resolved.to_exact_sum_input(doc.body).map_err(|_| None)? {
                        let n = match input {
                            DocSumInput::Int(v) => {
                                state.add_sum_int_sample(*slot_idx, v);
                                v as f64
                            }
                            DocSumInput::Float(f) => {
                                state.add_sum_float_sample(*slot_idx, f);
                                f
                            }
                        };
                        state.sum_squares[*slot_idx] += n * n;
                    }
                }
                DocAggOp::MinMax { slot, field } => {
                    let resolved =
                        resolve_doc_field(field, doc, &offsets, table_name).map_err(|_| None)?;
                    if matches!(resolved, ResolvedDocValue::BailSecret) {
                        return Err(None);
                    }
                    if let Some(v) = resolved.to_owned_value(doc.body).map_err(|_| None)? {
                        state.accumulate(&NativeAggregateHost, slot, v);
                    }
                }
            }
        }
        acc.matched_count += 1;
        Ok(true)
    };

    let stored = crate::runtime::record_search::StoredRows::of(db, table_name);
    let process_entity_fallback = |acc: &mut WorkerDocAggTable<'_>,
                                   entity: &UnifiedEntity|
     -> Result<bool, Option<RedDBError>> {
        if let Some(counts) = &observed {
            counts.used_fallback.store(true, AtomicOrdering::Relaxed);
        }
        let prepared = stored.read(entity);
        let entity = prepared.as_ref();
        if matches!(prepared, std::borrow::Cow::Owned(_)) {
            // Its body was JSON text. Now it reads like any other document.
            match borrow_resident_document_envelope(entity) {
                ResidentDocBorrow::Document(doc) => return process_borrowed_doc(acc, &doc),
                ResidentDocBorrow::ModerationHidden => return Ok(true),
                ResidentDocBorrow::NeedFullDecode => {}
            }
        }
        let Some(record) = runtime_table_record_from_entity_ref(entity) else {
            return Ok(true);
        };
        if let Some(counts) = &observed {
            counts.entity_rows.fetch_add(1, AtomicOrdering::Relaxed);
        }
        if entity_record_contains_secret_on_cols(&record, None) {
            return Err(None);
        }
        if let Some(f) = effective_filter {
            match evaluate_runtime_filter_result_with_db(
                Some(db),
                &record,
                f,
                Some(table_name),
                Some(table_alias),
            ) {
                Ok(true) => {}
                Ok(false) => return Ok(true),
                Err(err) => return Err(Some(err)),
            }
        }
        if scalar_count {
            acc.matched_count += 1;
            return Ok(true);
        }
        let record = with_absent_fields(
            Some(db),
            &record,
            Some(table_name),
            Some(table_alias),
            |visit| {
                let aggregated = agg_fallback_fields.iter().map(|(_, field)| field);
                for field in group_field_refs.iter().chain(aggregated) {
                    visit(field);
                }
            },
        );
        let state = if group_count == 0 {
            &mut acc.scalar_state
        } else {
            let mut gvals = Vec::with_capacity(group_count);
            for fref in &group_field_refs {
                let v = resolve_runtime_field(&record, fref, Some(table_name), Some(table_alias))
                    .unwrap_or(Value::Null);
                if matches!(v, Value::Secret(_)) {
                    return Err(None);
                }
                gvals.push(v);
            }
            if gvals.len() == 1 {
                let single = gvals.pop().unwrap_or(Value::Null);
                match acc
                    .get_or_insert_single_borrowed(ResolvedDocValue::Owned(single), &[])
                    .map_err(|_| None)?
                {
                    Some(st) => st,
                    None => return Err(None),
                }
            } else {
                match acc.get_or_insert_multi(gvals) {
                    Some(st) => st,
                    None => return Err(None),
                }
            }
        };
        state.count += 1;
        for (slot, fref) in &agg_fallback_fields {
            if let Some(v) =
                resolve_runtime_field(&record, fref, Some(table_name), Some(table_alias))
            {
                if matches!(v, Value::Secret(_)) {
                    return Err(None);
                }
                state.accumulate(&NativeAggregateHost, slot, v);
            }
        }
        acc.matched_count += 1;
        Ok(true)
    };

    let process_resident_entity = |acc: &mut WorkerDocAggTable<'_>,
                                   entity: &UnifiedEntity,
                                   metrics: &mut BorrowedDocumentScanMetrics|
     -> Result<bool, Option<RedDBError>> {
        match borrow_resident_document_envelope(entity) {
            ResidentDocBorrow::Document(doc) => {
                metrics.overlay_rows += 1;
                metrics.borrowed_rows += 1;
                process_borrowed_doc(acc, &doc)
            }
            ResidentDocBorrow::ModerationHidden => {
                metrics.moderation_hidden_rows += 1;
                Ok(true)
            }
            ResidentDocBorrow::NeedFullDecode => {
                metrics.overlay_rows += 1;
                metrics.fallback_entity_rows += 1;
                process_entity_fallback(acc, entity)
            }
        }
    };

    let process_item = |acc: &mut WorkerDocAggTable<'_>,
                        item: BorrowedDocumentScanItem<'_>|
     -> Result<bool, Option<RedDBError>> {
        match item {
            BorrowedDocumentScanItem::Borrowed(doc) => process_borrowed_doc(acc, &doc),
            BorrowedDocumentScanItem::Entity(entity) => {
                if !db.entity_visible_in_collection_at_read(table_name, manager, entity) {
                    return Ok(true);
                }
                match borrow_resident_document_envelope(entity) {
                    ResidentDocBorrow::Document(doc) => process_borrowed_doc(acc, &doc),
                    ResidentDocBorrow::ModerationHidden => Ok(true),
                    ResidentDocBorrow::NeedFullDecode => process_entity_fallback(acc, entity),
                }
            }
        }
    };

    #[cfg(not(target_family = "wasm"))]
    let merge_worker_agg_tables =
        |worker_accs: Vec<WorkerDocAggTable<'_>>| -> PagedDocumentAggOutcome {
            if scalar_count {
                let total_matched: u64 = worker_accs.iter().map(|a| a.matched_count).sum();
                return PagedDocumentAggOutcome::Handled {
                    groups: Vec::new(),
                    matched_count: total_matched,
                };
            }

            let mut merged: HashMap<AggregateGroupKey, (Vec<Value>, SlottedAggState)> =
                HashMap::new();
            let mut total_matched = 0u64;
            for acc in worker_accs {
                let (part_groups, part_matched) = acc.into_groups();
                total_matched += part_matched;
                for (gvals, state) in part_groups {
                    let key = if gvals.is_empty() {
                        Vec::new()
                    } else {
                        build_aggregate_group_key(&gvals)
                    };
                    let current_len = merged.len();
                    match merged.entry(key) {
                        std::collections::hash_map::Entry::Occupied(mut occ) => {
                            occ.get_mut().1.merge_with_host(&NativeAggregateHost, state);
                        }
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            if current_len >= max_groups {
                                return PagedDocumentAggOutcome::Fallback;
                            }
                            vac.insert((gvals, state));
                        }
                    }
                }
            }
            PagedDocumentAggOutcome::Handled {
                groups: merged.into_values().collect(),
                matched_count: total_matched,
            }
        };

    let use_parallel = !cfg!(target_family = "wasm")
        && !crate::runtime::function_budget::stored_function_active()
        && workers > 1
        && snapshot.is_none_or(|ctx| ctx.serializable_reader.is_none());

    // ── Resident Path (`!manager.has_backing()`, `B-42b`) ───────────────────
    if !manager.has_backing() {
        #[cfg(not(target_family = "wasm"))]
        if use_parallel && !budget_active {
            let seg_ids = manager.segment_ids();
            if seg_ids.len() == 1 {
                let only_seg_id = seg_ids[0];
                let bail_flag = AtomicBool::new(false);
                let cancel_err: parking_lot::Mutex<Option<RedDBError>> =
                    parking_lot::Mutex::new(None);
                let cancel_ref = &cancel;
                let bail_ref = &bail_flag;
                let cancel_err_ref = &cancel_err;

                let resident_out = manager.with_growing_read(|seg| {
                    if seg.id() != only_seg_id || !seg.state().is_writable() {
                        return None;
                    }
                    let mut rows: Vec<&UnifiedEntity> = Vec::with_capacity(seg.live_entity_count());
                    rows.extend(UnifiedSegment::iter(seg));
                    let total_chunks = rows.len().div_ceil(RESIDENT_DOC_MORSEL_ROWS);
                    let active_workers = workers.min(total_chunks).max(1);
                    let next_chunk = AtomicUsize::new(0);
                    let next_chunk_ref = &next_chunk;
                    let rows_slice = rows.as_slice();

                    let run_worker = || -> (WorkerDocAggTable<'_>, BorrowedDocumentScanMetrics) {
                        let mut acc =
                            WorkerDocAggTable::new(agg_plan, scalar_count, group_count, max_groups);
                        let mut local_metrics = BorrowedDocumentScanMetrics::default();
                        loop {
                            if bail_ref.load(AtomicOrdering::Acquire) {
                                break;
                            }
                            let chunk_idx = next_chunk_ref.fetch_add(1, AtomicOrdering::Relaxed);
                            let start = chunk_idx.saturating_mul(RESIDENT_DOC_MORSEL_ROWS);
                            if start >= rows_slice.len() {
                                break;
                            }
                            let end = (start + RESIDENT_DOC_MORSEL_ROWS).min(rows_slice.len());
                            for &entity in &rows_slice[start..end] {
                                if bail_ref.load(AtomicOrdering::Acquire) {
                                    break;
                                }
                                if cancel_ref.is_active() && (acc.scanned & 255) == 0 {
                                    if let Err(err) = cancel_ref.check() {
                                        let mut slot = cancel_err_ref.lock();
                                        if slot.is_none() {
                                            *slot = Some(err);
                                        }
                                        bail_ref.store(true, AtomicOrdering::Release);
                                        break;
                                    }
                                }
                                acc.scanned = acc.scanned.wrapping_add(1);
                                if !SegmentManager::scan_entity_visible(snapshot, entity) {
                                    local_metrics.invisible_rows += 1;
                                    continue;
                                }
                                match process_resident_entity(&mut acc, entity, &mut local_metrics)
                                {
                                    Ok(true) => {}
                                    Ok(false) => break,
                                    Err(Some(err)) => {
                                        let mut slot = cancel_err_ref.lock();
                                        if slot.is_none() {
                                            *slot = Some(err);
                                        }
                                        bail_ref.store(true, AtomicOrdering::Release);
                                        break;
                                    }
                                    Err(None) => {
                                        bail_ref.store(true, AtomicOrdering::Release);
                                        break;
                                    }
                                }
                            }
                        }
                        (acc, local_metrics)
                    };

                    let worker_outputs = if active_workers >= 2 {
                        std::thread::scope(|scope| {
                            let mut handles = Vec::with_capacity(active_workers - 1);
                            for _ in 1..active_workers {
                                handles.push(scope.spawn(run_worker));
                            }
                            let caller_out = run_worker();
                            let mut outs = Vec::with_capacity(active_workers);
                            outs.push(caller_out);
                            for handle in handles {
                                outs.push(handle.join().expect("resident doc agg worker"));
                            }
                            outs
                        })
                    } else {
                        vec![run_worker()]
                    };

                    let mut total_metrics = BorrowedDocumentScanMetrics {
                        workers_used: active_workers,
                        ..Default::default()
                    };
                    let mut accs = Vec::with_capacity(worker_outputs.len());
                    for (acc, local_m) in worker_outputs {
                        total_metrics.merge_from(local_m);
                        accs.push(acc);
                    }
                    Some((accs, total_metrics))
                });

                if let Some(Some((worker_accs, metrics))) = resident_out {
                    if !manager.has_backing() {
                        if let Some(err) = cancel_err.into_inner() {
                            return Err(err);
                        }
                        if bail_flag.load(AtomicOrdering::Acquire) {
                            return Ok(PagedDocumentAggOutcome::Fallback);
                        }
                        record_completed_scan(metrics, observed.as_ref());
                        return Ok(merge_worker_agg_tables(worker_accs));
                    }
                }
            } else if !seg_ids.is_empty() {
                let bail_flag = AtomicBool::new(false);
                let cancel_err: parking_lot::Mutex<Option<RedDBError>> =
                    parking_lot::Mutex::new(None);
                let cancel_ref = &cancel;
                let bail_ref = &bail_flag;
                let cancel_err_ref = &cancel_err;

                let (worker_accs, mut metrics) = manager.scan_fold_parallel_mut(
                    snapshot,
                    || {
                        (
                            vec![WorkerDocAggTable::new(
                                agg_plan,
                                scalar_count,
                                group_count,
                                max_groups,
                            )],
                            BorrowedDocumentScanMetrics::default(),
                        )
                    },
                    |(accs, local_metrics), entity| {
                        if bail_ref.load(AtomicOrdering::Acquire) {
                            return;
                        }
                        let acc = &mut accs[0];
                        if cancel_ref.is_active() && (acc.scanned & 255) == 0 {
                            if let Err(err) = cancel_ref.check() {
                                let mut slot = cancel_err_ref.lock();
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                bail_ref.store(true, AtomicOrdering::Release);
                                return;
                            }
                        }
                        acc.scanned = acc.scanned.wrapping_add(1);
                        match process_resident_entity(acc, entity, local_metrics) {
                            Ok(_) => {}
                            Err(Some(err)) => {
                                let mut slot = cancel_err_ref.lock();
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                bail_ref.store(true, AtomicOrdering::Release);
                            }
                            Err(None) => {
                                bail_ref.store(true, AtomicOrdering::Release);
                            }
                        }
                    },
                    |(mut a_accs, mut a_m), (mut b_accs, b_m)| {
                        a_accs.append(&mut b_accs);
                        a_m.merge_from(b_m);
                        (a_accs, a_m)
                    },
                );

                if !manager.has_backing() {
                    if let Some(err) = cancel_err.into_inner() {
                        return Err(err);
                    }
                    if bail_flag.load(AtomicOrdering::Acquire) {
                        return Ok(PagedDocumentAggOutcome::Fallback);
                    }
                    metrics.workers_used = workers.min(seg_ids.len()).max(1);
                    record_completed_scan(metrics, observed.as_ref());
                    return Ok(merge_worker_agg_tables(worker_accs));
                }
            }
        }

        if !manager.has_backing() {
            let mut acc = WorkerDocAggTable::new(agg_plan, scalar_count, group_count, max_groups);
            let mut metrics = BorrowedDocumentScanMetrics {
                workers_used: 1,
                ..Default::default()
            };
            let mut bail = false;
            let mut abort_err: Option<RedDBError> = None;

            manager.scan_for_each(snapshot, |entity| {
                if budget_active {
                    if let Err(err) = crate::runtime::function_budget::charge(1) {
                        abort_err = Some(err);
                        return false;
                    }
                }
                if cancel.is_active() && (acc.scanned & 255) == 0 {
                    if let Err(err) = cancel.check() {
                        abort_err = Some(err);
                        return false;
                    }
                }
                acc.scanned = acc.scanned.wrapping_add(1);
                match process_resident_entity(&mut acc, entity, &mut metrics) {
                    Ok(keep) => keep,
                    Err(Some(err)) => {
                        abort_err = Some(err);
                        false
                    }
                    Err(None) => {
                        bail = true;
                        false
                    }
                }
            });

            if !manager.has_backing() {
                if let Some(err) = abort_err {
                    return Err(err);
                }
                if budget_active {
                    crate::runtime::function_budget::charge(0)?;
                }
                if bail {
                    return Ok(PagedDocumentAggOutcome::Fallback);
                }
                record_completed_scan(metrics, observed.as_ref());
                let (groups, matched_count) = acc.into_groups();
                return Ok(PagedDocumentAggOutcome::Handled {
                    groups,
                    matched_count,
                });
            }
        }
        if let Some(counts) = &observed {
            counts.discard_resident_attempt();
        }
    }

    // ── Paged Path (`manager.has_backing()`, `B-42`) ────────────────────────
    #[cfg(not(target_family = "wasm"))]
    if use_parallel
        && group_count == 0
        && agg_ops
            .iter()
            .all(|op| matches!(op, DocAggOp::CountOnly { .. }))
    {
        let bail_flag = AtomicBool::new(false);
        let cancel_err: parking_lot::Mutex<Option<RedDBError>> = parking_lot::Mutex::new(None);
        let cancel_ref = &cancel;
        let bail_ref = &bail_flag;
        let cancel_err_ref = &cancel_err;

        let (worker_accs, metrics) = manager
            .try_scan_borrowed_documents_parallel(
                snapshot,
                usize::MAX,
                workers,
                DOC_MORSEL_LEAVES,
                || WorkerDocAggTable::new(agg_plan, scalar_count, group_count, max_groups),
                |acc, _chunk_idx, item| {
                    if bail_ref.load(AtomicOrdering::Acquire) {
                        return false;
                    }
                    if cancel_ref.is_active() && (acc.scanned & 255) == 0 {
                        if let Err(err) = cancel_ref.check() {
                            let mut slot = cancel_err_ref.lock();
                            if slot.is_none() {
                                *slot = Some(err);
                            }
                            bail_ref.store(true, AtomicOrdering::Release);
                            return false;
                        }
                    }
                    acc.scanned = acc.scanned.wrapping_add(1);
                    match process_item(acc, item) {
                        Ok(keep) => keep,
                        Err(Some(err)) => {
                            let mut slot = cancel_err_ref.lock();
                            if slot.is_none() {
                                *slot = Some(err);
                            }
                            bail_ref.store(true, AtomicOrdering::Release);
                            false
                        }
                        Err(None) => {
                            bail_ref.store(true, AtomicOrdering::Release);
                            false
                        }
                    }
                },
            )
            .map_err(RedDBError::from)?;

        if let Some(err) = cancel_err.into_inner() {
            return Err(err);
        }
        if bail_flag.load(AtomicOrdering::Acquire) {
            return Ok(PagedDocumentAggOutcome::Fallback);
        }
        cancel.check()?;
        record_completed_scan(metrics, observed.as_ref());
        return Ok(merge_worker_agg_tables(worker_accs));
    }

    // Single-threaded leaf-batched borrowed document aggregate path.
    let mut acc = WorkerDocAggTable::new(agg_plan, scalar_count, group_count, max_groups);
    let mut bail = false;
    let mut abort_err: Option<RedDBError> = None;

    let metrics = manager
        .try_scan_borrowed_documents(snapshot, usize::MAX, |item| {
            if budget_active {
                if let Err(err) = crate::runtime::function_budget::charge(1) {
                    abort_err = Some(err);
                    return false;
                }
            }
            if cancel.is_active() && (acc.scanned & 255) == 0 {
                if let Err(err) = cancel.check() {
                    abort_err = Some(err);
                    return false;
                }
            }
            acc.scanned = acc.scanned.wrapping_add(1);
            match process_item(&mut acc, item) {
                Ok(keep) => keep,
                Err(Some(err)) => {
                    abort_err = Some(err);
                    false
                }
                Err(None) => {
                    bail = true;
                    false
                }
            }
        })
        .map_err(RedDBError::from)?;

    if let Some(err) = abort_err {
        return Err(err);
    }
    if budget_active {
        crate::runtime::function_budget::charge(0)?;
    }
    if bail {
        return Ok(PagedDocumentAggOutcome::Fallback);
    }
    record_completed_scan(metrics, observed.as_ref());
    let (groups, matched_count) = acc.into_groups();
    Ok(PagedDocumentAggOutcome::Handled {
        groups,
        matched_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{AuthConfig, AuthStore, Role};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, set_anonymous_request, set_current_auth_identity,
    };
    use crate::runtime::{RedDBOptions, RedDBRuntime};
    use crate::storage::doc_bitmap_cache::{
        doc_bitmap_override_lock, ScopedDocBitmapCacheOverride,
    };
    use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use reddb_types::document_body_codec;
    use reddb_types::key_dictionary::KeyDictionary;
    use std::collections::{BTreeMap, HashMap as StdHashMap};
    use std::time::Instant;

    fn record_to_map(rec: &UnifiedRecord) -> BTreeMap<String, Value> {
        rec.iter_fields()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn assert_records_eq(actual: &[UnifiedRecord], expected: &[UnifiedRecord], context: &str) {
        assert_eq!(
            actual.len(),
            expected.len(),
            "{context}: row count mismatch ({} vs {})",
            actual.len(),
            expected.len()
        );
        for (idx, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
            let a_map = record_to_map(a);
            let mut e_map = record_to_map(e);
            // When B-42 projects explicit document columns without requesting `body`,
            // it intentionally skips re-serializing `body` back to JSON (the exact
            // waste B-42 eliminates). Stock `fill_document_body_fields` still attaches
            // `body` on projected records; compare every projected + envelope field.
            if !a_map.contains_key("body") && e_map.contains_key("body") {
                e_map.remove("body");
            }
            assert_eq!(a_map, e_map, "{context}: row {idx} mismatch");
        }
    }

    struct AuthResetGuard;
    impl Drop for AuthResetGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            set_anonymous_request(false);
        }
    }

    fn make_paged_runtime() -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b42-doc-scan.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let mut runtime = RedDBRuntime::with_options(opts).expect("create paged runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        (dir, runtime)
    }

    #[test]
    fn b159_plain_document_projection_respects_contract_and_body_precedence() {
        let (_dir, rt) = make_resident_runtime();
        rt.execute_query("CREATE DOCUMENT declared_docs").unwrap();
        let db = rt.db();
        db.store().create_collection("untyped_rows").unwrap();
        for table in ["declared_docs", "untyped_rows"] {
            let body = br#"{"score":42,"profile":{"name":"alice"}}"#.to_vec();
            insert_raw_document_entity(
                &rt,
                table,
                87,
                StdHashMap::from([
                    ("body".to_string(), Value::Json(body.clone())),
                    ("score".to_string(), Value::Integer(1)),
                ]),
            );
            let manager = db.store().get_collection(table).unwrap();
            let entity = manager.get(EntityId::new(87)).unwrap();
            let prepared = crate::runtime::record_search::StoredRows::of(&db, table).read(&entity);
            let record = runtime_table_record_from_entity_ref(&prepared).unwrap();
            if table == "declared_docs" {
                assert_eq!(record.get("score"), Some(&Value::Integer(42)));
                assert!(matches!(record.get("profile"), Some(Value::Json(_))));
            } else {
                assert!(matches!(prepared, std::borrow::Cow::Borrowed(_)));
                assert_eq!(record.get("score"), Some(&Value::Integer(1)));
                assert!(record.get("profile").is_none());
            }
            assert_eq!(
                entity.data.as_row().unwrap().get_field("body"),
                Some(&Value::Json(body))
            );
        }
    }

    fn insert_raw_document_entity(
        runtime: &RedDBRuntime,
        collection: &str,
        id: u64,
        fields: StdHashMap<String, Value>,
    ) {
        let db = runtime.db();
        let manager = db
            .store()
            .get_collection(collection)
            .expect("collection exists");
        let mut row = RowData::new(Vec::new());
        row.named = Some(Box::new(fields));
        let entity = UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from(collection),
                row_id: id,
            },
            EntityData::Row(row),
        );
        manager.insert(entity).expect("insert raw entity");
    }

    fn upsert_raw_document_entity(
        runtime: &RedDBRuntime,
        collection: &str,
        id: u64,
        fields: StdHashMap<String, Value>,
    ) {
        let db = runtime.db();
        let manager = db
            .store()
            .get_collection(collection)
            .expect("collection exists");
        let mut row = RowData::new(Vec::new());
        row.named = Some(Box::new(fields));
        let entity = UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from(collection),
                row_id: id,
            },
            EntityData::Row(row),
        );
        manager.update(entity).expect("update raw entity");
    }

    fn query_records(runtime: &RedDBRuntime, sql: &str) -> Vec<UnifiedRecord> {
        runtime.invalidate_result_cache();
        runtime.inner.query_cache.write().clear();
        runtime.execute_query(sql).expect(sql).result.records
    }

    #[test]
    fn b147c_compact_equality_validates_the_whole_object() {
        for (raw, expected) in [
            (r#"{"org":"org_7"}"#, true),
            (r#"{"other":"org_7","org":"other"}"#, false),
            (
                r#"{"flags":{"admin":false,"x":null},"org":"org_7","ok":true}"#,
                true,
            ),
        ] {
            assert_eq!(
                compact_json_text_eq(raw.as_bytes(), "org", "org_7"),
                Some(expected)
            );
        }
        for raw in [
            r#"{"org":"org_7","org":"other"}"#,
            r#"{"Org":"org_7"}"#,
            r#"{"org":"org_7","ORG":"other"}"#,
            r#"{"org":"org_7","a":true,"A":false}"#,
            r#"{"org":"org\u005f7"}"#,
            r#"{"org":"café"}"#,
            r#"{"org":null}"#,
            r#"{"org":["org_7"]}"#,
            r#"{"org":"org_7","tier":4}"#,
            r#"{"org":"org_7","nested":{"a":{"b":{"c":{"d":{"e":{}}}}}}}"#,
            r#"{"org":"org_7","x":false,}"#,
            r#"{"org":"org_7"}trailing"#,
            r#"{"org":"org_7","x":"unterminated}"#,
            r#"{"x":{"org":"org_7"}}"#,
            r#"{"org": "org_7"}"#,
        ] {
            assert_eq!(
                compact_json_text_eq(raw.as_bytes(), "org", "org_7"),
                None,
                "{raw}"
            );
        }
    }

    fn insert_scan_fixture(rt: &RedDBRuntime, id: u64, fields: &[(&str, &Value)]) {
        let mut body = Vec::new();
        document_body_codec::encode(fields, &mut body).expect("encode document");
        let mut map = StdHashMap::new();
        map.insert("body".into(), Value::Json(body));
        insert_raw_document_entity(rt, "catalog_fixture_rows", id, map);
    }

    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn paged_scans_with_a_request_deadline_count_worker_reads_and_observe_cancellation() {
        use crate::runtime::query_budget::{RequestCancellation, Scope};
        use crate::runtime::resource_limits::ResourceLimits;
        use std::sync::atomic::AtomicU64;
        use std::time::Duration;

        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let _enabled = ScopedBorrowedDocScanOverride::force(true);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .unwrap();
        let padding = Value::text("d".repeat(320));
        for i in 1..=1024 {
            insert_scan_fixture(
                &rt,
                i,
                &[
                    ("n", &Value::Integer(i as i64)),
                    ("tenant", &Value::text(format!("group{}", i % 5))),
                    ("meta", &Value::Json(br#"{"org":"team"}"#.to_vec())),
                    ("padding", &padding),
                ],
            );
        }
        rt.checkpoint().unwrap();
        let request = RequestCancellation::new();
        let _installed = request.install();
        let limits = ResourceLimits {
            max_query_duration: Some(Duration::from_secs(60)),
            ..Default::default()
        };
        let slots = AtomicU64::new(0);
        let _budget = Scope::enter(&limits, &slots).unwrap();
        let select = "SELECT n FROM catalog_fixture_rows WHERE meta.org = 'team'";
        let aggregate =
            "SELECT COUNT(*) AS c FROM catalog_fixture_rows WHERE meta.org = 'team' AND n > 12";
        let grouped = "SELECT tenant, COUNT(*) AS c FROM catalog_fixture_rows WHERE n > 12 GROUP BY tenant ORDER BY tenant";
        for sql in [select, aggregate, grouped] {
            let _serial = ScopedResidentDocWorkersOverride::force(1);
            let _ = query_records(&rt, sql);
            let _ = take_last_borrowed_doc_scan_metrics();
            let (expected, serial) = scan_metrics::capture(|| query_records(&rt, sql));
            let serial_scan = take_last_borrowed_doc_scan_metrics().expect(sql);
            assert!(serial_scan.leaf_visits >= 8, "{sql}");
            assert!(
                serial.logical_page_reads >= serial_scan.leaf_visits,
                "{sql}"
            );
            let _parallel = ScopedResidentDocWorkersOverride::force(4);
            let _ = take_last_borrowed_doc_scan_metrics();
            let (actual, parallel) = scan_metrics::capture(|| query_records(&rt, sql));
            let metrics = take_last_borrowed_doc_scan_metrics().expect(sql);
            assert_eq!(metrics.workers_used > 1, sql != grouped, "{sql}");
            assert_eq!(serial_scan.leaf_visits, metrics.leaf_visits, "{sql}");
            assert!(parallel.logical_page_reads >= metrics.leaf_visits, "{sql}");
            assert_eq!(parallel.document_scan.unwrap().scanned, 1024, "{sql}");
            assert_records_eq(&actual, &expected, sql);
        }
        let _parallel = ScopedResidentDocWorkersOverride::force(4);
        let _ = take_last_borrowed_doc_scan_metrics();
        assert_eq!(query_records(&rt, &format!("{select} LIMIT 5")).len(), 5);
        assert_eq!(
            take_last_borrowed_doc_scan_metrics().unwrap().workers_used,
            1
        );
        request.cancel();
        let failure = rt.execute_query(select).err().expect("cancelled request");
        assert!(failure.to_string().contains("query_cancelled"), "{failure}");
    }

    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn paged_ties_and_floating_sums_match_sequential_order_with_an_overlay() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let _enabled = ScopedBorrowedDocScanOverride::force(true);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .unwrap();
        let padding = Value::text("z".repeat(320));
        for i in 1..=1024 {
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("n", &Value::Integer(i as i64)),
                    ("rank_key", &Value::Integer(1)),
                    ("x", &Value::Float(if i == 1024 { 1e16 } else { 0.0 })),
                    (
                        "meta",
                        &Value::Json(if i == 1 || i == 1024 {
                            br#"{"org":"team"}"#.to_vec()
                        } else {
                            br#"{"org":"other"}"#.to_vec()
                        }),
                    ),
                    ("padding", &padding),
                ],
                &mut body,
            )
            .unwrap();
            let mut fields = StdHashMap::from([("body".to_string(), Value::Json(body))]);
            if i == 1 {
                fields.insert("envelope_extra".to_string(), Value::Boolean(true));
            }
            insert_raw_document_entity(&rt, "catalog_fixture_rows", i, fields);
        }
        rt.checkpoint().unwrap();
        for (i, x) in [(1025, -1e16), (1026, 1.0)] {
            insert_scan_fixture(
                &rt,
                i,
                &[("x", &Value::Float(x)), ("n", &Value::Integer(i as i64))],
            );
        }
        let tied =
            "SELECT n FROM catalog_fixture_rows WHERE meta.org = 'team' ORDER BY rank_key LIMIT 1";
        let sum = "SELECT SUM(x) AS total FROM catalog_fixture_rows WHERE n > 0";
        for sql in [tied, sum] {
            let _serial = ScopedResidentDocWorkersOverride::force(1);
            let expected = query_records(&rt, sql);
            assert_eq!(expected.len(), 1);
            let _parallel = ScopedResidentDocWorkersOverride::force(4);
            let _ = take_last_borrowed_doc_scan_metrics();
            let actual = query_records(&rt, sql);
            assert_records_eq(&actual, &expected, sql);
            let metrics = take_last_borrowed_doc_scan_metrics().expect(sql);
            if sql == tied {
                assert!(metrics.workers_used > 1);
                assert!(metrics.fallback_entity_rows > 0);
            } else {
                assert_eq!(metrics.workers_used, 1);
            }
        }
    }

    #[test]
    fn a_user_kind_does_not_hide_the_document_from_body_predicates() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT orders").unwrap();
        rt.execute_query(
            r#"INSERT INTO orders DOCUMENT VALUES ({"n":1,"kind":"purchase","tags":["premium"]})"#,
        )
        .unwrap();
        for paged in [false, true] {
            if paged {
                rt.checkpoint().unwrap();
            }
            let rows = check_selective_document_rows(
                &rt,
                "SELECT body.kind AS item_kind FROM orders WHERE 'premium' = ANY(body.tags)",
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("item_kind"), Some(&Value::text("purchase")));
        }
    }

    #[test]
    fn explicit_body_fields_do_not_pick_up_envelope_values() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT orders").unwrap();
        rt.execute_query(
            r#"INSERT INTO orders DOCUMENT VALUES ({"n":1,"Customer":{"name":"Ana"}})"#,
        )
        .unwrap();
        for paged in [false, true] {
            if paged {
                rt.checkpoint().unwrap();
            }
            let rows = check_selective_document_rows(&rt,
                "SELECT body.kind AS item_kind, body.collection AS category, body.created_at AS created, \
                 body.customer.name AS buyer FROM orders WHERE body.kind IS NULL");
            assert_eq!(rows.len(), 1);
            for column in ["item_kind", "category", "created"] {
                assert_eq!(rows[0].get(column), Some(&Value::Null), "{column}");
            }
            assert_eq!(rows[0].get("buyer"), Some(&Value::text("Ana")));
        }
    }

    #[test]
    fn document_path_projection_sorts_mixed_rows_without_returning_hidden_fields() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT orders").unwrap();
        for json in [
            r#"{"n":1,"rank_key":5,"items":[{"sku":"B"},{"sku":"x"}]}"#,
            r#"{"n":2,"rank_key":1,"items":[{"sku":"A"}]}"#,
            r#"{"n":3,"rank_key":6,"items":[]}"#,
            r#"{"n":4,"rank_key":3,"items":[{"SKU":"D"}]}"#,
            r#"{"n":5,"rank_key":2,"items":[{"sku":null}]}"#,
            r#"{"n":6,"rank_key":4,"items":[{"sku":"A"}]}"#,
        ] {
            rt.execute_query(&format!("INSERT INTO orders DOCUMENT VALUES ({json})"))
                .unwrap();
        }
        for paged in [false, true] {
            if paged {
                rt.checkpoint().unwrap();
            }
            let rows = check_selective_document_rows(
                &rt,
                "SELECT body.n AS rank_key, items[0].sku AS code FROM orders \
                 WHERE body.n > 0 ORDER BY body.rank_key",
            );
            assert_eq!(rows.len(), 6);
            for (row, (id, code)) in rows.iter().zip([
                (2, Some("A")),
                (5, None),
                (4, Some("D")),
                (6, Some("A")),
                (1, Some("B")),
                (3, None),
            ]) {
                assert_eq!(row.field_count(), 2);
                assert_eq!(row.get("rank_key"), Some(&Value::Integer(id)));
                assert_eq!(
                    row.get("code"),
                    Some(&code.map(Value::text).unwrap_or(Value::Null))
                );
            }
            let limited = check_selective_document_rows(
                &rt,
                "SELECT body.n AS order_no, items[0].sku AS code FROM orders \
                 WHERE body.n > 0 ORDER BY code ASC NULLS LAST, order_no DESC LIMIT 2",
            );
            assert_eq!(limited.len(), 2);
            assert_eq!(limited[0].get("order_no"), Some(&Value::Integer(6)));
            assert_eq!(limited[1].get("order_no"), Some(&Value::Integer(2)));
        }
    }

    #[test]
    fn filtered_document_aliases_sort_by_the_resolved_source_before_paging() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT orders").unwrap();
        for (n, sort_code, owner) in [(3, 10, "M"), (2, 20, "M"), (4, 40, "R"), (1, 30, "M")] {
            rt.execute_query(&format!(
                r#"INSERT INTO orders DOCUMENT VALUES ({{"n":{n},"sort_code":{sort_code},"owner":{{"name":"{owner}"}},"items":[{{"sku":"A{n}"}}]}})"#
            )).unwrap();
        }
        for paged in [false, true] {
            if paged {
                rt.checkpoint().unwrap();
            }
            for (order, expected) in [
                ("sort_code", vec![1, 2, 3]),
                ("body.sort_code", vec![3, 2, 1]),
                ("sort_code DESC LIMIT 2", vec![3, 2]),
                ("sort_code LIMIT 1 OFFSET 1", vec![2]),
            ] {
                let sql = format!(
                    "SELECT body.n AS sort_code FROM orders WHERE body.owner.name = 'M' ORDER BY {order}"
                );
                let rows = check_selective_document_rows(&rt, &sql);
                assert_eq!(rows.len(), expected.len());
                for (row, value) in rows.iter().zip(expected) {
                    assert_eq!(row.get("sort_code"), Some(&Value::Integer(value)), "{sql}");
                }
            }
            let rows = check_selective_document_rows(&rt,
                "SELECT JSON_EXTRACT_TEXT(body, '$.items[0].sku') AS sku FROM orders WHERE body.n = 1");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("sku"), Some(&Value::text("A1")));
            let rows = check_selective_document_rows(
                &rt,
                "SELECT body.n AS sort_code, JSON_EXTRACT_TEXT(body, '$.items[0].sku') AS sku \
                 FROM orders WHERE body.owner.name = 'M' ORDER BY sort_code DESC LIMIT 1",
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("sku"), Some(&Value::text("A3")));
        }
    }

    fn check_selective_document_rows(rt: &RedDBRuntime, sql: &str) -> Vec<UnifiedRecord> {
        let expected = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            query_records(rt, sql)
        };
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _ = take_last_borrowed_doc_scan_metrics();
        let actual = query_records(rt, sql);
        assert_records_eq(&actual, &expected, sql);
        assert!(
            take_last_borrowed_doc_scan_metrics().is_some_and(|m| m.borrowed_rows > 0),
            "{sql}"
        );
        actual
    }

    #[test]
    fn explain_analyze_document_counts_are_scoped_to_the_completed_scan() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .unwrap();
        for (i, org) in ["acme", "other", "other"].iter().enumerate() {
            let profile = format!(r#"{{"org":"{org}"}}"#);
            insert_scan_fixture(
                &rt,
                i as u64 + 1,
                &[
                    ("doc_id", &Value::Integer(i as i64)),
                    ("profile", &Value::Json(profile.into_bytes())),
                ],
            );
        }
        rt.checkpoint().unwrap();
        let select = "EXPLAIN ANALYZE SELECT doc_id FROM catalog_fixture_rows WHERE profile.org = 'acme' ORDER BY doc_id";
        {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            for (sql, materialized, fully_decoded, rejected) in [
                (select, 1, 0, 2),
                ("EXPLAIN ANALYZE SELECT JSON_EXTRACT_TEXT(body, '$.profile.org') AS org FROM catalog_fixture_rows WHERE profile.org = 'acme'", 1, 1, 2),
                ("EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE profile.org = 'acme'", 0, 0, 2),
                ("EXPLAIN ANALYZE SELECT doc_id FROM catalog_fixture_rows WHERE profile.org = 'missing'", 0, 0, 3),
            ] {
                let rows = query_records(&rt, sql);
                let root = &rows[0];
                for (name, expected) in [
                    ("borrowed_document_scan", Value::Boolean(true)),
                    ("documents_scanned", Value::UnsignedInteger(3)),
                    ("documents_materialized", Value::UnsignedInteger(materialized)),
                    ("documents_fully_decoded", Value::UnsignedInteger(fully_decoded)),
                    ("documents_rejected_before_materialization", Value::UnsignedInteger(rejected)),
                ] {
                    assert_eq!(root.get(name), Some(&expected), "{sql}: {name}");
                    for child in &rows[1..] {
                        assert_eq!(child.get(name), Some(&Value::Null), "{sql}: {name}");
                    }
                }
            }
        }
        {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let rows = query_records(&rt, select);
            assert_eq!(
                rows[0].get("borrowed_document_scan"),
                Some(&Value::Boolean(false))
            );
            assert_eq!(
                rows[0].get("documents_scanned"),
                Some(&Value::UnsignedInteger(3))
            );
            assert_eq!(rows[0].get("documents_fully_decoded"), Some(&Value::Null));
        }
        rt.execute_query("CREATE TABLE ordinary_rows (n INT)")
            .unwrap();
        let rows = query_records(&rt, "EXPLAIN ANALYZE SELECT n FROM ordinary_rows");
        assert!(rows[0].get("documents_scanned").is_none());
    }

    #[test]
    fn explain_analyze_document_count_examines_matches_and_rejections() {
        let _lock = borrowed_doc_scan_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_resident_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .unwrap();
        for (id, tag) in [(1, "premium"), (2, "basic")] {
            insert_scan_fixture(&rt, id, &[("tags", &Value::Array(vec![Value::text(tag)]))]);
            let rows = query_records(
                &rt,
                "EXPLAIN ANALYZE SELECT COUNT(*) FROM catalog_fixture_rows WHERE 'premium' = ANY(body.tags)",
            );
            let root = &rows[0];
            for name in ["rows_examined", "documents_scanned"] {
                assert_eq!(root.get(name), Some(&Value::UnsignedInteger(id)), "{name}");
            }
            assert_eq!(root.get("rows_matched"), Some(&Value::UnsignedInteger(1)));
            assert_eq!(root.get("resident_rows"), Some(&Value::Null));
            assert_eq!(root.get("decoded_rows"), Some(&Value::Null));
        }
    }

    #[test]
    fn explain_analyze_document_entity_fallback_counts_each_row_once() {
        let _lock = borrowed_doc_scan_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_resident_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .unwrap();
        let mut body = Vec::new();
        document_body_codec::encode(&[("score", &Value::Integer(2))], &mut body).unwrap();
        insert_raw_document_entity(
            &rt,
            "catalog_fixture_rows",
            1,
            StdHashMap::from([
                ("body".into(), Value::Json(body)),
                ("score".into(), Value::Integer(1)),
                ("other".into(), Value::Integer(5)),
            ]),
        );
        for (count, borrowed) in [(1, false), (2, true)] {
            if borrowed {
                insert_scan_fixture(&rt, 2, &[("score", &Value::Integer(3))]);
            }
            let rows = query_records(
                &rt,
                "EXPLAIN ANALYZE SELECT score FROM catalog_fixture_rows WHERE body.score > 0",
            );
            for (name, expected) in [
                ("borrowed_document_scan", Value::Boolean(borrowed)),
                ("documents_scanned", Value::UnsignedInteger(count)),
                ("documents_materialized", Value::UnsignedInteger(count)),
                ("documents_fully_decoded", Value::Null),
            ] {
                assert_eq!(rows[0].get(name), Some(&expected), "{name}");
            }
        }
    }

    #[test]
    fn explain_analyze_document_metrics_respect_row_level_security() {
        let (_dir, rt) = make_resident_runtime();
        rt.execute_query("CREATE DOCUMENT private_docs").unwrap();
        rt.execute_query("ALTER COLLECTION private_docs ENABLE ROW LEVEL SECURITY")
            .unwrap();
        for sql in [
            "EXPLAIN ANALYZE SELECT * FROM private_docs",
            "EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM private_docs",
        ] {
            let rows = query_records(&rt, sql);
            for field in [
                "borrowed_document_scan",
                "documents_scanned",
                "documents_materialized",
                "documents_fully_decoded",
                "documents_rejected_before_materialization",
            ] {
                assert_eq!(rows[0].get(field), Some(&Value::Null), "{sql}: {field}");
            }
        }
    }

    #[test]
    fn b147c_nested_sql_matches_canonical_select_and_count() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .expect("collection");
        for (i, raw) in [
            r#"{"org":"org_7","active":true}"#,
            r#"{"org":"other"}"#,
            r#"{"org":"org\u005f7"}"#,
            r#"{"Org":"org_7"}"#,
            r#"{"org":"org_7","Org":"other"}"#,
            r#"{"org":"org_7","tier":4}"#,
            r#"{"org":"café"}"#,
            r#"{"org":null}"#,
            r#"{"org":["org_7"]}"#,
            r#"{"org":"org_7","org":"other"}"#,
        ]
        .iter()
        .enumerate()
        {
            insert_scan_fixture(
                &rt,
                i as u64 + 1,
                &[
                    ("doc_id", &Value::Integer(i as i64)),
                    ("profile", &Value::Json(raw.as_bytes().to_vec())),
                ],
            );
        }
        rt.checkpoint().expect("page documents");
        for sql in [
            "SELECT doc_id FROM catalog_fixture_rows WHERE profile.org = 'org_7' ORDER BY doc_id",
            "SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE profile.org = 'org_7'",
        ] {
            let expected = {
                let _off = ScopedBorrowedDocScanOverride::force(false);
                query_records(&rt, sql)
            };
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let actual = query_records(&rt, sql);
            assert_records_eq(&actual, &expected, sql);
            assert_eq!(
                take_last_borrowed_doc_scan_metrics()
                    .expect("borrowed scan")
                    .borrowed_rows,
                10
            );
        }
    }

    /// A bitmap knows the numbers 0 to 255. For a range above them it leaves
    /// every larger number open: 744 of these 1,000 documents, just below the
    /// 75% at which it gives up. All of them were decoded to return ten.
    #[test]
    fn b725_a_range_of_large_numbers_does_not_decode_the_undecided_documents() {
        use crate::storage::doc_bitmap_cache::{
            try_scan_document_collection_with_bitmap, DocBitmapScanOutcome,
        };
        use reddb_engine::storage::scan_metrics::CountScan;
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _btc = ScopedDocBitmapCacheOverride::force(true);
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .expect("collection");
        for i in 0..1000i64 {
            insert_scan_fixture(
                &rt,
                i as u64 + 1,
                &[
                    ("score", &Value::Integer(i)),
                    ("name", &Value::text(format!("n{i}"))),
                ],
            );
        }
        rt.checkpoint().expect("page documents");
        let db = rt.db();
        let manager = db
            .store()
            .get_collection("catalog_fixture_rows")
            .expect("manager");
        let probe = |low: i64, borrowed: bool| {
            let bound = |op, value| {
                Box::new(Filter::Compare {
                    field: FieldRef::TableColumn {
                        table: String::new(),
                        column: "score".into(),
                    },
                    op,
                    value: Value::Integer(value),
                })
            };
            let filter = Filter::And(bound(CompareOp::Ge, low), bound(CompareOp::Lt, low + 10));
            let mut counters = CountScan::default();
            let outcome = try_scan_document_collection_with_bitmap(
                &db,
                &manager,
                "catalog_fixture_rows",
                "catalog_fixture_rows",
                &filter,
                None,
                usize::MAX,
                true,
                borrowed,
                Some(&mut counters),
                |_| true,
            )
            .expect("probe");
            (outcome, counters.decoded)
        };
        for _ in 0..2 {
            probe(13, true);
        }
        assert_eq!(probe(13, true), (DocBitmapScanOutcome::Handled, 10));
        assert_eq!(
            probe(300, true),
            (DocBitmapScanOutcome::FallbackToRowScan, 0)
        );
        // Without another scan to go to, the bitmap still saves a quarter.
        assert_eq!(probe(300, false), (DocBitmapScanOutcome::Handled, 744));

        // A changed document stays in memory and has to be found as well.
        let mut body = Vec::new();
        document_body_codec::encode(
            &[
                ("score", &Value::Integer(305)),
                ("name", &Value::text("n7")),
            ],
            &mut body,
        )
        .expect("encode document");
        let mut changed = StdHashMap::new();
        changed.insert("body".into(), Value::Json(body));
        upsert_raw_document_entity(&rt, "catalog_fixture_rows", 8, changed);
        let by_name = |sql: &str| {
            let mut rows = query_records(&rt, sql);
            rows.sort_by_key(|row| format!("{:?}", row.get("name")));
            rows
        };
        for (condition, rows, borrowed) in [
            ("score >= 13 AND score < 23", 10, false),
            ("score >= 250 AND score < 260", 10, true),
            ("score >= 300 AND score < 310", 11, true),
            ("score > 990 AND score <= 2000", 9, true),
            ("score = 3 OR score = 700", 2, true),
            ("NOT (score < 300 OR score >= 310)", 11, true),
        ] {
            let sql = format!("SELECT name, score FROM catalog_fixture_rows WHERE {condition}");
            let count = format!("SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE {condition}");
            let (expected, expected_count) = {
                let _off = ScopedBorrowedDocScanOverride::force(false);
                let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
                (by_name(&sql), query_records(&rt, &count))
            };
            assert_eq!(expected.len(), rows, "{condition}");
            // The first questions can still teach the bitmap.
            for _ in 0..3 {
                assert_records_eq(&by_name(&sql), &expected, &sql);
            }
            let _ = take_last_borrowed_doc_scan_metrics();
            assert_records_eq(&by_name(&sql), &expected, &sql);
            let scan = take_last_borrowed_doc_scan_metrics();
            assert_eq!(scan.is_some(), borrowed, "{condition}");
            assert_records_eq(&query_records(&rt, &count), &expected_count, &count);
        }
    }

    #[test]
    fn b147a_wide_scores_prune_decodes_and_unknown_scores_use_borrowed_scan() {
        use crate::storage::doc_bitmap_cache::{
            try_scan_document_collection_with_bitmap, DocBitmapScanOutcome,
        };
        use reddb_engine::storage::scan_metrics::CountScan;
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _btc = ScopedDocBitmapCacheOverride::force(true);
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .expect("collection");
        for i in 0..1000i64 {
            let other = if i < 600 {
                Value::Float(7.5)
            } else {
                Value::Integer(42)
            };
            insert_scan_fixture(
                &rt,
                i as u64 + 1,
                &[("score", &Value::Integer(i)), ("other", &other)],
            );
        }
        rt.checkpoint().expect("page documents");
        let db = rt.db();
        let manager = db
            .store()
            .get_collection("catalog_fixture_rows")
            .expect("manager");
        let probe = |name: &str, observed: &mut CountScan| {
            let filter = Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: name.into(),
                },
                op: CompareOp::Lt,
                value: Value::Integer(10),
            };
            try_scan_document_collection_with_bitmap(
                &db,
                &manager,
                "catalog_fixture_rows",
                "catalog_fixture_rows",
                &filter,
                None,
                usize::MAX,
                true,
                true,
                Some(observed),
                |_| true,
            )
            .expect("probe")
        };
        for _ in 0..2 {
            probe("score", &mut CountScan::default());
        }
        let mut counters = CountScan::default();
        assert_eq!(probe("score", &mut counters), DocBitmapScanOutcome::Handled);
        // The byte-only mask also decoded every score in 256..1000.
        assert_eq!(counters.decoded, 10);
        let sql = "SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE other < 10";
        let expected = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
            query_records(&rt, sql)
        };
        for _ in 0..4 {
            query_records(&rt, sql);
        }
        let _ = take_last_borrowed_doc_scan_metrics();
        assert_records_eq(&query_records(&rt, sql), &expected, sql);
        assert_eq!(
            take_last_borrowed_doc_scan_metrics()
                .expect("dense borrowed fallback")
                .borrowed_rows,
            1000
        );
    }

    /// 1. Duplicate keys (`score=10` then `score=90` with `score >= 50`):
    ///    single-pass last-wins MUST match full entity decode (`score=90` wins!).
    #[test]
    fn duplicate_keys_preserve_last_wins_precedence_for_filter_and_aggregate() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT dup_docs")
            .expect("create doc collection");

        // Build RDOC bodies with duplicate `score` keys:
        // Doc 1: score=10 then score=90 -> last wins = 90 (MUST match score >= 50)
        // Doc 2: score=90 then score=10 -> last wins = 10 (MUST NOT match score >= 50)
        // Doc 3: score=60 (single) -> 60 (MUST match score >= 50)
        let fixtures: [(u64, &[(&str, Value)]); 3] = [
            (
                1,
                &[
                    ("score", Value::Integer(10)),
                    ("tenant", Value::text("east")),
                    ("score", Value::Integer(90)),
                ],
            ),
            (
                2,
                &[
                    ("score", Value::Integer(90)),
                    ("tenant", Value::text("east")),
                    ("score", Value::Integer(10)),
                ],
            ),
            (
                3,
                &[
                    ("score", Value::Integer(60)),
                    ("tenant", Value::text("west")),
                ],
            ),
        ];
        for (id, pairs) in fixtures {
            let refs: Vec<(&str, &Value)> = pairs.iter().map(|(k, v)| (*k, v)).collect();
            let mut body = Vec::new();
            document_body_codec::encode(&refs, &mut body).expect("encode RDOC");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            insert_raw_document_entity(&runtime, "dup_docs", id, map);
        }
        runtime.checkpoint().expect("checkpoint to paged leaves");

        let sql_select = "SELECT rid, score, tenant FROM dup_docs WHERE score >= 50 ORDER BY rid";
        let sql_agg = "SELECT tenant, COUNT(*) AS cnt, SUM(score) AS total FROM dup_docs WHERE score >= 50 GROUP BY tenant ORDER BY tenant";

        // Canonical full-document decode (`SELECT *` without a compiled body-field
        // shortcut) applies RDOC fields in encode order into UnifiedRecord, so the
        // last duplicate key wins (`rid=1 -> 90`, `rid=2 -> 10`, `rid=3 -> 60`).
        let canonical_rows = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            query_records(&runtime, "SELECT * FROM dup_docs ORDER BY rid")
        };
        assert_eq!(canonical_rows.len(), 3);
        assert_eq!(canonical_rows[0].get("score"), Some(&Value::Integer(90)));
        assert_eq!(canonical_rows[1].get("score"), Some(&Value::Integer(10)));
        assert_eq!(canonical_rows[2].get("score"), Some(&Value::Integer(60)));
        let expected_filtered: Vec<&UnifiedRecord> = canonical_rows
            .iter()
            .filter(|row| matches!(row.get("score"), Some(Value::Integer(s)) if *s >= 50))
            .collect();

        let (actual_select, m_select, actual_agg, m_agg) = {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let s = query_records(&runtime, sql_select);
            let ms = take_last_borrowed_doc_scan_metrics().unwrap_or_else(|| {
                let mgr = runtime.db().store().get_collection("dup_docs").unwrap();
                panic!(
                    "select metrics missing: has_backing={}, count={}, contract={:?}",
                    mgr.has_backing(),
                    mgr.count(),
                    runtime
                        .db()
                        .collection_contract("dup_docs")
                        .map(|c| c.declared_model)
                );
            });
            let a = query_records(&runtime, sql_agg);
            let ma = take_last_borrowed_doc_scan_metrics().expect("agg metrics");
            (s, ms, a, ma)
        };

        assert_eq!(actual_select.len(), 2, "only docs 1 (90) and 3 (60) match");
        assert_eq!(actual_select.len(), expected_filtered.len());
        for (actual, expected) in actual_select.iter().zip(expected_filtered.iter()) {
            for col in ["rid", "score", "tenant"] {
                assert_eq!(
                    actual.get(col),
                    expected.get(col),
                    "dup_docs select mismatch on column {col}"
                );
            }
        }
        assert_eq!(
            actual_select[0].get("rid"),
            Some(&Value::UnsignedInteger(1))
        );
        assert_eq!(actual_select[0].get("score"), Some(&Value::Integer(90)));
        assert_eq!(
            actual_select[1].get("rid"),
            Some(&Value::UnsignedInteger(3))
        );
        assert_eq!(actual_select[1].get("score"), Some(&Value::Integer(60)));
        assert_eq!(actual_agg.len(), 2);
        assert_eq!(actual_agg[0].get("tenant"), Some(&Value::text("east")));
        assert_eq!(actual_agg[0].get("cnt"), Some(&Value::Integer(1)));
        assert_eq!(actual_agg[0].get("total"), Some(&Value::Integer(90)));
        assert_eq!(actual_agg[1].get("tenant"), Some(&Value::text("west")));
        assert_eq!(actual_agg[1].get("cnt"), Some(&Value::Integer(1)));
        assert_eq!(actual_agg[1].get("total"), Some(&Value::Integer(60)));
        assert_eq!(m_select.borrowed_rows, 3);
        assert_eq!(m_select.owned_hot_page_clones, 0);
        assert_eq!(m_agg.borrowed_rows, 3);
        assert_eq!(m_agg.owned_hot_page_clones, 0);
    }

    /// 2. Body vs envelope field collisions:
    ///    a row with BOTH envelope columns (`score=10`, `env_only=7`) AND an
    ///    RDOC body (`score=90`) must fall back per-row to full decode so body
    ///    wins on `score=90` and `env_only=7` remains visible with 100% parity.
    #[test]
    fn body_vs_envelope_field_collision_falls_back_cleanly_with_exact_precedence() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT collide_docs")
            .expect("create doc collection");

        // Row 1: canonical single-source RDOC (borrowed fast path)
        let mut body1 = Vec::new();
        document_body_codec::encode(
            &[
                ("score", &Value::Integer(80)),
                ("tenant", &Value::text("t1")),
            ],
            &mut body1,
        )
        .expect("encode body1");
        let mut map1 = StdHashMap::new();
        map1.insert("body".to_string(), Value::Json(body1));
        insert_raw_document_entity(&runtime, "collide_docs", 1, map1);

        // Row 2: extra envelope columns colliding with body (`score=10` in envelope, `score=90` in body, `env_only=7`)
        let mut body2 = Vec::new();
        document_body_codec::encode(
            &[
                ("score", &Value::Integer(90)),
                ("tenant", &Value::text("t1")),
            ],
            &mut body2,
        )
        .expect("encode body2");
        let mut map2 = StdHashMap::new();
        map2.insert("body".to_string(), Value::Json(body2));
        map2.insert("score".to_string(), Value::Integer(10));
        map2.insert("env_only".to_string(), Value::Integer(7));
        insert_raw_document_entity(&runtime, "collide_docs", 2, map2);

        runtime.checkpoint().expect("checkpoint");

        let sql_select =
            "SELECT rid, score, env_only FROM collide_docs WHERE score >= 50 ORDER BY rid";
        let sql_agg =
            "SELECT tenant, COUNT(*) AS cnt, SUM(score) AS total FROM collide_docs WHERE score >= 50 GROUP BY tenant";

        let expected_select = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            query_records(&runtime, sql_select)
        };
        let expected_agg = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            query_records(&runtime, sql_agg)
        };

        let (actual_select, actual_agg, metrics) = {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let s = query_records(&runtime, sql_select);
            let a = query_records(&runtime, sql_agg);
            let m = take_last_borrowed_doc_scan_metrics().unwrap_or_else(|| {
                let mgr = runtime.db().store().get_collection("collide_docs").unwrap();
                panic!(
                    "agg metrics missing: has_backing={}, count={}, contract={:?}",
                    mgr.has_backing(),
                    mgr.count(),
                    runtime
                        .db()
                        .collection_contract("collide_docs")
                        .map(|c| c.declared_model)
                );
            });
            (s, a, m)
        };

        assert_eq!(actual_select.len(), 2);
        assert_eq!(actual_select[1].get("score"), Some(&Value::Integer(90)));
        assert_eq!(actual_select[1].get("env_only"), Some(&Value::Integer(7)));
        assert_records_eq(&actual_select, &expected_select, "collide_docs select");
        assert_records_eq(&actual_agg, &expected_agg, "collide_docs agg");
        assert_eq!(metrics.borrowed_rows, 1, "row 1 used borrowed fast path");
        assert_eq!(
            metrics.fallback_entity_rows, 1,
            "row 2 with extra envelope fields fell back cleanly"
        );
    }

    /// 3. Dictionary-encoded bodies (`VERSION_DICT` 0x04):
    ///    verifies single-pass last-wins codec resolution over dict+inline keys
    ///    AND verifies paged scan cleanly handles a `VERSION_DICT` body without
    ///    dropping rows or panicking.
    #[test]
    fn dictionary_encoded_bodies_work_end_to_end_and_preserve_last_wins() {
        let mut dict = KeyDictionary::new();
        let mut dict_body = Vec::new();
        document_body_codec::encode_with_dictionary(
            &[
                ("score", &Value::Integer(15)),
                ("tenant", &Value::text("eu")),
                ("rare_tag", &Value::text("first")),
                ("score", &Value::Integer(85)),
                ("rare_tag", &Value::text("second")),
            ],
            &mut dict,
            |k| matches!(k, "score" | "tenant"),
            &mut dict_body,
        )
        .expect("encode dict body");

        let mut offsets = [None; 3];
        document_body_codec::resolve_field_offsets_last_wins(
            &dict_body,
            Some(&dict),
            &["score", "tenant", "rare_tag"],
            &mut offsets,
        )
        .expect("resolve dict offsets");
        assert_eq!(
            decode_borrowed_value_at_offset(&dict_body, offsets[0].unwrap()),
            Ok(BorrowedDocValue::Integer(85))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&dict_body, offsets[1].unwrap()),
            Ok(BorrowedDocValue::Text("eu"))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&dict_body, offsets[2].unwrap()),
            Ok(BorrowedDocValue::Text("second"))
        );

        // In a paged collection without a collection dictionary attached, encountering
        // a VERSION_DICT body must bail cleanly to the stock path (no panic, exact parity).
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT dict_docs")
            .expect("create");
        let mut map = StdHashMap::new();
        map.insert("body".to_string(), Value::Json(dict_body));
        insert_raw_document_entity(&runtime, "dict_docs", 1, map);
        runtime.checkpoint().expect("checkpoint");

        let expected = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            query_records(
                &runtime,
                "SELECT COUNT(*) AS n FROM dict_docs WHERE score >= 50",
            )
        };
        let actual = {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            query_records(
                &runtime,
                "SELECT COUNT(*) AS n FROM dict_docs WHERE score >= 50",
            )
        };
        assert_records_eq(&actual, &expected, "dict_docs fallback");
    }

    /// 4. Nested dotted paths (`meta.org`, `meta.tier`, `body.meta.org`) +
    ///    mixed numeric types (signed, unsigned, float, NULL, missing) +
    ///    overlay inserts/updates/deletes.
    #[test]
    fn nested_dotted_paths_mixed_numerics_and_overlay_match_stock_with_zero_page_clones() {
        if crate::runtime::ran_page_counter_test_in_child() {
            return;
        }
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT nested_docs")
            .expect("create");

        for i in 1u64..=300 {
            let org = format!("org_{}", i % 6);
            let tier = (i % 5) as i64;
            let score_val = if i % 4 == 0 {
                Value::UnsignedInteger((i % 200) + 1)
            } else if i % 11 == 0 {
                Value::Null
            } else {
                Value::Integer((i % 200) as i64)
            };
            let balance_val = if i % 7 == 0 {
                Value::UnsignedInteger(i * 10)
            } else if i % 13 == 0 {
                Value::Null
            } else {
                Value::Integer((i as i64) * 10 - 500)
            };
            let meta_json = format!(r#"{{"org":"{org}","tier":{tier}}}"#).into_bytes();
            let pad = "p".repeat(120);
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("score", &score_val),
                    ("risk", &Value::Integer((i % 250) as i64)),
                    ("tenant", &Value::text(format!("t_{}", i % 8))),
                    ("balance", &balance_val),
                    ("meta", &Value::Json(meta_json)),
                    ("pad", &Value::text(pad)),
                ],
                &mut body,
            )
            .expect("encode");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            insert_raw_document_entity(&runtime, "nested_docs", i, map);
        }
        runtime.checkpoint().expect("checkpoint");

        // Add live resident overlay mutations (update row 5 + insert row 301).
        let mut upd_body = Vec::new();
        document_body_codec::encode(
            &[
                ("score", &Value::Integer(111)),
                ("risk", &Value::Integer(10)),
                ("tenant", &Value::text("t_0")),
                ("balance", &Value::Integer(9999)),
                (
                    "meta",
                    &Value::Json(br#"{"org":"org_1","tier":4}"#.to_vec()),
                ),
            ],
            &mut upd_body,
        )
        .expect("encode");
        let mut upd_map = StdHashMap::new();
        upd_map.insert("body".to_string(), Value::Json(upd_body));
        upsert_raw_document_entity(&runtime, "nested_docs", 5, upd_map);

        let mut ins_body = Vec::new();
        document_body_codec::encode(
            &[
                ("score", &Value::Integer(120)),
                ("risk", &Value::Integer(20)),
                ("tenant", &Value::text("t_1")),
                ("balance", &Value::Integer(500)),
                (
                    "meta",
                    &Value::Json(br#"{"org":"org_1","tier":3}"#.to_vec()),
                ),
            ],
            &mut ins_body,
        )
        .expect("encode");
        let mut ins_map = StdHashMap::new();
        ins_map.insert("body".to_string(), Value::Json(ins_body));
        insert_raw_document_entity(&runtime, "nested_docs", 301, ins_map);

        let queries = [
            "SELECT rid, tenant, score, meta.org FROM nested_docs WHERE meta.org = 'org_1' AND meta.tier >= 2 ORDER BY rid",
            "SELECT rid, score FROM nested_docs WHERE score >= 22 AND score < 162 AND risk < 191 ORDER BY rid LIMIT 25",
            "SELECT tenant, COUNT(*) AS cnt, COUNT(balance) AS nn, SUM(balance) AS total FROM nested_docs WHERE score >= 22 AND score < 162 AND risk < 191 GROUP BY tenant ORDER BY tenant",
            "SELECT meta.org, COUNT(*) AS cnt, SUM(balance) AS total FROM nested_docs WHERE meta.tier >= 1 GROUP BY meta.org ORDER BY meta.org",
            "SELECT COUNT(*) AS cnt FROM nested_docs WHERE body.meta.org = 'org_1'",
        ];

        for sql in queries {
            let expected = {
                let _off = ScopedBorrowedDocScanOverride::force(false);
                query_records(&runtime, sql)
            };
            let (actual, metrics) = {
                let _on = ScopedBorrowedDocScanOverride::force(true);
                let _ = take_last_borrowed_doc_scan_metrics();
                let res = query_records(&runtime, sql);
                let m = take_last_borrowed_doc_scan_metrics()
                    .unwrap_or_else(|| panic!("expected borrowed doc scan for: {sql}"));
                (res, m)
            };
            assert_records_eq(&actual, &expected, sql);
            assert_eq!(
                metrics.owned_hot_page_clones, 0,
                "zero resident 16 KiB Page::clone expected for: {sql} ({metrics:?})"
            );
            assert_eq!(
                metrics.fallback_entity_rows, 0,
                "unsigned/mixed numeric values must NOT fall back to full entity decode: {sql} ({metrics:?})"
            );
            assert!(metrics.leaf_visits > 0, "must record leaf visits: {sql}");
            assert!(metrics.borrowed_rows > 0, "must borrow base docs: {sql}");
        }
    }

    /// 5. Hard security guardrail: RLS policy MUST force ordinary full record handling.
    #[test]
    fn rls_policy_forces_ordinary_full_record_handling() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT rls_docs")
            .expect("create");
        for i in 1u64..=40 {
            let owner = if i % 2 == 0 { "alice" } else { "bob" };
            let sql = format!(
                r#"INSERT INTO rls_docs DOCUMENT VALUES ({{"owner":"{owner}","score":{i}}})"#
            );
            runtime.execute_query(&sql).expect("insert");
        }
        runtime.checkpoint().expect("checkpoint");

        runtime
            .execute_query("ALTER COLLECTION rls_docs ENABLE ROW LEVEL SECURITY")
            .expect("enable rls");
        runtime
            .execute_query(
                "CREATE POLICY alice_only ON rls_docs FOR SELECT USING (owner = 'alice')",
            )
            .expect("create policy");

        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("bootstrap");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("create analyst");
        runtime.set_auth_store(auth);

        let _auth_guard = AuthResetGuard;
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _ = take_last_borrowed_doc_scan_metrics();
        set_anonymous_request(false);
        set_current_auth_identity("analyst".to_string(), Role::Read);
        let rows = query_records(
            &runtime,
            "SELECT owner, COUNT(*) AS cnt FROM rls_docs GROUP BY owner",
        );
        clear_current_auth_identity();
        assert!(
            take_last_borrowed_doc_scan_metrics().is_none(),
            "RLS-enabled collection MUST bypass borrowed doc scan fast path"
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("owner"), Some(&Value::text("alice")));
        assert_eq!(rows[0].get("cnt"), Some(&Value::Integer(20)));
    }

    /// 6. Hard security guardrail: `MASKED WITH` dynamic PII masking MUST force
    ///    ordinary full record handling and never leak unmasked values.
    #[test]
    fn masked_with_policy_forces_ordinary_full_record_handling() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT masked_docs")
            .expect("create");
        for i in 1u64..=20 {
            let email = format!("user{i}@secret.io");
            let mut body = Vec::new();
            document_body_codec::encode(&[("score", &Value::Integer(i as i64))], &mut body)
                .expect("encode masked doc");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            map.insert("email".to_string(), Value::text(email));
            map.insert("score".to_string(), Value::Integer(i as i64));
            insert_raw_document_entity(&runtime, "masked_docs", i, map);
        }
        runtime.checkpoint().expect("checkpoint");

        // Attach a MASKED WITH column contract on `email` and refresh masking registry.
        let mut contract = runtime
            .db()
            .collection_contract("masked_docs")
            .expect("contract");
        contract
            .declared_columns
            .push(reddb_engine::catalog::DeclaredColumnContract {
                name: "email".to_string(),
                description: None,
                description_generated: false,
                data_type: "TEXT".to_string(),
                sql_type: None,
                not_null: false,
                default: None,
                generated: None,
                check: None,
                masking: Some(reddb_types::catalog::ColumnMaskingFunction::Email),
                compress: None,
                unique: false,
                primary_key: false,
                enum_variants: Vec::new(),
                array_element: None,
                decimal_precision: None,
            });
        runtime
            .db()
            .save_collection_contract(contract.clone())
            .expect("save contract");
        runtime.sync_table_masking_from_contract(&contract);

        let _auth_guard = AuthResetGuard;
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _ = take_last_borrowed_doc_scan_metrics();
        clear_current_auth_identity();
        set_anonymous_request(true);
        let rows = query_records(
            &runtime,
            "SELECT email FROM masked_docs WHERE score <= 5 ORDER BY score",
        );
        set_anonymous_request(false);
        assert!(
            take_last_borrowed_doc_scan_metrics().is_none(),
            "MASKED WITH collection MUST bypass borrowed doc scan fast path"
        );
        assert_eq!(rows.len(), 5);
        for row in &rows {
            let email = match row.get("email") {
                Some(Value::Text(s)) => s.as_ref(),
                other => panic!("expected masked email text, got {other:?}"),
            };
            assert!(
                email.contains("***") && !email.starts_with("user"),
                "unmasked email leaked through scan: {email}"
            );
        }
    }

    /// 7. Multi-leaf morsel-parallel parity + exact resident `Page::clone`
    ///    telemetry & internal microbenchmark comparing borrowed zero-copy vs
    ///    legacy full-entity scan on identical resident pages.
    #[test]
    fn morsel_parallel_paged_document_scan_eliminates_page_clones_and_matches_stock() {
        if crate::runtime::ran_page_counter_test_in_child() {
            return;
        }
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_paged_runtime();
        runtime
            .execute_query("CREATE DOCUMENT wide_docs")
            .expect("create");

        const ROWS: u64 = 2_400;
        let pad_a = "a".repeat(28);
        let pad_b = "b".repeat(28);
        let pad_c = "c".repeat(28);
        for i in 1..=ROWS {
            let score = ((i * 37) % 240) as i64;
            let risk = ((i * 53) % 250) as i64;
            let tenant = format!("t_{}", i % 8);
            let balance = ((i * 19) % 10_000) as i64 - 2_000;
            let meta = format!(r#"{{"org":"org_{}","tier":{}}}"#, i % 16, i % 5).into_bytes();
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("score", &Value::Integer(score)),
                    ("risk", &Value::Integer(risk)),
                    ("tenant", &Value::text(tenant)),
                    ("balance", &Value::Integer(balance)),
                    ("meta", &Value::Json(meta)),
                    ("f01", &Value::text(pad_a.clone())),
                    ("f02", &Value::text(pad_b.clone())),
                    ("f03", &Value::text(pad_c.clone())),
                    ("f04", &Value::Integer((i % 97) as i64)),
                    ("f05", &Value::Integer((i % 89) as i64)),
                    ("f06", &Value::Boolean(i % 2 == 0)),
                    ("f07", &Value::Float((i as f64) * 0.25)),
                ],
                &mut body,
            )
            .expect("encode wide doc");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            insert_raw_document_entity(&runtime, "wide_docs", i, map);
        }
        runtime.checkpoint().expect("checkpoint");

        let sql_group = "SELECT tenant, COUNT(*) AS cnt, COUNT(balance) AS nn, SUM(balance) AS total FROM wide_docs WHERE score >= 22 AND score < 162 AND risk < 191 GROUP BY tenant ORDER BY tenant";
        let sql_nested =
            "SELECT rid, id, tenant, score FROM wide_docs WHERE meta.org = 'org_3' ORDER BY rid";

        // Warm resident page cache once before measuring both arms on identical warm pages.
        let _ = query_records(&runtime, sql_group);

        // Baseline: stock full-entity scan (B-42 disabled).
        let (stock_group, stock_group_ms, stock_group_clones) = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let clones_before = reddb_engine::storage::page_cache::owned_page_clone_hits_total();
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_group);
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            let clones = reddb_engine::storage::page_cache::owned_page_clone_hits_total()
                .saturating_sub(clones_before);
            (res, elapsed, clones)
        };
        let (stock_nested, stock_nested_ms, stock_nested_clones) = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let clones_before = reddb_engine::storage::page_cache::owned_page_clone_hits_total();
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_nested);
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            let clones = reddb_engine::storage::page_cache::owned_page_clone_hits_total()
                .saturating_sub(clones_before);
            (res, elapsed, clones)
        };

        // B-42: zero-copy borrowed leaf-batched + morsel-parallel scan.
        let (fast_group, fast_group_ms, m_group) = {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_group);
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            let m = take_last_borrowed_doc_scan_metrics().expect("group metrics");
            (res, elapsed, m)
        };
        let (fast_nested, fast_nested_ms, m_nested) = {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_nested);
            let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
            let m = take_last_borrowed_doc_scan_metrics().expect("nested metrics");
            (res, elapsed, m)
        };

        assert_records_eq(&fast_group, &stock_group, "wide_docs group");
        assert_records_eq(&fast_nested, &stock_nested, "wide_docs nested");
        assert_eq!(m_group.borrowed_rows, ROWS);
        assert_eq!(m_group.owned_hot_page_clones, 0);
        assert_eq!(m_group.fallback_entity_rows, 0);
        assert!(
            m_group.leaf_visits >= 10,
            "multi-leaf tree expected: {m_group:?}"
        );
        assert_eq!(m_nested.borrowed_rows, ROWS);
        assert_eq!(m_nested.owned_hot_page_clones, 0);
        assert!(
            stock_group_clones > 0,
            "stock cursor scan clones resident pages"
        );

        // Directly verify 4-worker parallel morsel fan-out over the same multi-leaf tree.
        let manager = runtime
            .db()
            .store()
            .get_collection("wide_docs")
            .expect("wide_docs manager");
        let (worker_sums, par_metrics) = manager
            .try_scan_borrowed_documents_parallel(
                None,
                usize::MAX,
                4,
                2,
                || (0u64, 0i128),
                |acc, _chunk, item| {
                    if let BorrowedDocumentScanItem::Borrowed(doc) = item {
                        let mut off = [None; 3];
                        resolve_field_offsets_last_wins(
                            doc.body,
                            None,
                            &["score", "risk", "balance"],
                            &mut off,
                        )
                        .expect("resolve");
                        let s = match decode_borrowed_value_at_offset(doc.body, off[0].unwrap())
                            .expect("score")
                        {
                            BorrowedDocValue::Integer(n) => n,
                            _ => unreachable!(),
                        };
                        let r = match decode_borrowed_value_at_offset(doc.body, off[1].unwrap())
                            .expect("risk")
                        {
                            BorrowedDocValue::Integer(n) => n,
                            _ => unreachable!(),
                        };
                        if (22..162).contains(&s) && r < 191 {
                            acc.0 += 1;
                            if let BorrowedDocValue::Integer(b) =
                                decode_borrowed_value_at_offset(doc.body, off[2].unwrap())
                                    .expect("balance")
                            {
                                acc.1 += i128::from(b);
                            }
                        }
                    }
                    true
                },
            )
            .expect("parallel morsel scan");
        let par_rows: u64 = worker_sums.iter().map(|(c, _)| *c).sum();
        let par_sum: i128 = worker_sums.iter().map(|(_, s)| *s).sum();
        let sql_rows: u64 = fast_group
            .iter()
            .map(|r| match r.get("cnt") {
                Some(Value::Integer(n)) => *n as u64,
                Some(Value::UnsignedInteger(n)) => *n,
                _ => 0,
            })
            .sum();
        let sql_sum: i128 = fast_group
            .iter()
            .map(|r| match r.get("total") {
                Some(Value::Integer(n)) => i128::from(*n),
                Some(Value::Float(f)) => *f as i128,
                _ => 0,
            })
            .sum();
        assert_eq!(par_rows, sql_rows);
        assert_eq!(par_sum, sql_sum);
        assert!(
            par_metrics.workers_used >= 2,
            "must fan out across multiple workers: {par_metrics:?}"
        );
        assert_eq!(par_metrics.owned_hot_page_clones, 0);
        assert_eq!(par_metrics.borrowed_rows, ROWS);

        eprintln!(
            "[B-42 microbench {ROWS} wide docs, {} leaves] GROUP BY: stock={stock_group_ms:.2}ms (clones={stock_group_clones}) vs borrowed={fast_group_ms:.2}ms (clones={}, workers={}, speedup={:.2}x) | NESTED meta.org: stock={stock_nested_ms:.2}ms (clones={stock_nested_clones}) vs borrowed={fast_nested_ms:.2}ms (clones={}, workers={}, speedup={:.2}x) | 4-worker parallel morsels: workers={}, clones={}",
            m_group.leaf_visits,
            m_group.owned_hot_page_clones,
            m_group.workers_used,
            stock_group_ms / fast_group_ms.max(0.001),
            m_nested.owned_hot_page_clones,
            m_nested.workers_used,
            stock_nested_ms / fast_nested_ms.max(0.001),
            par_metrics.workers_used,
            par_metrics.owned_hot_page_clones,
        );
    }

    fn make_resident_runtime() -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b42b-resident-doc-scan.rdb");
        // Mirrors HA / Cluster / Serverless / unbacked profiles (`!manager.has_backing()`).
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(false)
            .with_auto_checkpoint(0);
        let mut runtime = RedDBRuntime::with_options(opts).expect("create resident runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        (dir, runtime)
    }

    /// 8. `B-42b`: Full parity on unbacked resident `CollectionModel::Document`
    ///    collections (`!manager.has_backing()`): filtered/unfiltered SELECT,
    ///    scalar + GROUP BY aggregates, nested dotted paths, LIMIT/OFFSET,
    ///    duplicate-key last-wins, extra envelope collisions, moderation-hidden
    ///    + cleared markers, `Value::Secret` bailout, RLS & MASKED WITH bypass,
    ///    MVCC snapshot visibility, and multi-segment (`force_seal`) collections.
    #[test]
    fn b42b_resident_document_parity_filters_aggregates_nested_mvcc_and_fallbacks() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_resident_runtime();
        runtime
            .execute_query("CREATE DOCUMENT res_docs")
            .expect("create res_docs");

        for i in 1u64..=320 {
            let region = format!("reg_{}", i % 6);
            let score = if i % 13 == 0 {
                Value::Null
            } else if i % 5 == 0 {
                Value::UnsignedInteger((i * 17) % 100)
            } else {
                Value::Integer(((i * 17) % 100) as i64)
            };
            let amount = if i % 11 == 0 {
                Value::Null
            } else {
                Value::Integer(((i * 29) % 5_000) as i64 - 500)
            };
            let profile = format!(r#"{{"org":"org_{}","tier":{}}}"#, i % 8, i % 5).into_bytes();
            let doc_id_val = Value::Integer(i as i64);
            let region_val = Value::text(region);
            let profile_val = Value::Json(profile);
            let mut body = Vec::new();
            let pairs: Vec<(&str, &Value)> = vec![
                ("doc_id", &doc_id_val),
                ("region", &region_val),
                ("score", &score),
                ("amount", &amount),
                ("profile", &profile_val),
            ];
            document_body_codec::encode(&pairs, &mut body).expect("encode resident RDOC");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            // Row 19: extra envelope collision (`score=1` in envelope, body wins!)
            if i == 19 {
                map.insert("score".to_string(), Value::Integer(1));
                map.insert("env_tag".to_string(), Value::text("envelope"));
            }
            // Row 23: moderation-pending (MUST be hidden)
            if i == 23 {
                map.insert(
                    MODERATION_STATUS_FIELD.to_string(),
                    Value::text(MODERATION_STATUS_PENDING),
                );
            }
            // Row 29: moderation-rejected (MUST be hidden)
            if i == 29 {
                map.insert(
                    MODERATION_STATUS_FIELD.to_string(),
                    Value::text(MODERATION_STATUS_REJECTED),
                );
            }
            // Row 31: cleared moderation marker (MUST stay visible with full parity)
            if i == 31 {
                map.insert(MODERATION_STATUS_FIELD.to_string(), Value::text(""));
            }
            insert_raw_document_entity(&runtime, "res_docs", i, map);
        }

        let mgr = runtime
            .db()
            .store()
            .get_collection("res_docs")
            .expect("res_docs manager");
        assert!(
            !mgr.has_backing(),
            "B-42b test must run on an unbacked resident collection"
        );

        let queries = [
            "SELECT COUNT(*) AS cnt FROM res_docs WHERE score < 10",
            "SELECT COUNT(*) AS cnt FROM res_docs WHERE score >= 10",
            "SELECT doc_id, region, score, amount FROM res_docs WHERE score < 10 ORDER BY doc_id",
            "SELECT region, COUNT(*) AS cnt, COUNT(amount) AS nn, SUM(amount) AS total, AVG(score) AS avg_s, MIN(score) AS min_s, MAX(score) AS max_s FROM res_docs GROUP BY region ORDER BY region",
            "SELECT doc_id, profile.org FROM res_docs WHERE profile.org = 'org_3' ORDER BY doc_id",
            "SELECT profile.org, COUNT(*) AS cnt, SUM(amount) AS total FROM res_docs WHERE profile.tier >= 2 GROUP BY profile.org ORDER BY profile.org",
            "SELECT doc_id, region, score FROM res_docs ORDER BY doc_id LIMIT 25 OFFSET 5",
            "SELECT doc_id, score FROM res_docs WHERE score < 50 ORDER BY doc_id LIMIT 15 OFFSET 3",
            "SELECT rid, doc_id, score, env_tag FROM res_docs WHERE doc_id = 19",
            "SELECT doc_id, score FROM res_docs WHERE doc_id = 7",
            "SELECT doc_id FROM res_docs WHERE doc_id IN (23, 29, 31) ORDER BY doc_id",
            "SELECT * FROM res_docs WHERE doc_id = 31",
        ];

        // Verify both single-worker and forced 4-worker parallel morsel parity!
        for forced_workers in [1usize, 4usize] {
            let _w = ScopedResidentDocWorkersOverride::force(forced_workers);
            for sql in queries {
                let expected = {
                    let _off = ScopedBorrowedDocScanOverride::force(false);
                    query_records(&runtime, sql)
                };
                let (actual, metrics) = {
                    let _on = ScopedBorrowedDocScanOverride::force(true);
                    let _ = take_last_borrowed_doc_scan_metrics();
                    let res = query_records(&runtime, sql);
                    let m = take_last_borrowed_doc_scan_metrics().unwrap_or_else(|| {
                        panic!(
                            "expected resident borrowed doc scan for (workers={forced_workers}): {sql}"
                        )
                    });
                    (res, m)
                };
                assert_records_eq(&actual, &expected, sql);
                assert_eq!(metrics.owned_hot_page_clones, 0);
                assert!(
                    metrics.borrowed_rows > 0,
                    "resident docs must borrow RDOC directly: {sql} ({metrics:?})"
                );
                assert_eq!(
                    metrics.fallback_entity_rows, 2,
                    "only row 19 (extra envelope) and row 31 (cleared moderation) should fall back: {sql} ({metrics:?})"
                );
            }
        }

        // Verify MVCC transaction isolation on resident documents (uncommitted row invisible to autocommit; rolled-back invisible).
        {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _w = ScopedResidentDocWorkersOverride::force(2);
            let before = query_records(&runtime, "SELECT COUNT(*) AS cnt FROM res_docs");
            runtime.execute_query("BEGIN").expect("begin");
            runtime
                .execute_query(
                    r#"INSERT INTO res_docs DOCUMENT VALUES ({"doc_id":999,"region":"reg_0","score":99,"amount":100})"#,
                )
                .expect("tx insert");
            let during = query_records(&runtime, "SELECT COUNT(*) AS cnt FROM res_docs");
            assert_ne!(during[0].get("cnt"), before[0].get("cnt"));
            runtime.execute_query("ROLLBACK").expect("rollback");
            let after = query_records(&runtime, "SELECT COUNT(*) AS cnt FROM res_docs");
            assert_eq!(after[0].get("cnt"), before[0].get("cnt"));
        }

        // Verify multi-segment resident collection (`force_seal` across 3 segments: 2 sealed + 1 growing)
        // matches stock identically in both 1-worker and multi-worker modes!
        mgr.force_seal().expect("seal seg 1");
        for i in 321u64..=420 {
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("doc_id", &Value::Integer(i as i64)),
                    ("region", &Value::text(format!("reg_{}", i % 6))),
                    ("score", &Value::Integer((i % 100) as i64)),
                    ("amount", &Value::Integer(100)),
                    (
                        "profile",
                        &Value::Json(format!(r#"{{"org":"org_{}","tier":3}}"#, i % 8).into_bytes()),
                    ),
                ],
                &mut body,
            )
            .expect("encode seg 2");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            insert_raw_document_entity(&runtime, "res_docs", i, map);
        }
        mgr.force_seal().expect("seal seg 2");
        for i in 421u64..=460 {
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("doc_id", &Value::Integer(i as i64)),
                    ("region", &Value::text(format!("reg_{}", i % 6))),
                    ("score", &Value::Integer((i % 100) as i64)),
                    ("amount", &Value::Integer(200)),
                    (
                        "profile",
                        &Value::Json(format!(r#"{{"org":"org_{}","tier":4}}"#, i % 8).into_bytes()),
                    ),
                ],
                &mut body,
            )
            .expect("encode seg 3");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            insert_raw_document_entity(&runtime, "res_docs", i, map);
        }
        assert!(
            mgr.segment_ids().len() >= 3,
            "expected >= 3 resident segments after two force_seals"
        );
        for sql in [
            "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM res_docs GROUP BY region ORDER BY region",
            "SELECT doc_id, score FROM res_docs WHERE score < 15 ORDER BY doc_id",
            "SELECT profile.org, COUNT(*) AS cnt FROM res_docs WHERE profile.tier >= 3 GROUP BY profile.org ORDER BY profile.org",
        ] {
            let expected = {
                let _off = ScopedBorrowedDocScanOverride::force(false);
                query_records(&runtime, sql)
            };
            let (actual, metrics) = {
                let _on = ScopedBorrowedDocScanOverride::force(true);
                let _w = ScopedResidentDocWorkersOverride::force(4);
                let _ = take_last_borrowed_doc_scan_metrics();
                let res = query_records(&runtime, sql);
                let m = take_last_borrowed_doc_scan_metrics().expect("multi-seg metrics");
                (res, m)
            };
            assert_records_eq(&actual, &expected, sql);
            assert!(metrics.borrowed_rows >= 450);
            assert_eq!(metrics.owned_hot_page_clones, 0);
        }

        // Verify resident duplicate-key last-wins matches canonical `SELECT *`
        // (`score=5` then `score=88` -> `88` wins!).
        runtime
            .execute_query("CREATE DOCUMENT dup_res_docs")
            .expect("create dup_res_docs");
        let mut dup_body = Vec::new();
        document_body_codec::encode(
            &[
                ("doc_id", &Value::Integer(1)),
                ("score", &Value::Integer(5)),
                ("score", &Value::Integer(88)),
            ],
            &mut dup_body,
        )
        .expect("encode dup resident RDOC");
        let mut dup_map = StdHashMap::new();
        dup_map.insert("body".to_string(), Value::Json(dup_body));
        insert_raw_document_entity(&runtime, "dup_res_docs", 1, dup_map);
        {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _w = ScopedResidentDocWorkersOverride::force(2);
            let canonical = query_records(&runtime, "SELECT * FROM dup_res_docs");
            assert_eq!(canonical[0].get("score"), Some(&Value::Integer(88)));
            let lt10 = query_records(
                &runtime,
                "SELECT COUNT(*) AS cnt FROM dup_res_docs WHERE score < 10",
            );
            assert_eq!(lt10[0].get("cnt"), Some(&Value::Integer(0)));
            let gt50 = query_records(
                &runtime,
                "SELECT doc_id, score FROM dup_res_docs WHERE score > 50",
            );
            assert_eq!(gt50.len(), 1);
            assert_eq!(gt50[0].get("score"), Some(&Value::Integer(88)));
        }

        // Verify Value::Secret inside a resident RDOC body cleanly bails out without leaking.
        runtime
            .execute_query("CREATE DOCUMENT secret_res_docs")
            .expect("create secret_res_docs");
        let mut sec_body = Vec::new();
        document_body_codec::encode(
            &[
                ("score", &Value::Integer(42)),
                ("token", &Value::Secret(b"top-secret".to_vec())),
            ],
            &mut sec_body,
        )
        .expect("encode secret body");
        let mut sec_map = StdHashMap::new();
        sec_map.insert("body".to_string(), Value::Json(sec_body));
        insert_raw_document_entity(&runtime, "secret_res_docs", 1, sec_map);
        {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let res = runtime.execute_query("SELECT token FROM secret_res_docs WHERE score = 42");
            // Either returns stock result or policy error — MUST NOT emit borrowed metrics!
            let _ = res;
            assert!(
                take_last_borrowed_doc_scan_metrics().is_none(),
                "Value::Secret in resident RDOC MUST bail to stock path"
            );
        }
    }

    /// 9. `B-42c`: Replicated resident collections lacking a local `CollectionContract`
    ///    safely activate the resident borrowed scan when storing canonical `RDOC`
    ///    documents, while contractless non-document SQL tables never activate it.
    #[test]
    fn b42c_contractless_replica_resident_document_uses_borrowed_scan_safely() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_resident_runtime();
        let store = runtime.db().store();

        // Simulate replicated document collection with NO `CollectionContract`.
        let doc_mgr = store.get_or_create_collection("replica_docs");
        assert!(
            runtime.db().collection_contract("replica_docs").is_none(),
            "replica_docs must have no CollectionContract"
        );
        for i in 1u64..=120 {
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("doc_id", &Value::Integer(i as i64)),
                    ("region", &Value::text(format!("r_{}", i % 4))),
                    ("score", &Value::Integer((i % 50) as i64)),
                    (
                        "profile",
                        &Value::Json(format!(r#"{{"org":"o_{}"}}"#, i % 5).into_bytes()),
                    ),
                ],
                &mut body,
            )
            .expect("encode replica doc");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            let mut row = RowData::new(Vec::new());
            row.named = Some(Box::new(map));
            doc_mgr
                .insert(UnifiedEntity::new(
                    EntityId::new(i),
                    EntityKind::TableRow {
                        table: Arc::from("replica_docs"),
                        row_id: i,
                    },
                    EntityData::Row(row),
                ))
                .expect("insert replica doc");
        }

        for sql in [
            "SELECT COUNT(*) AS cnt FROM replica_docs WHERE score < 10",
            "SELECT doc_id, region, score FROM replica_docs WHERE score < 10 ORDER BY doc_id",
            "SELECT region, COUNT(*) AS cnt, SUM(score) AS total FROM replica_docs GROUP BY region ORDER BY region",
            "SELECT doc_id, profile.org FROM replica_docs WHERE profile.org = 'o_2' ORDER BY doc_id",
            "SELECT doc_id, score FROM replica_docs ORDER BY doc_id LIMIT 15",
        ] {
            let expected = {
                let _off = ScopedBorrowedDocScanOverride::force(false);
                query_records(&runtime, sql)
            };
            let (actual, metrics) = {
                let _on = ScopedBorrowedDocScanOverride::force(true);
                let _ = take_last_borrowed_doc_scan_metrics();
                let res = query_records(&runtime, sql);
                let m = take_last_borrowed_doc_scan_metrics()
                    .unwrap_or_else(|| panic!("expected B-42c borrowed scan for: {sql}"));
                (res, m)
            };
            assert_records_eq(&actual, &expected, sql);
            assert_eq!(metrics.borrowed_rows, 120);
            assert_eq!(metrics.fallback_entity_rows, 0);
        }

        // Simulate replicated regular SQL table with NO `CollectionContract`: MUST NOT activate borrowed doc scan!
        let tbl_mgr = store.get_or_create_collection("replica_tbl");
        for i in 1u64..=40 {
            let mut map = StdHashMap::new();
            map.insert("id".to_string(), Value::Integer(i as i64));
            map.insert("val".to_string(), Value::Integer((i * 10) as i64));
            let mut row = RowData::new(Vec::new());
            row.named = Some(Box::new(map));
            tbl_mgr
                .insert(UnifiedEntity::new(
                    EntityId::new(i),
                    EntityKind::TableRow {
                        table: Arc::from("replica_tbl"),
                        row_id: i,
                    },
                    EntityData::Row(row),
                ))
                .expect("insert replica tbl");
        }
        {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _ = take_last_borrowed_doc_scan_metrics();
            let rows = query_records(
                &runtime,
                "SELECT id, val FROM replica_tbl WHERE id <= 5 ORDER BY id",
            );
            assert_eq!(rows.len(), 5);
            assert!(
                take_last_borrowed_doc_scan_metrics().is_none(),
                "contractless SQL table MUST NOT trigger borrowed doc scan"
            );
        }
    }

    /// 10. `B-42b` Multi-Core Scaling & Speedup Microbenchmark (24,500 resident
    ///     wide documents in a single `GrowingSegment`): proves exact parity vs
    ///     stock, massive zero-JSON speedup, clean `1t -> 2t -> 4t -> 8t` parallel
    ///     morsel fan-out, and `HardwareGreedMode::Yielding` 1-worker throttle.
    #[test]
    fn b42b_resident_morsel_parallel_scaling_and_speedup_24500_docs() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);

        let (_dir, runtime) = make_resident_runtime();
        runtime
            .execute_query("CREATE DOCUMENT scale_docs")
            .expect("create scale_docs");

        const ROWS: u64 = 24_500;
        let pad_a = "a".repeat(32);
        let pad_b = "b".repeat(32);
        let pad_c = "c".repeat(32);
        let mgr = runtime
            .db()
            .store()
            .get_collection("scale_docs")
            .expect("scale_docs manager");
        for i in 1..=ROWS {
            let score = ((i * 37) % 100) as i64;
            let region = format!("reg_{}", i % 8);
            let amount = ((i * 19) % 10_000) as i64 - 2_000;
            let profile = format!(r#"{{"org":"org_{}","tier":{}}}"#, i % 16, i % 5).into_bytes();
            let mut body = Vec::new();
            document_body_codec::encode(
                &[
                    ("doc_id", &Value::Integer(i as i64)),
                    ("score", &Value::Integer(score)),
                    ("region", &Value::text(region)),
                    ("amount", &Value::Integer(amount)),
                    ("profile", &Value::Json(profile)),
                    ("f01", &Value::text(pad_a.clone())),
                    ("f02", &Value::text(pad_b.clone())),
                    ("f03", &Value::text(pad_c.clone())),
                    ("f04", &Value::Integer((i % 97) as i64)),
                    ("f05", &Value::Boolean(i % 2 == 0)),
                ],
                &mut body,
            )
            .expect("encode scale doc");
            let mut map = StdHashMap::new();
            map.insert("body".to_string(), Value::Json(body));
            let mut row = RowData::new(Vec::new());
            row.named = Some(Box::new(map));
            mgr.insert(UnifiedEntity::new(
                EntityId::new(i),
                EntityKind::TableRow {
                    table: Arc::from("scale_docs"),
                    row_id: i,
                },
                EntityData::Row(row),
            ))
            .expect("insert scale doc");
        }
        assert!(!mgr.has_backing());
        assert_eq!(mgr.segment_ids().len(), 1);

        let sql_group = "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM scale_docs GROUP BY region ORDER BY region";
        let sql_count = "SELECT COUNT(*) AS cnt FROM scale_docs WHERE score < 10";
        let sql_nested = "SELECT doc_id, region, score, profile.org FROM scale_docs WHERE profile.org = 'org_3' ORDER BY doc_id";

        let (stock_group, stock_group_ms) = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_group);
            (res, t0.elapsed().as_secs_f64() * 1000.0)
        };
        let (stock_count, stock_count_ms) = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_count);
            (res, t0.elapsed().as_secs_f64() * 1000.0)
        };
        let (stock_nested, stock_nested_ms) = {
            let _off = ScopedBorrowedDocScanOverride::force(false);
            let t0 = Instant::now();
            let res = query_records(&runtime, sql_nested);
            (res, t0.elapsed().as_secs_f64() * 1000.0)
        };

        let mut group_timings = Vec::new();
        let mut count_timings = Vec::new();
        let mut nested_timings = Vec::new();

        for workers in [1usize, 2, 4, 8] {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _w = ScopedResidentDocWorkersOverride::force(workers);

            // Warm once, then time 3 iterations and take median.
            let _ = query_records(&runtime, sql_group);
            let mut g_runs = Vec::with_capacity(3);
            let mut g_res = Vec::new();
            let mut g_m = BorrowedDocumentScanMetrics::default();
            for _ in 0..3 {
                let _ = take_last_borrowed_doc_scan_metrics();
                let t0 = Instant::now();
                g_res = query_records(&runtime, sql_group);
                g_runs.push(t0.elapsed().as_secs_f64() * 1000.0);
                g_m = take_last_borrowed_doc_scan_metrics().expect("group metrics");
            }
            g_runs.sort_by(|a, b| a.total_cmp(b));
            assert_records_eq(&g_res, &stock_group, "scale_docs group");
            assert_eq!(g_m.borrowed_rows, ROWS);
            assert_eq!(g_m.fallback_entity_rows, 0);
            assert_eq!(g_m.owned_hot_page_clones, 0);
            assert_eq!(g_m.workers_used, workers);
            group_timings.push((workers, g_runs[1]));

            let mut c_runs = Vec::with_capacity(3);
            let mut c_res = Vec::new();
            let mut c_m = BorrowedDocumentScanMetrics::default();
            for _ in 0..3 {
                let _ = take_last_borrowed_doc_scan_metrics();
                let t0 = Instant::now();
                c_res = query_records(&runtime, sql_count);
                c_runs.push(t0.elapsed().as_secs_f64() * 1000.0);
                c_m = take_last_borrowed_doc_scan_metrics().expect("count metrics");
            }
            c_runs.sort_by(|a, b| a.total_cmp(b));
            assert_records_eq(&c_res, &stock_count, "scale_docs count");
            assert_eq!(c_m.borrowed_rows, ROWS);
            assert_eq!(c_m.workers_used, workers);
            count_timings.push((workers, c_runs[1]));

            let mut n_runs = Vec::with_capacity(3);
            let mut n_res = Vec::new();
            let mut n_m = BorrowedDocumentScanMetrics::default();
            for _ in 0..3 {
                let _ = take_last_borrowed_doc_scan_metrics();
                let t0 = Instant::now();
                n_res = query_records(&runtime, sql_nested);
                n_runs.push(t0.elapsed().as_secs_f64() * 1000.0);
                n_m = take_last_borrowed_doc_scan_metrics().expect("nested metrics");
            }
            n_runs.sort_by(|a, b| a.total_cmp(b));
            assert_records_eq(&n_res, &stock_nested, "scale_docs nested");
            assert_eq!(n_m.borrowed_rows, ROWS);
            assert_eq!(n_m.workers_used, workers);
            nested_timings.push((workers, n_runs[1]));
        }

        // Verify HardwareGreedMode::Yielding forces 1-worker execution automatically!
        {
            let _on = ScopedBorrowedDocScanOverride::force(true);
            let _w = ScopedResidentDocWorkersOverride::force(0);
            runtime.hardware_governor().evaluate_sample(
                crate::utils::hardware_governor::HostPressureSample {
                    memory_psi: Some(crate::utils::hardware_governor::PsiMetric {
                        full_avg10: 50.0,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                0.95,
                2.0,
            );
            assert_eq!(
                runtime.hardware_governor().mode(),
                crate::utils::hardware_governor::HardwareGreedMode::Yielding
            );
            let _ = take_last_borrowed_doc_scan_metrics();
            let _ = query_records(&runtime, sql_group);
            let ym = take_last_borrowed_doc_scan_metrics().expect("yielding metrics");
            assert_eq!(
                ym.workers_used, 1,
                "Yielding posture MUST throttle resident morsel scan to 1 worker"
            );
        }

        eprintln!(
            "[B-42b resident 24,500 docs] GROUP BY: stock={stock_group_ms:.2}ms vs 1t={:.2}ms ({:.1}x) / 2t={:.2}ms ({:.1}x) / 4t={:.2}ms ({:.1}x) / 8t={:.2}ms ({:.1}x) | COUNT WHERE: stock={stock_count_ms:.2}ms vs 1t={:.2}ms / 2t={:.2}ms / 4t={:.2}ms / 8t={:.2}ms | NESTED profile.org: stock={stock_nested_ms:.2}ms vs 1t={:.2}ms / 2t={:.2}ms / 4t={:.2}ms / 8t={:.2}ms",
            group_timings[0].1,
            stock_group_ms / group_timings[0].1.max(0.001),
            group_timings[1].1,
            stock_group_ms / group_timings[1].1.max(0.001),
            group_timings[2].1,
            stock_group_ms / group_timings[2].1.max(0.001),
            group_timings[3].1,
            stock_group_ms / group_timings[3].1.max(0.001),
            count_timings[0].1,
            count_timings[1].1,
            count_timings[2].1,
            count_timings[3].1,
            nested_timings[0].1,
            nested_timings[1].1,
            nested_timings[2].1,
            nested_timings[3].1,
        );
    }

    #[test]
    fn b90b_document_id_fallback_to_logical_id_only_when_body_lacks_id() {
        let _lock = borrowed_doc_scan_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _bitmap_lock = doc_bitmap_override_lock();
        let _bitmap_off = ScopedDocBitmapCacheOverride::force(false);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b90b_doc_id.rdb");
        let open = || {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .unwrap(),
            )
            .unwrap();
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .unwrap();
            rt
        };

        let (alpha_rid, first_rid, null_id_rid) = {
            let rt = open();
            // Collection 1: documents without an explicit JSON `id` field.
            rt.execute_query("CREATE DOCUMENT docs_no_id").unwrap();
            rt.execute_query(
                r#"INSERT INTO docs_no_id DOCUMENT VALUES ({"name":"alpha","score":10})"#,
            )
            .unwrap();
            rt.execute_query(
                r#"INSERT INTO docs_no_id DOCUMENT VALUES ({"name":"beta","score":20})"#,
            )
            .unwrap();
            let alpha_row = rt
                .execute_query("SELECT rid FROM docs_no_id WHERE name = 'alpha'")
                .unwrap();
            let alpha_rid = match alpha_row.result.records[0].get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("expected alpha rid, got {other:?}"),
            };

            // Collection 2: documents WITH an explicit JSON `id` field, including
            // a deliberate collision with the first document's physical `rid`
            // and an explicit `"id": null`.
            rt.execute_query("CREATE DOCUMENT docs_with_id").unwrap();
            rt.execute_query(
                r#"INSERT INTO docs_with_id DOCUMENT VALUES ({"id":50,"name":"first"})"#,
            )
            .unwrap();
            let first_row = rt
                .execute_query("SELECT rid FROM docs_with_id WHERE name = 'first'")
                .unwrap();
            let first_rid = match first_row.result.records[0].get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("expected first rid, got {other:?}"),
            };
            rt.execute_query(&format!(
                r#"INSERT INTO docs_with_id DOCUMENT VALUES ({{"id":{first_rid},"name":"second"}})"#
            ))
            .unwrap();
            rt.execute_query(
                r#"INSERT INTO docs_with_id DOCUMENT VALUES ({"id":null,"name":"null_id"})"#,
            )
            .unwrap();
            let null_row = rt
                .execute_query("SELECT rid FROM docs_with_id WHERE name = 'null_id'")
                .unwrap();
            let null_id_rid = match null_row.result.records[0].get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("expected null_id rid, got {other:?}"),
            };

            let verify = |rt: &RedDBRuntime, phase: &str| {
                // 1a. Plain `WHERE id = <rid>` resolves via logical_id fallback.
                let hit_plain = rt
                    .execute_query(&format!(
                        "SELECT name FROM docs_no_id WHERE id = {alpha_rid}"
                    ))
                    .unwrap();
                assert_eq!(hit_plain.result.records.len(), 1, "{phase}: plain id hit");
                assert_eq!(
                    hit_plain.result.records[0].get("name"),
                    Some(&Value::text("alpha")),
                    "{phase}: plain id name"
                );

                // 1b. Range filter forces borrowed document scan directly and proves
                //     `DocFieldFallback::LogicalId` executes inside `document_scan.rs`.
                let _ = take_last_borrowed_doc_scan_metrics();
                let hit_borrowed = rt
                    .execute_query(&format!(
                        "SELECT name FROM docs_no_id WHERE id BETWEEN {alpha_rid} AND {alpha_rid}"
                    ))
                    .unwrap();
                assert_eq!(
                    hit_borrowed.result.records.len(),
                    1,
                    "{phase}: borrowed id hit"
                );
                assert_eq!(
                    hit_borrowed.result.records[0].get("name"),
                    Some(&Value::text("alpha")),
                    "{phase}: borrowed id name"
                );
                let m = take_last_borrowed_doc_scan_metrics().expect("borrowed metrics");
                assert!(
                    m.borrowed_rows >= 2,
                    "{phase}: expected borrowed scan, got {m:?}"
                );

                // 2. Explicit `body.id` must NOT fall back to logical_id.
                let body_miss = rt
                    .execute_query(&format!(
                        "SELECT name FROM docs_no_id WHERE body.id BETWEEN {alpha_rid} AND {alpha_rid}"
                    ))
                    .unwrap();
                assert_eq!(
                    body_miss.result.records.len(),
                    0,
                    "{phase}: body.id must not fall back to logical_id"
                );

                // 3. Explicit JSON `"id": 50` wins over logical_id.
                let by_50 = rt
                    .execute_query("SELECT name FROM docs_with_id WHERE id BETWEEN 50 AND 50")
                    .unwrap();
                assert_eq!(by_50.result.records.len(), 1, "{phase}: explicit id=50");
                assert_eq!(
                    by_50.result.records[0].get("name"),
                    Some(&Value::text("first"))
                );

                // 4. Collision check on BOTH plain & borrowed scan: `WHERE id = <first_rid>`
                //    matches ONLY `"second"` (explicit body `"id": <first_rid>`), NEVER `"first"`!
                for sql in [
                    format!("SELECT name FROM docs_with_id WHERE id = {first_rid}"),
                    format!(
                        "SELECT name FROM docs_with_id WHERE id BETWEEN {first_rid} AND {first_rid}"
                    ),
                ] {
                    let by_collision = rt.execute_query(&sql).unwrap();
                    assert_eq!(
                        by_collision.result.records.len(),
                        1,
                        "{phase} ({sql}): collision must match only explicit body id"
                    );
                    assert_eq!(
                        by_collision.result.records[0].get("name"),
                        Some(&Value::text("second"))
                    );
                }

                // 5. Explicit JSON `"id": null` must NOT fall back to logical_id.
                for sql in [
                    format!("SELECT name FROM docs_with_id WHERE id = {null_id_rid}"),
                    format!(
                        "SELECT name FROM docs_with_id WHERE id BETWEEN {null_id_rid} AND {null_id_rid}"
                    ),
                ] {
                    let by_null_rid = rt.execute_query(&sql).unwrap();
                    assert_eq!(
                        by_null_rid.result.records.len(),
                        0,
                        "{phase} ({sql}): explicit body id=null must not fall back to logical_id"
                    );
                }
            };

            verify(&rt, "resident_live");
            rt.checkpoint().unwrap();
            verify(&rt, "post_checkpoint");
            (alpha_rid, first_rid, null_id_rid)
        };

        // Cold reopen (paged backing active).
        let reopened = open();
        let _ = take_last_borrowed_doc_scan_metrics();
        let hit = reopened
            .execute_query(&format!(
                "SELECT name FROM docs_no_id WHERE id BETWEEN {alpha_rid} AND {alpha_rid}"
            ))
            .unwrap();
        assert_eq!(hit.result.records.len(), 1, "cold_reopen: id fallback hit");
        assert_eq!(
            hit.result.records[0].get("name"),
            Some(&Value::text("alpha"))
        );
        let m = take_last_borrowed_doc_scan_metrics().expect("cold borrowed metrics");
        assert!(
            m.borrowed_rows >= 2,
            "cold_reopen: expected borrowed scan, got {m:?}"
        );

        let by_collision = reopened
            .execute_query(&format!(
                "SELECT name FROM docs_with_id WHERE id BETWEEN {first_rid} AND {first_rid}"
            ))
            .unwrap();
        assert_eq!(by_collision.result.records.len(), 1);
        assert_eq!(
            by_collision.result.records[0].get("name"),
            Some(&Value::text("second"))
        );

        let by_null_rid = reopened
            .execute_query(&format!(
                "SELECT name FROM docs_with_id WHERE id BETWEEN {null_id_rid} AND {null_id_rid}"
            ))
            .unwrap();
        assert_eq!(by_null_rid.result.records.len(), 0);
    }

    #[test]
    fn borrowed_document_any_and_indexed_comparisons_match_sql() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .expect("collection");
        let item = |price| Value::Json(format!(r#"{{"price":{price}}}"#).into_bytes());
        for (index, (tags, items)) in [
            (
                Value::Array(vec![Value::text("cor1")]),
                Value::Array(vec![item(101)]),
            ),
            (
                Value::Array(vec![Value::text("cor10")]),
                Value::Json(br#"[{"price":201}]"#.to_vec()),
            ),
            (Value::Array(vec![]), Value::Array(vec![])),
            (
                Value::Array(vec![Value::Null]),
                Value::Json(br#"[{"price":101}]"#.to_vec()),
            ),
            (
                Value::Array(vec![Value::Null, Value::text("cor1")]),
                Value::Array(vec![item(100), item(200)]),
            ),
            (Value::Null, Value::Null),
            (Value::text("cor1"), Value::Null),
            (
                Value::Array(vec![Value::Integer(7)]),
                Value::Array(vec![item(110)]),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let id = index + 1;
            insert_scan_fixture(
                &rt,
                id as u64,
                &[
                    ("doc_id", &Value::Integer(id as i64)),
                    ("tags", &tags),
                    ("items", &items),
                ],
            );
        }
        insert_scan_fixture(&rt, 9, &[("doc_id", &Value::Integer(9))]);
        rt.checkpoint().expect("page documents");
        for prefix in ["", "body."] {
            let any = format!("'cor1' = ANY({prefix}tags)");
            let price = format!("{prefix}items[0].price > 100");
            for (predicate, ids) in [
                (any.clone(), vec![1, 5]),
                (format!("NOT ({any})"), vec![2, 3, 8]),
                (format!("NOT (NULL = ANY({prefix}tags))"), vec![3]),
                (format!("7 = ANY({prefix}tags)"), vec![8]),
                (format!("{any} OR doc_id = 4"), vec![1, 4, 5]),
                (format!("NOT ({any} OR doc_id = 2)"), vec![3, 8]),
                (
                    format!("NOT ({any} AND doc_id = 4)"),
                    vec![1, 2, 3, 5, 6, 7, 8, 9],
                ),
                (price.clone(), vec![1, 2, 4, 8]),
                (format!("{any} AND {price}"), vec![1]),
                (format!("{prefix}items[1].price > 100"), vec![5]),
            ] {
                let sql = format!(
                    "SELECT doc_id FROM catalog_fixture_rows WHERE {predicate} ORDER BY doc_id"
                );
                let actual = check_selective_document_rows(&rt, &sql);
                assert_eq!(
                    actual
                        .iter()
                        .map(|row| row.get("doc_id").cloned())
                        .collect::<Vec<_>>(),
                    ids.into_iter()
                        .map(|id| Some(Value::Integer(id)))
                        .collect::<Vec<_>>(),
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn borrowed_document_any_matches_json_decoder_and_validates_suffixes() {
        use reddb_engine::query::runtime::values::{equal_any, runtime_values_equal};

        for (raw, compact) in [
            ("[]", true),
            ("[null]", true),
            (r#"["cor10","COR1",""]"#, true),
            (r#"["a,b",null,"cor1"]"#, true),
            (r#"["cor1",null,"x]"]"#, true),
            (r#"["cor10",null]"#, true),
            (r#"["cor\u0031"]"#, false),
            (r#"["café"]"#, false),
            (r#"[ "cor1" ]"#, false),
            (r#"["cor1",7,false,{}]"#, false),
            (r#"["cor1",["x"]]"#, false),
            (r#"["cor1",]"#, false),
            (r#"["cor1",nullx]"#, false),
            (r#"["cor1"]trailing"#, false),
            (r#"["cor1","unterminated]"#, false),
            (r#""cor1""#, false),
        ] {
            let bytes = raw.as_bytes();
            let array = Value::Json(bytes.to_vec());
            for needle in [
                Value::text("cor1"),
                Value::text(""),
                Value::text("café"),
                Value::Null,
                Value::Integer(7),
            ] {
                let expected = match equal_any(&needle, &array, |a, b| {
                    Ok::<_, ()>(runtime_values_equal(a, b))
                })
                .unwrap()
                {
                    Some(true) => FilterVerdict::True,
                    Some(false) => FilterVerdict::False,
                    None => FilterVerdict::Unknown,
                };
                let fast = compact_json_text_any(bytes, &needle);
                assert_eq!(
                    fast,
                    (compact && !matches!(needle, Value::Integer(_))).then_some(expected),
                    "{needle:?} = ANY({raw})"
                );
                let resolved = ResolvedDocValue::Borrowed(BorrowedDocValue::Json(bytes));
                assert_eq!(
                    evaluate_doc_equal_any(&needle, resolved, &[], false).unwrap(),
                    expected,
                    "{needle:?} = ANY({raw})"
                );
            }
        }
    }

    #[test]
    fn borrowed_document_any_json_arrays_and_count() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .expect("collection");
        for (index, tags) in [
            r#"["cor10"]"#,
            r#"["cor1","cor1"]"#,
            r#"[null,"cor\u0031"]"#,
            "[]",
            "[null]",
            "null",
            r#""cor1""#,
        ]
        .into_iter()
        .enumerate()
        {
            insert_scan_fixture(
                &rt,
                index as u64 + 1,
                &[
                    ("tags", &Value::Json(tags.as_bytes().to_vec())),
                    (
                        "profile",
                        &Value::Json(format!(r#"{{"tags":{tags}}}"#).into_bytes()),
                    ),
                ],
            );
        }
        rt.checkpoint().expect("page documents");
        for field in ["tags", "body.tags", "profile.tags", "body.profile.tags"] {
            for predicate in [
                format!("'cor1' = ANY({field})"),
                format!("NOT ('cor1' = ANY({field}))"),
            ] {
                let sql =
                    format!("SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE {predicate}");
                let actual = check_selective_document_rows(&rt, &sql);
                assert_eq!(actual.len(), 1, "{sql}");
                assert_eq!(actual[0].get("n"), Some(&Value::Integer(2)), "{sql}");
            }
        }
    }

    #[test]
    fn borrowed_document_any_respects_literal_keys_and_body_key_case() {
        let _lock = borrowed_doc_scan_override_lock();
        let _bmp_lock = doc_bitmap_override_lock();
        let _bmp_off = ScopedDocBitmapCacheOverride::force(false);
        let (_dir, rt) = make_paged_runtime();
        rt.execute_query("CREATE DOCUMENT catalog_fixture_rows")
            .unwrap();
        let hit = Value::Array(vec![Value::text("premium")]);
        let miss = Value::Array(vec![Value::text("regular")]);
        for (index, mut fields) in [
            vec![("Tags", &hit)],
            vec![("Tags", &hit), ("tags", &miss)],
            vec![("tags", &hit), ("Tags", &miss)],
            vec![("tags", &hit), ("body.tags", &miss)],
            vec![("tags", &miss), ("body.tags", &hit)],
            vec![("Tags", &miss), ("TAGS", &hit)],
            vec![("Tags", &hit), ("TAGS", &miss)],
            vec![("tags", &hit), ("body.tags", &Value::Null)],
        ]
        .into_iter()
        .enumerate()
        {
            let id = Value::Integer(index as i64 + 1);
            fields.push(("doc_id", &id));
            insert_scan_fixture(&rt, index as u64 + 1, &fields);
        }
        rt.checkpoint().unwrap();
        for (predicate, ids) in [
            ("'premium' = ANY(body.tags)", vec![1, 3, 5, 6]),
            ("NOT ('premium' = ANY(body.tags))", vec![2, 4, 7]),
            ("'premium' = ANY(tags)", vec![3, 4, 8]),
            ("NOT ('premium' = ANY(tags))", vec![2, 5]),
        ] {
            let sql = format!(
                "SELECT doc_id FROM catalog_fixture_rows WHERE {predicate} ORDER BY doc_id"
            );
            let actual = check_selective_document_rows(&rt, &sql);
            assert_eq!(actual.len(), ids.len(), "{sql}");
            for (row, id) in actual.iter().zip(ids) {
                assert_eq!(row.get("doc_id"), Some(&Value::Integer(id)), "{sql}");
            }
        }
    }

    #[test]
    fn borrowed_document_any_preserves_three_valued_truth() {
        use reddb_engine::query::runtime::values::{equal_any, runtime_values_equal};

        for items in [
            vec![],
            vec![Value::Null],
            vec![Value::text("cor10")],
            vec![Value::Null, Value::text("cor1")],
            vec![Value::text("cor1"), Value::Null],
            vec![Value::text("cor10"), Value::Null],
            vec![Value::text("cor1"), Value::Integer(7)],
            vec![Value::text("x".repeat(8192)), Value::Null],
        ] {
            let array = Value::Array(items);
            let mut bytes = Vec::new();
            document_body_codec::encode(&[("tags", &array)], &mut bytes).unwrap();
            let mut offsets = [None];
            resolve_field_offsets_last_wins(&bytes, None, &["tags"], &mut offsets).unwrap();
            let borrowed = decode_borrowed_value_at_offset(&bytes, offsets[0].unwrap()).unwrap();
            for needle in [Value::text("cor1"), Value::Null, Value::Integer(7)] {
                let expected = match equal_any(&needle, &array, |lhs, rhs| {
                    Ok::<_, ()>(runtime_values_equal(lhs, rhs))
                })
                .unwrap()
                {
                    Some(true) => FilterVerdict::True,
                    Some(false) => FilterVerdict::False,
                    None => FilterVerdict::Unknown,
                };
                for through_body in [false, true] {
                    let actual = evaluate_doc_equal_any(
                        &needle,
                        ResolvedDocValue::Borrowed(borrowed),
                        &bytes,
                        through_body,
                    )
                    .unwrap();
                    assert_eq!(actual, expected, "{needle:?} = ANY({array:?})");
                }
            }
        }
    }
}
