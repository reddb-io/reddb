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
use crate::runtime::function_budget;
use crate::runtime::join_filter::{
    evaluate_runtime_filter_result_with_db, resolve_runtime_field, with_absent_fields,
};
use crate::runtime::query_budget::QueryCancellationHandle;
use crate::runtime::record_search::StoredRows;
use crate::runtime::runtime_table_record_from_entity_ref;
use crate::RedDB;

pub const DISABLE_BORROWED_DOC_SCAN_ENV: &str = "REDDB_DISABLE_BORROWED_DOC_SCAN";

const MAX_DOC_ROOT_FIELDS: usize = 24;

const MAX_DOC_GROUP_COLS: usize = 4;

const DOC_MORSEL_LEAVES: usize = 4;

const RESIDENT_DOC_MORSEL_ROWS: usize = 512;

static BORROWED_DOC_SCAN_ENV_ENABLED: OnceLock<bool> = OnceLock::new();
static BORROWED_DOC_SCAN_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[cfg(test)]
static RESIDENT_DOC_WORKERS_OVERRIDE: AtomicUsize = AtomicUsize::new(0);

#[cfg(not(target_family = "wasm"))]
fn try_doc_scan_workers(
    db: &RedDB,
    manager: &SegmentManager,
) -> Option<crate::transport::execution_admission::ScanWorkers> {
    #[cfg(test)]
    {
        let forced = RESIDENT_DOC_WORKERS_OVERRIDE.load(AtomicOrdering::Acquire);
        if forced > 0 {
            let rt = db.runtime.get()?.upgrade()?;
            let admission = rt.inner.execution_admission.try_read()?;
            return admission.try_borrow_scan_workers(forced, forced);
        }
    }
    let row_count = manager.count();
    if !manager.has_backing() {
        return super::try_scan_workers(
            db,
            super::aggregate::resolve_htap_morsel_plan(db, row_count).workers,
        );
    }
    if row_count < 2 * RESIDENT_DOC_MORSEL_ROWS {
        return None;
    }
    super::try_scan_workers(db, row_count / RESIDENT_DOC_MORSEL_ROWS)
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

#[derive(Debug)]
enum ResidentDocBorrow<'a> {
    Document(BorrowedDocumentEnvelope<'a>),
    ModerationHidden,
    NeedFullDecode,
}

fn borrow_resident_document_envelope<'a>(entity: &'a UnifiedEntity) -> ResidentDocBorrow<'a> {
    use ResidentDocBorrow as R;
    let EntityKind::TableRow { row_id, .. } = &entity.kind else {
        return R::NeedFullDecode;
    };
    let EntityData::Row(row) = &entity.data else {
        return R::NeedFullDecode;
    };
    if entity.has_aux()
        && (!entity.embeddings().is_empty()
            || !entity.cross_refs().is_empty()
            || entity.branch_version().is_some())
    {
        return R::NeedFullDecode;
    }
    let (mut body_slice, mut mod_hidden) = (None, false);
    let mut inspect = |name: &str, val: &'a Value| match (name, val) {
        ("body", Value::Json(b))
            if body_slice.is_none() && b.starts_with(document_body_codec::MAGIC) =>
        {
            body_slice = Some(b.as_slice());
            true
        }
        (MODERATION_STATUS_FIELD, Value::Text(s))
            if matches!(
                s.as_ref(),
                MODERATION_STATUS_PENDING | MODERATION_STATUS_REJECTED
            ) =>
        {
            mod_hidden = true;
            true
        }
        _ => false,
    };
    let ok = if let Some(named) = &row.named {
        !named.is_empty() && named.len() <= 2 && named.iter().all(|(k, v)| inspect(k, v))
    } else if let Some(schema) = &row.schema {
        !schema.is_empty()
            && schema.len() <= 2
            && row.columns.len() == schema.len()
            && schema.iter().zip(&row.columns).all(|(k, v)| inspect(k, v))
    } else {
        false
    };
    let Some(body) = body_slice.filter(|_| ok) else {
        return R::NeedFullDecode;
    };
    if mod_hidden {
        return R::ModerationHidden;
    }
    R::Document(BorrowedDocumentEnvelope {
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

fn resident_contractless_sample_is_rdoc_document(manager: &SegmentManager) -> bool {
    let is_doc = |e: &UnifiedEntity| {
        matches!(
            borrow_resident_document_envelope(e),
            ResidentDocBorrow::Document(_)
        )
    };
    if let Some(Some(hit)) = manager.with_growing_read(|seg| {
        let mut sample = None;
        seg.for_each_fast(|e| {
            sample = Some(is_doc(e));
            false
        });
        sample
    }) {
        return hit;
    }
    let mut hit = false;
    manager.scan_for_each(None, |e| {
        hit = is_doc(e);
        false
    });
    hit
}

pub(super) fn can_use_borrowed_document_scan(
    db: &RedDB,
    manager: &SegmentManager,
    query: &TableQuery,
    table_name: &str,
) -> bool {
    if !borrowed_doc_scan_enabled()
        || query.as_of.is_some()
        || query.has_expansion()
        || query.sessionize.is_some()
        || is_universal_query_source(table_name)
        || function_budget::stored_function_active()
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
        if contract
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret") || col.masking.is_some())
        {
            return false;
        }
        return true;
    }
    !manager.has_backing()
        && !table_name.starts_with("red_")
        && !table_name.starts_with("red.")
        && resident_contractless_sample_is_rdoc_document(manager)
}

#[derive(Debug, Default)]
struct DocRootRegistry {
    names: Vec<String>,
}

impl DocRootRegistry {
    fn intern(&mut self, name: &str) -> Option<usize> {
        if let Some(pos) = self.names.iter().position(|e| e == name) {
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

struct DocFieldCompiler<'a> {
    table: &'a str,
    alias: &'a str,
    roots: DocRootRegistry,
}

impl<'a> DocFieldCompiler<'a> {
    fn new(table: &'a str, alias: &'a str) -> Self {
        Self {
            table,
            alias,
            roots: DocRootRegistry::default(),
        }
    }
    fn classify(&mut self, field: &FieldRef) -> Option<DocFieldSource> {
        use DocEnvField as E;
        use DocFieldSource as S;
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if column.is_empty() {
            return None;
        }
        let dotted = if !table.is_empty()
            && !runtime_table_context_matches(table, Some(self.table), Some(self.alias))
        {
            (!table.eq_ignore_ascii_case("metadata")).then(|| format!("{table}.{column}"))?
        } else if column.contains(['.', '[']) {
            (!column.starts_with("metadata.")).then(|| column.clone())?
        } else {
            return match column.as_str() {
                "body" | "metadata" => None,
                "rid" | "entity_id" => Some(S::Envelope(E::LogicalId)),
                "row_id" => Some(S::Envelope(E::RowId)),
                "rcreated_at" => Some(S::Envelope(E::CreatedAt)),
                "rupdated_at" => Some(S::Envelope(E::UpdatedAt)),
                "red_sequence_id" => Some(S::Envelope(E::SequenceId)),
                "rcollection" | "red_collection" => Some(S::Envelope(E::Collection)),
                "rkind" | "red_kind" => Some(S::Envelope(E::Kind)),
                col => {
                    let fallback = match col {
                        "id" => Some(E::LogicalId),
                        "created_at" => Some(E::CreatedAt),
                        "updated_at" => Some(E::UpdatedAt),
                        "collection" => Some(E::Collection),
                        "kind" => Some(E::Kind),
                        "tenant" | "rtenant" => Some(E::Null),
                        _ => None,
                    };
                    Some(S::TopLevel {
                        root_slot: self.roots.intern(col)?,
                        fallback,
                    })
                }
            };
        };
        let mut segs = parse_runtime_document_path(&dotted).into_iter();
        let first = segs.next()?;
        if first.eq_ignore_ascii_case("metadata") {
            return None;
        }
        let through_body = first == "body";
        let root = if through_body {
            segs.next()?
        } else if segs.as_slice().is_empty() {
            return None;
        } else {
            first
        };
        Some(S::NestedPath {
            literal_slot: self.roots.intern(&dotted)?,
            root_slot: self.roots.intern(&root)?,
            body_root: through_body.then_some(root),
            tail: segs.map(CompiledDocumentSegment::from).collect(),
        })
    }
    fn compile_filter(&mut self, filter: &Filter, depth: usize) -> Option<DocFilterNode> {
        use DocFilterNode as N;
        if depth > 24 {
            return None;
        }
        match filter {
            Filter::And(l, r) => Some(N::And(
                Box::new(self.compile_filter(l, depth + 1)?),
                Box::new(self.compile_filter(r, depth + 1)?),
            )),
            Filter::Or(l, r) => Some(N::Or(
                Box::new(self.compile_filter(l, depth + 1)?),
                Box::new(self.compile_filter(r, depth + 1)?),
            )),
            Filter::Not(n) => Some(N::Not(Box::new(self.compile_filter(n, depth + 1)?))),
            Filter::Compare { field, op, value } if !matches!(value, Value::Secret(_)) => {
                Some(N::Compare {
                    field: self.classify(field)?,
                    op: *op,
                    value: value.clone(),
                })
            }
            Filter::Between { field, low, high }
                if !matches!(low, Value::Secret(_)) && !matches!(high, Value::Secret(_)) =>
            {
                Some(N::Between {
                    field: self.classify(field)?,
                    low: low.clone(),
                    high: high.clone(),
                })
            }
            Filter::In { field, values }
                if !values.iter().any(|v| matches!(v, Value::Secret(_))) =>
            {
                Some(N::InList {
                    field: self.classify(field)?,
                    values: values.clone(),
                })
            }
            Filter::Like {
                field,
                pattern: arg,
            }
            | Filter::StartsWith { field, prefix: arg }
            | Filter::EndsWith { field, suffix: arg }
            | Filter::Contains {
                field,
                substring: arg,
            } => {
                let op = match filter {
                    Filter::Like { .. } => DocTextOp::Like,
                    Filter::StartsWith { .. } => DocTextOp::StartsWith,
                    Filter::EndsWith { .. } => DocTextOp::EndsWith,
                    Filter::Contains { .. } => DocTextOp::Contains,
                    _ => unreachable!(),
                };
                Some(N::TextMatch {
                    field: self.classify(field)?,
                    op,
                    arg: arg.clone(),
                })
            }
            Filter::IsNull(field) | Filter::IsNotNull(field) => Some(N::NullCheck {
                field: self.classify(field)?,
                expect_null: matches!(filter, Filter::IsNull(_)),
            }),
            Filter::CompareExpr {
                lhs: Expr::Literal { value, .. },
                op: CompareOp::Eq,
                rhs,
            } if !matches!(value, Value::Secret(_) | Value::Array(_)) => {
                let Expr::Column { field, .. } = rhs.any_array_operand()? else {
                    return None;
                };
                Some(N::EqualAny {
                    field: self.classify(field)?,
                    needle: value.clone(),
                })
            }
            _ => None,
        }
    }
    fn compile_opt_filter(&mut self, filter: Option<&Filter>) -> Option<Option<DocFilterNode>> {
        match filter {
            Some(f) => self.compile_filter(f, 0).map(Some),
            None => Some(None),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DocEnvField {
    LogicalId,
    RowId,
    CreatedAt,
    UpdatedAt,
    SequenceId,
    Collection,
    Kind,
    Null,
}

impl DocEnvField {
    fn resolve<'a>(
        self,
        doc: &BorrowedDocumentEnvelope<'a>,
        table: &'a str,
    ) -> BorrowedDocValue<'a> {
        use BorrowedDocValue as BV;
        match self {
            Self::LogicalId => BV::UnsignedInteger(doc.logical_id.raw()),
            Self::RowId => BV::UnsignedInteger(doc.row_id),
            Self::CreatedAt => BV::UnsignedInteger(doc.created_at),
            Self::UpdatedAt => BV::UnsignedInteger(doc.updated_at),
            Self::SequenceId => BV::UnsignedInteger(doc.sequence_id),
            Self::Collection => BV::Text(table),
            Self::Kind => BV::Text("document"),
            Self::Null => BV::Null,
        }
    }
}

#[derive(Debug, Clone)]
enum DocFieldSource {
    Envelope(DocEnvField),
    TopLevel {
        root_slot: usize,
        fallback: Option<DocEnvField>,
    },
    NestedPath {
        literal_slot: usize,
        root_slot: usize,
        body_root: Option<String>,
        tail: Vec<CompiledDocumentSegment>,
    },
}

#[derive(Debug, Clone, Copy)]
enum DocSumInput {
    Int(i128),
    Float(f64),
}

#[derive(Debug)]
enum ResolvedDocValue<'a> {
    Absent,
    Borrowed(BorrowedDocValue<'a>),
    Owned(Value),
    BailSecret,
}

impl<'a> ResolvedDocValue<'a> {
    fn to_owned_value(self, body: &[u8]) -> Result<Option<Value>, DocBodyError> {
        match self {
            Self::Absent | Self::BailSecret => Ok(None),
            Self::Borrowed(b) => b.to_owned_value(body).map(Some),
            Self::Owned(v) => Ok(Some(v)),
        }
    }
    fn to_exact_sum_input(self, body: &[u8]) -> Result<Option<DocSumInput>, DocBodyError> {
        use BorrowedDocValue as BV;
        use DocSumInput as S;
        let from_val = |v: &Value| match v {
            Value::Integer(n) | Value::BigInt(n) => Some(S::Int(i128::from(*n))),
            Value::UnsignedInteger(u) => Some(S::Int(i128::from(*u))),
            Value::Boolean(b) => Some(S::Int(i128::from(*b))),
            Value::Float(f) => Some(S::Float(*f)),
            Value::Decimal(r) => Some(S::Float(reddb_types::types::decimal_to_f64(*r))),
            _ => None,
        };
        match self {
            Self::Absent | Self::BailSecret => Ok(None),
            Self::Owned(v) => Ok(from_val(&v)),
            Self::Borrowed(b) => match b {
                BV::Integer(n) | BV::BigInt(n) => Ok(Some(S::Int(i128::from(n)))),
                BV::UnsignedInteger(u) => Ok(Some(S::Int(i128::from(u)))),
                BV::Bool(b) => Ok(Some(S::Int(i128::from(b)))),
                BV::Float(f) => Ok(Some(S::Float(f))),
                BV::Null | BV::Text(_) | BV::Json(_) | BV::Secret { .. } => Ok(None),
                BV::Other { offset } => {
                    let v = decode_value_at_offset(body, offset)?;
                    Ok(match &v {
                        Value::DecimalText(s) => s.parse::<f64>().ok().map(S::Float),
                        other => from_val(other),
                    })
                }
            },
        }
    }
    fn is_non_null(&self) -> bool {
        !matches!(
            self,
            Self::Absent
                | Self::BailSecret
                | Self::Borrowed(BorrowedDocValue::Null)
                | Self::Owned(Value::Null)
        )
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
fn wrap_nested_value(val: Option<Value>) -> ResolvedDocValue<'static> {
    match val {
        Some(Value::Secret(_)) => ResolvedDocValue::BailSecret,
        Some(v) => ResolvedDocValue::Owned(v),
        None => ResolvedDocValue::Absent,
    }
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
            Ok(wrap_nested_value(resolve_document_json_path(&json, tail)))
        }
        BorrowedDocValue::Text(raw) => {
            let trimmed = raw.trim_start();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                let Ok(json) = reddb_types::json::from_str::<JsonValue>(raw) else {
                    return Ok(ResolvedDocValue::Absent);
                };
                Ok(wrap_nested_value(resolve_document_json_path(&json, tail)))
            } else {
                Ok(ResolvedDocValue::Absent)
            }
        }
        BorrowedDocValue::Other { offset } => {
            let owned = decode_value_at_offset(body, offset)?;
            if matches!(owned, Value::Secret(_)) {
                return Ok(ResolvedDocValue::BailSecret);
            }
            Ok(wrap_nested_value(resolve_document_value_path(&owned, tail)))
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
        DocFieldSource::Envelope(env) => {
            Ok(ResolvedDocValue::Borrowed(env.resolve(doc, table_name)))
        }
        DocFieldSource::TopLevel {
            root_slot,
            fallback,
        } => {
            if let Some(off) = offsets[*root_slot] {
                let val = decode_borrowed_value_at_offset(doc.body, off)?;
                return Ok(if matches!(val, BorrowedDocValue::Secret { .. }) {
                    ResolvedDocValue::BailSecret
                } else {
                    ResolvedDocValue::Borrowed(val)
                });
            }
            Ok(match fallback {
                Some(env) => ResolvedDocValue::Borrowed(env.resolve(doc, table_name)),
                None => ResolvedDocValue::Absent,
            })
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
#[derive(Debug, Clone, Copy)]
enum DocTextOp {
    Like,
    StartsWith,
    EndsWith,
    Contains,
}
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
    TextMatch {
        field: DocFieldSource,
        op: DocTextOp,
        arg: String,
    },
    NullCheck {
        field: DocFieldSource,
        expect_null: bool,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FilterVerdict {
    True,
    False,
    Unknown,
    BailSecret,
}
impl FilterVerdict {
    #[inline]
    fn from_bool(matched: bool) -> Self {
        if matched {
            Self::True
        } else {
            Self::False
        }
    }
}
impl DocFilterNode {
    fn matches_doc(
        &self,
        doc: &BorrowedDocumentEnvelope<'_>,
        offsets: &[Option<u32>],
        table: &str,
        observed: Option<&DocumentScanCounters>,
    ) -> Result<bool, Option<RedDBError>> {
        match self.evaluate(doc, offsets, table) {
            Ok(FilterVerdict::True) => Ok(true),
            Ok(FilterVerdict::False | FilterVerdict::Unknown) => {
                if let Some(c) = observed {
                    c.rejected.fetch_add(1, AtomicOrdering::Relaxed);
                }
                Ok(false)
            }
            Ok(FilterVerdict::BailSecret) | Err(_) => Err(None),
        }
    }
    fn evaluate(
        &self,
        doc: &BorrowedDocumentEnvelope<'_>,
        offsets: &[Option<u32>],
        table: &str,
    ) -> Result<FilterVerdict, DocBodyError> {
        use BorrowedDocValue as BV;
        use FilterVerdict as FV;
        use ResolvedDocValue as RV;
        match self {
            Self::And(l, r) | Self::Or(l, r) => {
                let decisive = if matches!(self, Self::And(..)) {
                    FV::False
                } else {
                    FV::True
                };
                let left = l.evaluate(doc, offsets, table)?;
                if left == decisive || left == FV::BailSecret {
                    return Ok(left);
                }
                let right = r.evaluate(doc, offsets, table)?;
                if left == FV::Unknown && right != decisive && right != FV::BailSecret {
                    return Ok(FV::Unknown);
                }
                Ok(right)
            }
            Self::Not(inner) => Ok(match inner.evaluate(doc, offsets, table)? {
                FV::True => FV::False,
                FV::False => FV::True,
                other => other,
            }),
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
                    if let ([key], None, Some(off)) =
                        (tail.as_slice(), offsets[*literal_slot], offsets[*root_slot])
                    {
                        if let BV::Json(bytes) = decode_borrowed_value_at_offset(doc.body, off)? {
                            if let Some(eq) = compact_json_text_eq(bytes, key.as_ref(), expected) {
                                return Ok(FV::from_bool(eq));
                            }
                        }
                    }
                }
                let resolved = resolve_doc_field(field, doc, offsets, table)?;
                compare_resolved_value(&resolved, doc.body, *op, value)
            }
            Self::Between { field, low, high } => {
                let resolved = resolve_doc_field(field, doc, offsets, table)?;
                match compare_resolved_value(&resolved, doc.body, CompareOp::Ge, low)? {
                    FV::True => compare_resolved_value(&resolved, doc.body, CompareOp::Le, high),
                    other => Ok(other),
                }
            }
            Self::EqualAny { field, needle } => {
                let resolved = resolve_doc_field(field, doc, offsets, table)?;
                let through_body = matches!(
                    field,
                    DocFieldSource::NestedPath { literal_slot, body_root: Some(_), .. }
                        if offsets[*literal_slot].is_none()
                );
                evaluate_doc_equal_any(needle, resolved, doc.body, through_body)
            }
            Self::InList { field, values } => {
                let resolved = resolve_doc_field(field, doc, offsets, table)?;
                match resolved {
                    RV::BailSecret => return Ok(FV::BailSecret),
                    RV::Absent => return Ok(FV::False),
                    _ => {}
                }
                for rhs in values {
                    match compare_resolved_value(&resolved, doc.body, CompareOp::Eq, rhs)? {
                        FV::True => return Ok(FV::True),
                        FV::False => {}
                        other => return Ok(other),
                    }
                }
                Ok(FV::False)
            }
            Self::TextMatch { field, op, arg } => {
                let match_str = |s: &str| match op {
                    DocTextOp::Like => like_matches(s, arg),
                    DocTextOp::StartsWith => s.starts_with(arg.as_str()),
                    DocTextOp::EndsWith => s.ends_with(arg.as_str()),
                    DocTextOp::Contains => s.contains(arg.as_str()),
                };
                match resolve_doc_field(field, doc, offsets, table)? {
                    RV::BailSecret => Ok(FV::BailSecret),
                    RV::Absent => Ok(FV::False),
                    RV::Borrowed(BV::Text(s)) => Ok(FV::from_bool(match_str(s))),
                    other => {
                        let Some(v) = other.to_owned_value(doc.body)? else {
                            return Ok(FV::False);
                        };
                        let matched = match op {
                            DocTextOp::Contains => doc_value_contains(&v, arg),
                            _ => runtime_value_text_cow(&v).is_some_and(|s| match_str(&s)),
                        };
                        Ok(FV::from_bool(matched))
                    }
                }
            }
            Self::NullCheck { field, expect_null } => {
                match resolve_doc_field(field, doc, offsets, table)? {
                    RV::BailSecret => Ok(FV::BailSecret),
                    RV::Absent | RV::Borrowed(BV::Null) | RV::Owned(Value::Null) => {
                        Ok(FV::from_bool(*expect_null))
                    }
                    _ => Ok(FV::from_bool(!*expect_null)),
                }
            }
        }
    }
}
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
    use BorrowedDocValue as BV;
    use FilterVerdict as FV;
    use ResolvedDocValue as RV;
    let array = match resolved {
        RV::BailSecret | RV::Borrowed(BV::Secret { .. }) | RV::Owned(Value::Secret(_)) => {
            return Ok(FV::BailSecret);
        }
        RV::Borrowed(BV::Json(bytes)) => {
            if let Some(verdict) = compact_json_text_any(bytes, needle) {
                return Ok(verdict);
            }
            reddb_engine::query::runtime::values::decode_json_array(bytes).unwrap_or(Value::Null)
        }
        RV::Borrowed(BV::Other { offset }) => {
            if matches!(needle, Value::Text(_) | Value::Null) {
                if let Some(v) = document_body_codec::fold_text_array_at_offset(
                    body,
                    offset,
                    FV::False,
                    |state, item| fold_text_any(state, needle, item.map(str::as_bytes)),
                )? {
                    return Ok(v);
                }
            }
            let value = decode_value_at_offset(body, offset)?;
            match &value {
                Value::Secret(_) => return Ok(FV::BailSecret),
                Value::Array(xs) if xs.iter().any(|v| matches!(v, Value::Secret(_))) => {
                    return Ok(FV::BailSecret);
                }
                Value::Array(xs)
                    if !through_body
                        || xs.iter().all(|v| {
                            matches!(v, Value::Null | Value::Text(_) | Value::Boolean(_))
                        }) =>
                {
                    value
                }
                Value::Array(_) | Value::Vector(_) if through_body => {
                    resolve_runtime_document_json_path(&value.to_json(), &[]).unwrap_or(Value::Null)
                }
                _ => return Ok(FV::Unknown),
            }
        }
        RV::Owned(value) => value,
        _ => return Ok(FV::Unknown),
    };
    let res = equal_any(needle, &array, |l, r| {
        crate::bail_if!(matches!(r, Value::Secret(_)), ());
        Ok(runtime_values_equal(l, r))
    });
    Ok(match res {
        Ok(Some(b)) => FV::from_bool(b),
        Ok(None) => FV::Unknown,
        Err(()) => FV::BailSecret,
    })
}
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
fn compare_i64_u64(a: i64, b: u64) -> Ordering {
    if a < 0 {
        Ordering::Less
    } else {
        (a as u64).cmp(&b)
    }
}
fn compare_resolved_value(
    lhs: &ResolvedDocValue<'_>,
    body: &[u8],
    op: CompareOp,
    rhs: &Value,
) -> Result<FilterVerdict, DocBodyError> {
    use BorrowedDocValue as BV;
    use Value as V;
    let matched = match lhs {
        ResolvedDocValue::BailSecret => return Ok(FilterVerdict::BailSecret),
        ResolvedDocValue::Absent => false,
        ResolvedDocValue::Owned(v) => compare_runtime_values(v, rhs, op, &|_| None),
        ResolvedDocValue::Borrowed(b) => match (b, rhs) {
            (BV::Secret { .. }, _) => return Ok(FilterVerdict::BailSecret),
            (BV::Null, _) => match op {
                CompareOp::Eq => matches!(rhs, V::Null),
                CompareOp::Ne => !matches!(rhs, V::Null),
                _ => false,
            },
            (BV::Integer(a) | BV::BigInt(a), V::Integer(b) | V::BigInt(b)) => {
                apply_ord(a.cmp(b), op)
            }
            (BV::UnsignedInteger(a), V::Integer(b) | V::BigInt(b)) => {
                apply_ord(compare_i64_u64(*b, *a).reverse(), op)
            }
            (BV::Integer(a) | BV::BigInt(a), V::UnsignedInteger(b)) => {
                apply_ord(compare_i64_u64(*a, *b), op)
            }
            (BV::UnsignedInteger(a), V::UnsignedInteger(b)) => apply_ord(a.cmp(b), op),
            (BV::Float(a), V::Float(b)) => match op {
                CompareOp::Eq => *a == *b,
                CompareOp::Ne => *a != *b,
                _ => a.partial_cmp(b).is_some_and(|ord| apply_ord(ord, op)),
            },
            (BV::Text(a), V::Text(b)) => apply_ord((*a).cmp(b.as_ref()), op),
            (BV::Bool(a), V::Boolean(b)) if matches!(op, CompareOp::Eq | CompareOp::Ne) => {
                (op == CompareOp::Eq) == (*a == *b)
            }
            (other, _) => compare_runtime_values(&other.to_owned_value(body)?, rhs, op, &|_| None),
        },
    };
    Ok(FilterVerdict::from_bool(matched))
}
fn doc_value_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::Array(vs) => vs.iter().any(|item| doc_value_contains(item, needle)),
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
        JsonValue::Array(vs) => vs.iter().any(|item| doc_json_value_contains(item, needle)),
        JsonValue::String(v) | JsonValue::Decimal(v) => v == needle,
        JsonValue::Integer(v) => v.to_string() == needle,
        JsonValue::Number(v) => v.to_string() == needle,
        JsonValue::Bool(v) => v.to_string() == needle,
        JsonValue::Null | JsonValue::Object(_) => false,
    }
}
fn materialize_borrowed_document_record(
    doc: &BorrowedDocumentEnvelope<'_>,
    table: &str,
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
    if let Some(c) = observed.filter(|_| body.is_some() || projected_roots.is_none()) {
        c.fully_decoded.fetch_add(1, AtomicOrdering::Relaxed);
    }
    if projected_roots.is_none() || body.is_some() {
        let mut row = whole_document_record(doc, table, body)?;
        if let Some(rec) = &mut row {
            rec.set_document_numbers(numbers);
        }
        return Ok(row);
    }
    if let Some(plan) = projection {
        if let Some(row) = plan.read(doc.body, &offsets)? {
            return Ok(Some(row));
        }
    }
    let mut rec = UnifiedRecord::with_capacity(12 + projected_roots.map_or(8, <[&str]>::len));
    let (col_v, kind_v) = (Value::text(table), Value::text("document"));
    let (c_at, u_at) = (
        Value::UnsignedInteger(doc.created_at),
        Value::UnsignedInteger(doc.updated_at),
    );
    for (k, v) in [
        (sys_key_rid(), Value::UnsignedInteger(doc.logical_id.raw())),
        (sys_key_rcollection(), col_v.clone()),
        (sys_key_rkind(), kind_v.clone()),
        (sys_key_rtenant(), Value::Null),
        (sys_key_rcreated_at(), c_at.clone()),
        (sys_key_rupdated_at(), u_at.clone()),
    ] {
        rec.set_arc(k, v);
    }
    for (k, v) in [
        (sys_key_collection(), col_v),
        (sys_key_kind(), kind_v),
        (sys_key_tenant(), Value::Null),
        (sys_key_created_at(), c_at),
        (sys_key_updated_at(), u_at),
    ] {
        rec.set_arc_if_absent(k, v);
    }
    if let Some(cols) = projected_roots {
        for (idx, &col_name) in cols.iter().enumerate() {
            if let Some(off) = offsets[idx] {
                let borrowed = decode_borrowed_value_at_offset(doc.body, off)?;
                if matches!(borrowed, BorrowedDocValue::Secret { .. }) {
                    return Ok(None);
                }
                rec.set(col_name, borrowed.to_owned_value(doc.body)?);
            }
        }
    }
    Ok(Some(rec))
}
fn whole_document_record(
    doc: &BorrowedDocumentEnvelope<'_>,
    table: &str,
    body: Option<Value>,
) -> Result<Option<UnifiedRecord>, DocBodyError> {
    let mut rec = reddb_engine::query::records::RowRecordBuilder::with_capacity(20);
    let (col_v, kind_v) = (Value::text(table), Value::text("document"));
    let (c_at, u_at) = (
        Value::UnsignedInteger(doc.created_at),
        Value::UnsignedInteger(doc.updated_at),
    );
    for (k, v) in [
        ("rid", Value::UnsignedInteger(doc.logical_id.raw())),
        ("rcollection", col_v.clone()),
        ("rkind", kind_v.clone()),
        ("rtenant", Value::Null),
        ("rcreated_at", c_at.clone()),
        ("rupdated_at", u_at.clone()),
        ("collection", col_v),
        ("kind", kind_v),
        ("tenant", Value::Null),
        ("created_at", c_at),
        ("updated_at", u_at),
    ] {
        rec.push(k, v);
    }
    if let Some(body) = body {
        rec.push("body", body);
    }
    let (mut decode_err, mut saw_secret) = (None, false);
    visit_field_offsets_with_dict(doc.body, None, |name, off| {
        if decode_err.is_some() || saw_secret {
            return;
        }
        match decode_borrowed_value_at_offset(doc.body, off) {
            Ok(BorrowedDocValue::Secret { .. }) => saw_secret = true,
            Ok(b) => match b.to_owned_value(doc.body) {
                Ok(val) => rec.push(name, val),
                Err(err) => decode_err = Some(err),
            },
            Err(err) => decode_err = Some(err),
        }
    })?;
    if let Some(err) = decode_err {
        return Err(err);
    }
    Ok((!saw_secret).then(|| rec.finish()))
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
    let mut compiler = DocFieldCompiler::new(table_name, table_alias);
    let Some(compiled_filter) = compiler.compile_opt_filter(filter) else {
        return Ok(None);
    };
    let want_proj = if select_cols.is_empty()
        || select_cols
            .iter()
            .any(|c| c.eq_ignore_ascii_case("body") || c.contains('.'))
        || select_cols.len() > MAX_DOC_ROOT_FIELDS
    {
        None
    } else {
        Some(select_cols.to_vec())
    };
    let observed = scan_metrics::active().then(DocumentScanCounters::default);
    let ctx = DocScanCtx::new(
        db,
        manager,
        table_name,
        table_alias,
        filter,
        snapshot,
        observed.as_ref(),
    );
    ctx.select_core(
        compiled_filter.as_ref(),
        &compiler.roots,
        want_proj.as_deref(),
        &[],
        None,
        limit,
    )
}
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
    let mut compiler = DocFieldCompiler::new(table_name, table_alias);
    let Some(compiled_filter) = compiler.compile_opt_filter(effective_filter) else {
        return Ok(None);
    };
    let order_by = super::table::resolve_order_by_projection_aliases(
        &query.order_by,
        effective_projections,
        table_name,
        table_alias,
    );
    let needed = collect_needed_select_roots(
        effective_projections,
        &order_by,
        table_name,
        table_alias,
        uses_document_projection,
    );
    let (proj_roots, body_slots, projection) = match &needed {
        Some(r) => (
            Some(r.names.as_slice()),
            r.body_slots.as_slice(),
            r.projection.as_ref(),
        ),
        None => (None, &[][..], None),
    };
    let scan_limit = match (query.offset, query.limit) {
        _ if !query.order_by.is_empty() => usize::MAX,
        (Some(off), Some(lim)) => (off as usize).saturating_add(lim as usize),
        (None, Some(lim)) => lim as usize,
        _ => usize::MAX,
    };
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let observed = scan_metrics::active().then(DocumentScanCounters::default);
    let ctx = DocScanCtx::new(
        db,
        &manager,
        table_name,
        table_alias,
        effective_filter,
        snapshot.as_ref(),
        observed.as_ref(),
    );
    let Some(mut records) = ctx.select_core(
        compiled_filter.as_ref(),
        &compiler.roots,
        proj_roots,
        body_slots,
        projection,
        scan_limit,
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
        records.drain(..(offset as usize).min(records.len()));
    }
    if let Some(limit) = query.limit {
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
#[derive(Default)]
struct WorkerSelectAcc {
    chunks: Vec<(usize, Vec<UnifiedRecord>)>,
    len: usize,
}
impl WorkerSelectAcc {
    fn push(&mut self, chunk_idx: usize, rec: UnifiedRecord) {
        self.len += 1;
        if let Some((c, rows)) = self.chunks.last_mut() {
            if *c == chunk_idx {
                rows.push(rec);
                return;
            }
        }
        self.chunks.push((chunk_idx, vec![rec]));
    }
}
fn flatten_worker_select_chunks(mut accs: Vec<WorkerSelectAcc>) -> Vec<UnifiedRecord> {
    if accs.len() == 1 && accs[0].chunks.len() <= 1 {
        return accs
            .pop()
            .unwrap()
            .chunks
            .pop()
            .map_or_else(Vec::new, |(_, rows)| rows);
    }
    let total: usize = accs.iter().map(|a| a.len).sum();
    let mut chunks: Vec<_> = accs.into_iter().flat_map(|a| a.chunks).collect();
    chunks.sort_unstable_by_key(|(cidx, _)| *cidx);
    let mut records = Vec::with_capacity(total);
    for (_, mut rows) in chunks {
        records.append(&mut rows);
    }
    records
}
#[cfg(not(target_family = "wasm"))]
struct ParallelAbort<'a> {
    cancel: &'a QueryCancellationHandle,
    bail: AtomicBool,
    err: parking_lot::Mutex<Option<RedDBError>>,
}
#[cfg(not(target_family = "wasm"))]
impl<'a> ParallelAbort<'a> {
    fn new(cancel: &'a QueryCancellationHandle) -> Self {
        Self {
            cancel,
            bail: AtomicBool::new(false),
            err: parking_lot::Mutex::new(None),
        }
    }
    fn is_bailed(&self) -> bool {
        self.bail.load(AtomicOrdering::Acquire)
    }
    fn trip(&self, err: Option<RedDBError>) {
        if let Some(err) = err {
            self.err.lock().get_or_insert(err);
        }
        self.bail.store(true, AtomicOrdering::Release);
    }
    fn step_eval(
        &self,
        scanned: &mut u32,
        run: impl FnOnce() -> Result<bool, Option<RedDBError>>,
    ) -> bool {
        if self.is_bailed() {
            return false;
        }
        if self.cancel.is_active() && (*scanned & 255) == 0 {
            if let Err(err) = self.cancel.check() {
                self.trip(Some(err));
                return false;
            }
        }
        *scanned = scanned.wrapping_add(1);
        match run() {
            Ok(keep) => keep,
            Err(err) => {
                self.trip(err);
                false
            }
        }
    }
    fn finish(self) -> RedDBResult<bool> {
        if let Some(err) = self.err.into_inner() {
            return Err(err);
        }
        Ok(!self.bail.load(AtomicOrdering::Acquire))
    }
}
struct SeqScanGuard<'a> {
    cancel: &'a QueryCancellationHandle,
    budget_active: bool,
    scanned: u32,
    bail: bool,
    abort_err: Option<RedDBError>,
}
impl<'a> SeqScanGuard<'a> {
    fn new(cancel: &'a QueryCancellationHandle, budget_active: bool) -> Self {
        Self {
            cancel,
            budget_active,
            scanned: 0,
            bail: false,
            abort_err: None,
        }
    }
    fn step(
        &mut self,
        at_limit: bool,
        run: impl FnOnce() -> Result<bool, Option<RedDBError>>,
    ) -> bool {
        if at_limit {
            return false;
        }
        if self.budget_active {
            if let Err(err) = function_budget::charge(1) {
                self.abort_err = Some(err);
                return false;
            }
        }
        if self.cancel.is_active() && (self.scanned & 255) == 0 {
            if let Err(err) = self.cancel.check() {
                self.abort_err = Some(err);
                return false;
            }
        }
        self.scanned = self.scanned.wrapping_add(1);
        match run() {
            Ok(keep) => keep,
            Err(Some(err)) => {
                self.abort_err = Some(err);
                false
            }
            Err(None) => {
                self.bail = true;
                false
            }
        }
    }
    fn finish(self) -> RedDBResult<bool> {
        if let Some(err) = self.abort_err {
            return Err(err);
        }
        if self.budget_active {
            function_budget::charge(0)?;
        }
        Ok(!self.bail)
    }
}
struct DocScanCtx<'a> {
    db: &'a RedDB,
    manager: &'a Arc<SegmentManager>,
    table: &'a str,
    alias: &'a str,
    raw_filter: Option<&'a Filter>,
    snapshot: Option<&'a SnapshotContext>,
    observed: Option<&'a DocumentScanCounters>,
}
impl<'a> DocScanCtx<'a> {
    fn new(
        db: &'a RedDB,
        manager: &'a Arc<SegmentManager>,
        table: &'a str,
        alias: &'a str,
        raw_filter: Option<&'a Filter>,
        snapshot: Option<&'a SnapshotContext>,
        observed: Option<&'a DocumentScanCounters>,
    ) -> Self {
        Self {
            db,
            manager,
            table,
            alias,
            raw_filter,
            snapshot,
            observed,
        }
    }
    fn finish_scan<A>(
        &self,
        ok: bool,
        metrics: BorrowedDocumentScanMetrics,
        accs: Vec<A>,
    ) -> Option<Vec<A>> {
        if !ok {
            return None;
        }
        record_completed_scan(metrics, self.observed);
        Some(accs)
    }
    #[cfg(not(target_family = "wasm"))]
    fn run_resident_parallel<A, FMake, FEval>(
        &self,
        workers: usize,
        cancel: &QueryCancellationHandle,
        make_acc: &FMake,
        eval_resident: &FEval,
    ) -> RedDBResult<Option<Option<Vec<A>>>>
    where
        A: Send,
        FMake: Fn() -> A + Sync,
        FEval: Fn(
                &mut A,
                usize,
                &UnifiedEntity,
                &mut BorrowedDocumentScanMetrics,
            ) -> Result<bool, Option<RedDBError>>
            + Sync,
    {
        let seg_ids = self.manager.segment_ids();
        if seg_ids.len() == 1 {
            let only_seg_id = seg_ids[0];
            let abort = ParallelAbort::new(cancel);
            let (abort_ref, snapshot) = (&abort, self.snapshot);
            let out = self.manager.with_growing_read(|seg| {
                if seg.id() != only_seg_id || !seg.state().is_writable() {
                    return None;
                }
                let mut rows: Vec<&UnifiedEntity> = Vec::with_capacity(seg.live_entity_count());
                rows.extend(UnifiedSegment::iter(seg));
                let active = workers
                    .min(rows.len().div_ceil(RESIDENT_DOC_MORSEL_ROWS))
                    .max(1);
                let next_chunk = AtomicUsize::new(0);
                let (next_ref, slice) = (&next_chunk, rows.as_slice());
                let run_worker = || -> (A, BorrowedDocumentScanMetrics) {
                    let (mut acc, mut local_m, mut scanned) =
                        (make_acc(), BorrowedDocumentScanMetrics::default(), 0u32);
                    while !abort_ref.is_bailed() {
                        let cidx = next_ref.fetch_add(1, AtomicOrdering::Relaxed);
                        let start = cidx.saturating_mul(RESIDENT_DOC_MORSEL_ROWS);
                        if start >= slice.len() {
                            break;
                        }
                        let end = (start + RESIDENT_DOC_MORSEL_ROWS).min(slice.len());
                        for &entity in &slice[start..end] {
                            if !abort_ref.step_eval(&mut scanned, || {
                                if !SegmentManager::scan_entity_visible(snapshot, entity) {
                                    local_m.invisible_rows += 1;
                                    Ok(true)
                                } else {
                                    eval_resident(&mut acc, cidx, entity, &mut local_m)
                                }
                            }) {
                                break;
                            }
                        }
                    }
                    (acc, local_m)
                };
                let outs = super::run_scan_workers(active, |_| run_worker());
                let mut total_m = BorrowedDocumentScanMetrics {
                    workers_used: active,
                    ..Default::default()
                };
                let mut accs = Vec::with_capacity(outs.len());
                for (acc, m) in outs {
                    total_m.merge_from(m);
                    accs.push(acc);
                }
                Some((accs, total_m))
            });
            if let Some(Some((accs, metrics))) = out {
                if !self.manager.has_backing() {
                    return Ok(Some(self.finish_scan(abort.finish()?, metrics, accs)));
                }
            }
        } else if !seg_ids.is_empty() {
            let abort = ParallelAbort::new(cancel);
            let abort_ref = &abort;
            let (accs, mut metrics, _) = self.manager.scan_fold_with_workers(
                self.snapshot,
                workers,
                || {
                    (
                        vec![make_acc()],
                        BorrowedDocumentScanMetrics::default(),
                        0u32,
                    )
                },
                |(accs, local_m, scanned), entity| {
                    abort_ref
                        .step_eval(scanned, || eval_resident(&mut accs[0], 0, entity, local_m));
                },
                |(mut a_accs, mut a_m, a_s), (mut b_accs, b_m, b_s)| {
                    a_accs.append(&mut b_accs);
                    a_m.merge_from(b_m);
                    (a_accs, a_m, a_s.wrapping_add(b_s))
                },
            );
            if !self.manager.has_backing() {
                metrics.workers_used = accs.len();
                return Ok(Some(self.finish_scan(abort.finish()?, metrics, accs)));
            }
        }
        Ok(None)
    }
    #[allow(clippy::too_many_arguments)]
    fn run_scan<A, FMake, FAtLimit, FBorrowed, FFallbackRec>(
        &self,
        secret_cols: Option<&[String]>,
        allow_resident_par: bool,
        allow_paged_par: bool,
        make_acc: FMake,
        at_limit: FAtLimit,
        on_borrowed: FBorrowed,
        on_fallback_record: FFallbackRec,
    ) -> RedDBResult<Option<Vec<A>>>
    where
        A: Send,
        FMake: Fn() -> A + Sync,
        FAtLimit: Fn(&A) -> bool,
        FBorrowed: Fn(&mut A, usize, &BorrowedDocumentEnvelope<'_>) -> Result<bool, Option<RedDBError>>
            + Sync,
        FFallbackRec: Fn(&mut A, usize, &UnifiedEntity, UnifiedRecord) -> Result<bool, Option<RedDBError>>
            + Sync,
    {
        let cancel = QueryCancellationHandle::capture();
        cancel.check()?;
        let budget_active = function_budget::active();
        if budget_active {
            function_budget::charge(0)?;
        }
        let can_parallel = !cfg!(target_family = "wasm")
            && !function_budget::stored_function_active()
            && self
                .snapshot
                .is_none_or(|c| c.serializable_reader.is_none());
        let _ = (can_parallel, allow_resident_par, allow_paged_par);
        let (make_acc, on_borrowed, on_fallback_record) =
            (&make_acc, &on_borrowed, &on_fallback_record);
        let stored = StoredRows::of(self.db, self.table);
        let stored_ref = &stored;
        let eval_fallback = |acc: &mut A,
                             cidx: usize,
                             entity: &UnifiedEntity|
         -> Result<bool, Option<RedDBError>> {
            if let Some(c) = self.observed {
                c.used_fallback.store(true, AtomicOrdering::Relaxed);
            }
            let prepared = stored_ref.read(entity);
            let entity = prepared.as_ref();
            if matches!(prepared, std::borrow::Cow::Owned(_)) {
                match borrow_resident_document_envelope(entity) {
                    ResidentDocBorrow::Document(doc) => return on_borrowed(acc, cidx, &doc),
                    ResidentDocBorrow::ModerationHidden => return Ok(true),
                    ResidentDocBorrow::NeedFullDecode => {}
                }
            }
            let Some(record) = runtime_table_record_from_entity_ref(entity) else {
                return Ok(true);
            };
            if let Some(c) = self.observed {
                c.entity_rows.fetch_add(1, AtomicOrdering::Relaxed);
            }
            crate::bail_if!(
                entity_record_contains_secret_on_cols(&record, secret_cols),
                None
            );
            if let Some(f) = self.raw_filter {
                match evaluate_runtime_filter_result_with_db(
                    Some(self.db),
                    &record,
                    f,
                    Some(self.table),
                    Some(self.alias),
                ) {
                    Ok(true) => {}
                    Ok(false) => return Ok(true),
                    Err(err) => return Err(Some(err)),
                }
            }
            on_fallback_record(acc, cidx, entity, record)
        };
        let eval_fallback = &eval_fallback;
        let eval_resident = |acc: &mut A,
                             cidx: usize,
                             entity: &UnifiedEntity,
                             m: &mut BorrowedDocumentScanMetrics|
         -> Result<bool, Option<RedDBError>> {
            match borrow_resident_document_envelope(entity) {
                ResidentDocBorrow::Document(doc) => {
                    m.overlay_rows += 1;
                    m.borrowed_rows += 1;
                    on_borrowed(acc, cidx, &doc)
                }
                ResidentDocBorrow::ModerationHidden => {
                    m.moderation_hidden_rows += 1;
                    Ok(true)
                }
                ResidentDocBorrow::NeedFullDecode => {
                    m.overlay_rows += 1;
                    m.fallback_entity_rows += 1;
                    eval_fallback(acc, cidx, entity)
                }
            }
        };
        let eval_resident = &eval_resident;
        let eval_paged = |acc: &mut A,
                          cidx: usize,
                          item: BorrowedDocumentScanItem<'_>|
         -> Result<bool, Option<RedDBError>> {
            match item {
                BorrowedDocumentScanItem::Borrowed(doc) => on_borrowed(acc, cidx, &doc),
                BorrowedDocumentScanItem::Entity(entity) => {
                    if !self.db.entity_visible_in_collection_at_read(
                        self.table,
                        self.manager,
                        entity,
                    ) {
                        return Ok(true);
                    }
                    match borrow_resident_document_envelope(entity) {
                        ResidentDocBorrow::Document(doc) => on_borrowed(acc, cidx, &doc),
                        ResidentDocBorrow::ModerationHidden => Ok(true),
                        ResidentDocBorrow::NeedFullDecode => eval_fallback(acc, cidx, entity),
                    }
                }
            }
        };
        if !self.manager.has_backing() {
            #[cfg(not(target_family = "wasm"))]
            if can_parallel && allow_resident_par && !budget_active {
                if let Some(lease) = try_doc_scan_workers(self.db, self.manager) {
                    if let Some(done) =
                        self.run_resident_parallel(lease.workers, &cancel, make_acc, eval_resident)?
                    {
                        return Ok(done);
                    }
                }
            }
            if !self.manager.has_backing() {
                let mut acc = make_acc();
                let mut metrics = BorrowedDocumentScanMetrics {
                    workers_used: 1,
                    ..Default::default()
                };
                let mut guard = SeqScanGuard::new(&cancel, budget_active);
                self.manager.scan_for_each(self.snapshot, |entity| {
                    guard.step(at_limit(&acc), || {
                        eval_resident(&mut acc, 0, entity, &mut metrics)
                    })
                });
                if !self.manager.has_backing() {
                    return Ok(self.finish_scan(guard.finish()?, metrics, vec![acc]));
                }
            }
            if let Some(c) = self.observed {
                c.discard_resident_attempt();
            }
        }
        #[cfg(not(target_family = "wasm"))]
        if let Some(lease) = (can_parallel && allow_paged_par)
            .then(|| try_doc_scan_workers(self.db, self.manager))
            .flatten()
        {
            let abort = ParallelAbort::new(&cancel);
            let abort_ref = &abort;
            let (worker_accs, metrics) = self
                .manager
                .try_scan_borrowed_documents_parallel(
                    self.snapshot,
                    usize::MAX,
                    lease.workers,
                    DOC_MORSEL_LEAVES,
                    || (make_acc(), 0u32),
                    |(acc, scanned), cidx, item| {
                        abort_ref.step_eval(scanned, || eval_paged(acc, cidx, item))
                    },
                )
                .map_err(RedDBError::from)?;
            if !abort.finish()? {
                return Ok(None);
            }
            cancel.check()?;
            let accs = worker_accs.into_iter().map(|(acc, _)| acc).collect();
            return Ok(self.finish_scan(true, metrics, accs));
        }
        let mut acc = make_acc();
        let mut guard = SeqScanGuard::new(&cancel, budget_active);
        let metrics = self
            .manager
            .try_scan_borrowed_documents(self.snapshot, usize::MAX, |item| {
                guard.step(at_limit(&acc), || eval_paged(&mut acc, 0, item))
            })
            .map_err(RedDBError::from)?;
        Ok(self.finish_scan(guard.finish()?, metrics, vec![acc]))
    }
    fn select_core(
        &self,
        compiled_filter: Option<&DocFilterNode>,
        filter_roots: &DocRootRegistry,
        projected_roots: Option<&[String]>,
        body_slots: &[usize],
        projection: Option<&DirectDocProjection>,
        limit: usize,
    ) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
        let plan = DocSelectPlan {
            table: self.table,
            compiled_filter,
            filter_roots: filter_roots.as_str_slice(),
            proj_roots: projected_roots.map(|cols| cols.iter().map(String::as_str).collect()),
            raw_proj_roots: projected_roots,
            body_slots,
            projection,
            limit,
            observed: self.observed,
        };
        let Some(accs) = self.run_scan(
            projected_roots,
            limit == usize::MAX,
            limit == usize::MAX,
            WorkerSelectAcc::default,
            |acc| acc.len >= limit,
            |acc, cidx, doc| plan.eval_borrowed(acc, cidx, doc),
            |acc, cidx, entity, rec| plan.eval_fallback(acc, cidx, entity, rec),
        )?
        else {
            return Ok(None);
        };
        Ok(Some(flatten_worker_select_chunks(accs)))
    }
}
struct DocSelectPlan<'a> {
    table: &'a str,
    compiled_filter: Option<&'a DocFilterNode>,
    filter_roots: Vec<&'a str>,
    proj_roots: Option<Vec<&'a str>>,
    raw_proj_roots: Option<&'a [String]>,
    body_slots: &'a [usize],
    projection: Option<&'a DirectDocProjection>,
    limit: usize,
    observed: Option<&'a DocumentScanCounters>,
}
impl<'a> DocSelectPlan<'a> {
    fn eval_borrowed(
        &self,
        acc: &mut WorkerSelectAcc,
        cidx: usize,
        doc: &BorrowedDocumentEnvelope<'_>,
    ) -> Result<bool, Option<RedDBError>> {
        if let Some(cf) = self.compiled_filter {
            let mut offsets = [None; MAX_DOC_ROOT_FIELDS];
            crate::bail_if!(
                resolve_field_offsets_last_wins(doc.body, None, &self.filter_roots, &mut offsets)
                    .is_err(),
                None
            );
            if !cf.matches_doc(doc, &offsets, self.table, self.observed)? {
                return Ok(true);
            }
        }
        match materialize_borrowed_document_record(
            doc,
            self.table,
            self.proj_roots.as_deref(),
            self.body_slots,
            self.projection,
            self.observed,
        ) {
            Ok(Some(rec)) => {
                if let Some(c) = self.observed {
                    c.materialized.fetch_add(1, AtomicOrdering::Relaxed);
                }
                acc.push(cidx, rec);
                Ok(acc.len < self.limit)
            }
            Ok(None) | Err(_) => Err(None),
        }
    }
    fn eval_fallback(
        &self,
        acc: &mut WorkerSelectAcc,
        cidx: usize,
        entity: &UnifiedEntity,
        record: UnifiedRecord,
    ) -> Result<bool, Option<RedDBError>> {
        let out = match self.raw_proj_roots {
            Some(cols) if self.body_slots.is_empty() && !cols.is_empty() => {
                let mut proj =
                    reddb_engine::query::records::runtime_table_record_from_entity_ref_projected(
                        entity, cols,
                    )
                    .unwrap_or(record);
                proj.remove_column("body");
                proj
            }
            _ => record,
        };
        acc.push(cidx, out);
        Ok(acc.len < self.limit)
    }
}
#[derive(Debug, Clone)]
enum DocAggOp {
    CountOnly(usize, DocFieldSource),
    SumCount(usize, bool, DocFieldSource),
    MinMax(ProjSlot, DocFieldSource),
}
impl DocAggOp {
    fn field(&self) -> &DocFieldSource {
        match self {
            Self::CountOnly(_, f) | Self::SumCount(_, _, f) | Self::MinMax(_, f) => f,
        }
    }
}
pub(super) enum PagedDocumentAggOutcome {
    Handled {
        groups: Vec<(Vec<Value>, SlottedAggState)>,
        matched_count: u64,
    },
    Fallback,
}
struct GroupStore<'p> {
    agg_plan: &'p CompiledAggPlan,
    max_groups: usize,
    groups: Vec<(Vec<Value>, SlottedAggState)>,
}
impl<'p> GroupStore<'p> {
    fn alloc(&mut self, values: Vec<Value>) -> Option<usize> {
        if self.groups.len() >= self.max_groups {
            return None;
        }
        let idx = self.groups.len();
        self.groups
            .push((values, SlottedAggState::new(self.agg_plan)));
        Some(idx)
    }
    fn opt(&mut self, slot: &mut Option<usize>, val: Value) -> Option<usize> {
        if let Some(idx) = *slot {
            return Some(idx);
        }
        let idx = self.alloc(vec![val])?;
        *slot = Some(idx);
        Some(idx)
    }
    fn map<K: Eq + std::hash::Hash, S: std::hash::BuildHasher>(
        &mut self,
        map: &mut HashMap<K, usize, S>,
        key: K,
        vals: Vec<Value>,
    ) -> Option<usize> {
        if let Some(&idx) = map.get(&key) {
            return Some(idx);
        }
        let idx = self.alloc(vals)?;
        map.insert(key, idx);
        Some(idx)
    }
}
struct WorkerDocAggTable<'p> {
    store: GroupStore<'p>,
    scalar_count: bool,
    group_count: usize,
    matched_count: u64,
    scalar_state: SlottedAggState,
    null_idx: Option<usize>,
    bool_idx: [Option<usize>; 2],
    int_idx: FastHashMap<i64, usize>,
    uint_idx: FastHashMap<u64, usize>,
    str_idx: FastHashMap<Arc<str>, usize>,
    key_idx: HashMap<AggregateGroupKey, usize>,
}
impl<'p> WorkerDocAggTable<'p> {
    fn new(
        agg_plan: &'p CompiledAggPlan,
        scalar_count: bool,
        group_count: usize,
        max_groups: usize,
    ) -> Self {
        Self {
            store: GroupStore {
                agg_plan,
                max_groups,
                groups: Vec::new(),
            },
            scalar_count,
            group_count,
            matched_count: 0,
            scalar_state: SlottedAggState::new(agg_plan),
            null_idx: None,
            bool_idx: [None, None],
            int_idx: FastHashMap::default(),
            uint_idx: FastHashMap::default(),
            str_idx: FastHashMap::default(),
            key_idx: HashMap::new(),
        }
    }
    fn get_or_insert_text(&mut self, s: &str) -> Option<&mut SlottedAggState> {
        let idx = match self.str_idx.get(s) {
            Some(&idx) => idx,
            None => {
                let arc: Arc<str> = Arc::from(s);
                let idx = self.store.alloc(vec![Value::Text(Arc::clone(&arc))])?;
                self.str_idx.insert(arc, idx);
                idx
            }
        };
        Some(&mut self.store.groups[idx].1)
    }
    fn get_or_insert_single_borrowed(
        &mut self,
        val: ResolvedDocValue<'_>,
        body: &[u8],
    ) -> Result<Option<&mut SlottedAggState>, DocBodyError> {
        use BorrowedDocValue as BV;
        use ResolvedDocValue as RV;
        use Value as V;
        let idx = match val {
            RV::BailSecret => return Ok(None),
            RV::Absent | RV::Borrowed(BV::Null) | RV::Owned(V::Null) => {
                self.store.opt(&mut self.null_idx, V::Null)
            }
            RV::Borrowed(BV::Bool(b)) | RV::Owned(V::Boolean(b)) => self
                .store
                .opt(&mut self.bool_idx[usize::from(b)], V::Boolean(b)),
            RV::Borrowed(BV::Integer(n) | BV::BigInt(n))
            | RV::Owned(V::Integer(n) | V::BigInt(n)) => {
                self.store.map(&mut self.int_idx, n, vec![V::Integer(n)])
            }
            RV::Borrowed(BV::UnsignedInteger(u)) | RV::Owned(V::UnsignedInteger(u)) => self
                .store
                .map(&mut self.uint_idx, u, vec![V::UnsignedInteger(u)]),
            RV::Borrowed(BV::Text(s)) => return Ok(self.get_or_insert_text(s)),
            RV::Owned(V::Text(ref s)) => return Ok(self.get_or_insert_text(s)),
            other => {
                let owned = other.to_owned_value(body)?.unwrap_or(V::Null);
                return Ok(self.get_or_insert_multi(vec![owned]));
            }
        };
        Ok(idx.map(|i| &mut self.store.groups[i].1))
    }
    fn get_or_insert_multi(&mut self, values: Vec<Value>) -> Option<&mut SlottedAggState> {
        let key = build_aggregate_group_key(&values);
        let idx = self.store.map(&mut self.key_idx, key, values)?;
        Some(&mut self.store.groups[idx].1)
    }
    fn into_groups(self) -> (Vec<(Vec<Value>, SlottedAggState)>, u64) {
        if self.scalar_count {
            return (Vec::new(), self.matched_count);
        }
        if self.group_count == 0 {
            return if self.scalar_state.count == 0 {
                (Vec::new(), 0)
            } else {
                (vec![(Vec::new(), self.scalar_state)], self.matched_count)
            };
        }
        (self.store.groups, self.matched_count)
    }
}
fn merge_worker_agg_tables(
    worker_accs: Vec<WorkerDocAggTable<'_>>,
    scalar_count: bool,
    max_groups: usize,
) -> PagedDocumentAggOutcome {
    if worker_accs.len() == 1 {
        let (groups, matched_count) = worker_accs.into_iter().next().unwrap().into_groups();
        return PagedDocumentAggOutcome::Handled {
            groups,
            matched_count,
        };
    }
    if scalar_count {
        return PagedDocumentAggOutcome::Handled {
            groups: Vec::new(),
            matched_count: worker_accs.iter().map(|a| a.matched_count).sum(),
        };
    }
    let mut merged: HashMap<AggregateGroupKey, (Vec<Value>, SlottedAggState)> = HashMap::new();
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
            let cur_len = merged.len();
            match merged.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut occ) => {
                    occ.get_mut().1.merge_with_host(&NativeAggregateHost, state);
                }
                std::collections::hash_map::Entry::Vacant(vac) => {
                    if cur_len >= max_groups {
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
}
struct DocAggPlan<'a> {
    db: &'a RedDB,
    table: &'a str,
    alias: &'a str,
    root_strs: Vec<&'a str>,
    compiled_filter: Option<&'a DocFilterNode>,
    group_sources: &'a [DocFieldSource],
    group_field_refs: &'a [FieldRef],
    agg_ops: &'a [DocAggOp],
    agg_fallback_fields: &'a [(ProjSlot, FieldRef)],
    scalar_count: bool,
    observed: Option<&'a DocumentScanCounters>,
}
impl<'a> DocAggPlan<'a> {
    fn eval_borrowed(
        &self,
        acc: &mut WorkerDocAggTable<'_>,
        doc: &BorrowedDocumentEnvelope<'_>,
    ) -> Result<bool, Option<RedDBError>> {
        let mut offsets = [None; MAX_DOC_ROOT_FIELDS];
        crate::bail_if!(
            !self.root_strs.is_empty()
                && resolve_field_offsets_last_wins(doc.body, None, &self.root_strs, &mut offsets)
                    .is_err(),
            None
        );
        if let Some(cf) = self.compiled_filter {
            if !cf.matches_doc(doc, &offsets, self.table, self.observed)? {
                return Ok(true);
            }
        }
        if let Some(c) = self.observed {
            c.aggregated.fetch_add(1, AtomicOrdering::Relaxed);
        }
        if self.scalar_count {
            acc.matched_count += 1;
            return Ok(true);
        }
        let state = match self.group_sources {
            [] => &mut acc.scalar_state,
            [only] => {
                let gval = resolve_doc_field(only, doc, &offsets, self.table).map_err(|_| None)?;
                acc.get_or_insert_single_borrowed(gval, doc.body)
                    .map_err(|_| None)?
                    .ok_or(None)?
            }
            many => {
                let mut gvals = Vec::with_capacity(many.len());
                for src in many {
                    let r = resolve_doc_field(src, doc, &offsets, self.table).map_err(|_| None)?;
                    crate::bail_if!(matches!(r, ResolvedDocValue::BailSecret), None);
                    gvals.push(
                        r.to_owned_value(doc.body)
                            .map_err(|_| None)?
                            .unwrap_or(Value::Null),
                    );
                }
                acc.get_or_insert_multi(gvals).ok_or(None)?
            }
        };
        state.count += 1;
        for op in self.agg_ops {
            let resolved =
                resolve_doc_field(op.field(), doc, &offsets, self.table).map_err(|_| None)?;
            crate::bail_if!(matches!(resolved, ResolvedDocValue::BailSecret), None);
            match op {
                DocAggOp::CountOnly(slot_idx, _) => {
                    if resolved.is_non_null() {
                        state.count_only[*slot_idx] += 1;
                    }
                }
                DocAggOp::SumCount(slot_idx, with_sq, _) => {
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
                        if *with_sq {
                            state.sum_squares[*slot_idx] += n * n;
                        }
                    }
                }
                DocAggOp::MinMax(slot, _) => {
                    if let Some(v) = resolved.to_owned_value(doc.body).map_err(|_| None)? {
                        state.accumulate(&NativeAggregateHost, slot, v);
                    }
                }
            }
        }
        acc.matched_count += 1;
        Ok(true)
    }
    fn eval_fallback(
        &self,
        acc: &mut WorkerDocAggTable<'_>,
        record: UnifiedRecord,
    ) -> Result<bool, Option<RedDBError>> {
        if self.scalar_count {
            acc.matched_count += 1;
            return Ok(true);
        }
        let record = with_absent_fields(
            Some(self.db),
            &record,
            Some(self.table),
            Some(self.alias),
            |visit| {
                for f in self
                    .group_field_refs
                    .iter()
                    .chain(self.agg_fallback_fields.iter().map(|(_, f)| f))
                {
                    visit(f);
                }
            },
        );
        let state = match self.group_field_refs {
            [] => &mut acc.scalar_state,
            [only] => {
                let v = resolve_runtime_field(&record, only, Some(self.table), Some(self.alias))
                    .unwrap_or(Value::Null);
                crate::bail_if!(matches!(v, Value::Secret(_)), None);
                acc.get_or_insert_single_borrowed(ResolvedDocValue::Owned(v), &[])
                    .map_err(|_| None)?
                    .ok_or(None)?
            }
            many => {
                let mut gvals = Vec::with_capacity(many.len());
                for fref in many {
                    let v =
                        resolve_runtime_field(&record, fref, Some(self.table), Some(self.alias))
                            .unwrap_or(Value::Null);
                    crate::bail_if!(matches!(v, Value::Secret(_)), None);
                    gvals.push(v);
                }
                acc.get_or_insert_multi(gvals).ok_or(None)?
            }
        };
        state.count += 1;
        for (slot, fref) in self.agg_fallback_fields {
            if let Some(v) =
                resolve_runtime_field(&record, fref, Some(self.table), Some(self.alias))
            {
                crate::bail_if!(matches!(v, Value::Secret(_)), None);
                state.accumulate(&NativeAggregateHost, slot, v);
            }
        }
        acc.matched_count += 1;
        Ok(true)
    }
}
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
    use PagedDocumentAggOutcome::Fallback;
    if !can_use_borrowed_document_scan(db, manager, query, table_name)
        || effective_group_by.len() > MAX_DOC_GROUP_COLS
        || aggregate_filters.iter().any(Option::is_some)
    {
        return Ok(Fallback);
    }
    let mut compiler = DocFieldCompiler::new(table_name, table_alias);
    let Some(compiled_filter) = compiler.compile_opt_filter(effective_filter) else {
        return Ok(Fallback);
    };
    let mut group_sources = Vec::with_capacity(effective_group_by.len());
    let mut group_field_refs = Vec::with_capacity(effective_group_by.len());
    for binding in effective_group_by {
        let Expr::Column { field, .. } = &binding.expression else {
            return Ok(Fallback);
        };
        let Some(src) = compiler.classify(field) else {
            return Ok(Fallback);
        };
        group_sources.push(src);
        group_field_refs.push(field.clone());
    }
    let (mut agg_ops, mut agg_fallback_fields) = (Vec::new(), Vec::new());
    for (proj_idx, proj) in all_aggregate_projections.iter().enumerate() {
        let Projection::Function(func, args) = proj else {
            continue;
        };
        if !is_aggregate_function(base_function_name(func)) {
            continue;
        }
        let Some(&slot) = agg_plan.proj_slots.get(proj_idx) else {
            continue;
        };
        if matches!(slot, ProjSlot::CountStar | ProjSlot::Shared) {
            continue;
        }
        let arg_field = match args.first() {
            Some(Projection::Field(field, _)) => field.clone(),
            Some(Projection::Column(col)) if !col.starts_with("LIT:") && col != "*" => {
                FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                }
            }
            _ => return Ok(Fallback),
        };
        let Some(src) = compiler.classify(&arg_field) else {
            return Ok(Fallback);
        };
        let op = match slot {
            ProjSlot::CountOnly(idx) => DocAggOp::CountOnly(idx, src),
            ProjSlot::SumCount(idx) => DocAggOp::SumCount(idx, false, src),
            ProjSlot::SumCountSq(idx) => DocAggOp::SumCount(idx, true, src),
            ProjSlot::Min(_) | ProjSlot::Max(_) => DocAggOp::MinMax(slot, src),
            _ => return Ok(Fallback),
        };
        agg_ops.push(op);
        agg_fallback_fields.push((slot, arg_field));
    }
    let observed = scan_metrics::active().then(DocumentScanCounters::default);
    let group_count = group_sources.len();
    let allow_paged_par = group_count == 0
        && agg_ops
            .iter()
            .all(|op| matches!(op, DocAggOp::CountOnly(..)));
    let plan = DocAggPlan {
        db,
        table: table_name,
        alias: table_alias,
        root_strs: compiler.roots.as_str_slice(),
        compiled_filter: compiled_filter.as_ref(),
        group_sources: &group_sources,
        group_field_refs: &group_field_refs,
        agg_ops: &agg_ops,
        agg_fallback_fields: &agg_fallback_fields,
        scalar_count,
        observed: observed.as_ref(),
    };
    let ctx = DocScanCtx::new(
        db,
        manager,
        table_name,
        table_alias,
        effective_filter,
        snapshot,
        observed.as_ref(),
    );
    let Some(accs) = ctx.run_scan(
        None,
        true,
        allow_paged_par,
        || WorkerDocAggTable::new(agg_plan, scalar_count, group_count, max_groups),
        |_| false,
        |acc, _, doc| plan.eval_borrowed(acc, doc),
        |acc, _, _, rec| plan.eval_fallback(acc, rec),
    )?
    else {
        return Ok(Fallback);
    };
    Ok(merge_worker_agg_tables(accs, scalar_count, max_groups))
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
        doc_bitmap_override_lock, try_scan_document_collection_with_bitmap, DocBitmapScanOutcome,
        ScopedDocBitmapCacheOverride,
    };
    use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use reddb_engine::query::runtime::values::{equal_any, runtime_values_equal};
    use reddb_engine::storage::scan_metrics::CountScan;
    use reddb_types::document_body_codec;
    use reddb_types::key_dictionary::KeyDictionary;
    use std::collections::{BTreeMap, HashMap as StdHashMap};
    use std::time::Instant;
    type BorrowOv = ScopedBorrowedDocScanOverride;
    type WorkersOv = ScopedResidentDocWorkersOverride;
    type BmpOv = ScopedDocBitmapCacheOverride;
    fn last_metrics() -> Option<BorrowedDocumentScanMetrics> {
        take_last_borrowed_doc_scan_metrics()
    }
    const VN: Value = Value::Null;
    fn vi(n: i64) -> Value {
        Value::Integer(n)
    }
    fn vu(n: u64) -> Value {
        Value::UnsignedInteger(n)
    }
    fn vb(b: bool) -> Value {
        Value::Boolean(b)
    }
    fn vf(x: f64) -> Value {
        Value::Float(x)
    }
    fn va(v: Vec<Value>) -> Value {
        Value::Array(v)
    }
    fn vt(s: impl Into<String>) -> Value {
        Value::text(s.into())
    }
    fn vj(b: impl AsRef<[u8]>) -> Value {
        Value::Json(b.as_ref().to_vec())
    }
    fn org_tier(org: u64, tier: u64) -> Value {
        vj(format!(r#"{{"org":"org_{org}","tier":{tier}}}"#))
    }
    fn cmp_score(op: CompareOp, v: i64) -> Filter {
        Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "score".into(),
            },
            op,
            value: vi(v),
        }
    }
    fn record_to_map(rec: &UnifiedRecord) -> BTreeMap<String, Value> {
        rec.iter_fields()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }
    fn assert_records_eq(actual: &[UnifiedRecord], expected: &[UnifiedRecord]) {
        assert_eq!(actual.len(), expected.len());
        for (a, e) in actual.iter().zip(expected) {
            let a_map = record_to_map(a);
            let mut e_map = record_to_map(e);
            if !a_map.contains_key("body") {
                e_map.remove("body");
            }
            assert_eq!(a_map, e_map);
        }
    }
    fn assert_fields(row: &UnifiedRecord, expected: &[(&str, Value)]) {
        for (k, v) in expected {
            assert_eq!(row.get(k), Some(v));
        }
    }
    struct AuthResetGuard;
    impl Drop for AuthResetGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            set_anonymous_request(false);
        }
    }
    struct DocScanGuard {
        _borrowed: Option<BorrowOv>,
        _bmp: BmpOv,
        _bmp_lock: std::sync::MutexGuard<'static, ()>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    impl DocScanGuard {
        fn lock(bmp: bool, bor: Option<bool>) -> Self {
            let (_lock, _bmp_lock) = (
                borrowed_doc_scan_override_lock(),
                doc_bitmap_override_lock(),
            );
            Self {
                _borrowed: bor.map(BorrowOv::force),
                _bmp: BmpOv::force(bmp),
                _bmp_lock,
                _lock,
            }
        }
    }
    struct DocFixture {
        rt: RedDBRuntime,
        _dir: tempfile::TempDir,
        _guard: Option<DocScanGuard>,
        col: &'static str,
    }
    impl DocFixture {
        fn new(bounded: bool, col: &'static str, guard: Option<(bool, Option<bool>)>) -> Self {
            let _guard = guard.map(|(bmp, bor)| DocScanGuard::lock(bmp, bor));
            let _dir = tempfile::tempdir().unwrap();
            let (file, mb) = if bounded {
                ("b42-doc-scan.rdb", 64)
            } else {
                ("b42b-resident-doc-scan.rdb", 256)
            };
            let opts = RedDBOptions::persistent(_dir.path().join(file))
                .with_memory_budget(mb * 1024 * 1024)
                .with_bounded_disk_residency(bounded)
                .with_auto_checkpoint(0);
            let mut rt = RedDBRuntime::with_options(opts).unwrap();
            rt.stop_background_tasks_for_test();
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            if !col.is_empty() {
                rt.exec(&format!("CREATE DOCUMENT {col}"));
            }
            Self {
                rt,
                _dir,
                _guard,
                col,
            }
        }
        fn paged(col: &'static str) -> Self {
            Self::new(true, col, Some((false, None)))
        }
        fn paged_forced(col: &'static str, bmp: bool) -> Self {
            Self::new(true, col, Some((bmp, Some(true))))
        }
        fn resident(col: &'static str) -> Self {
            Self::new(false, col, Some((false, None)))
        }
        fn resident_forced(col: &'static str) -> Self {
            Self::new(false, col, Some((false, Some(true))))
        }
        fn exec(&self, sql: &str) {
            self.rt.exec(sql);
        }
        fn checkpoint(&self) {
            self.rt.checkpoint().unwrap();
        }
        fn mgr(&self) -> Arc<SegmentManager> {
            self.rt.db().store().get_collection(self.col).unwrap()
        }
        fn query(&self, sql: &str) -> Vec<UnifiedRecord> {
            self.rt.invalidate_result_cache();
            self.rt.inner.query_cache.write().clear();
            self.rt.execute_query(sql).expect(sql).result.records
        }
        fn run_as(&self, borrowed: bool, sql: &str) -> Vec<UnifiedRecord> {
            let _ov = BorrowOv::force(borrowed);
            self.query(sql)
        }
        fn run_off_both(&self, sql: &str) -> Vec<UnifiedRecord> {
            let (_off, _bmp) = (BorrowOv::force(false), BmpOv::force(false));
            self.query(sql)
        }
        fn write_raw(&self, col: &str, id: u64, fields: StdHashMap<String, Value>, update: bool) {
            let mgr = self.rt.db().store().get_collection(col).unwrap();
            let mut row = RowData::new(Vec::new());
            row.named = Some(Box::new(fields));
            let kind = EntityKind::TableRow {
                table: Arc::from(col),
                row_id: id,
            };
            let entity = UnifiedEntity::new(EntityId::new(id), kind, EntityData::Row(row));
            if update {
                mgr.update(entity).unwrap();
            } else {
                mgr.insert(entity).unwrap();
            }
        }
        fn put_in(
            &self,
            col: &str,
            id: u64,
            body_fields: &[(&str, Value)],
            extra: &[(&str, Value)],
            update: bool,
        ) {
            let refs: Vec<(&str, &Value)> = body_fields.iter().map(|(k, v)| (*k, v)).collect();
            let mut body = Vec::new();
            document_body_codec::encode(&refs, &mut body).unwrap();
            let mut map = StdHashMap::with_capacity(1 + extra.len());
            map.insert("body".into(), Value::Json(body));
            for (k, v) in extra {
                map.insert((*k).into(), v.clone());
            }
            self.write_raw(col, id, map, update);
        }
        fn put(&self, id: u64, fields: &[(&str, Value)]) {
            self.put_in(self.col, id, fields, &[], false);
        }
        fn put1(&self, id: u64, k: &str, v: Value) {
            self.put(id, &[(k, v)]);
        }
        fn put2(&self, id: u64, k1: &str, v1: Value, k2: &str, v2: Value) {
            self.put(id, &[(k1, v1), (k2, v2)]);
        }
        fn put3(&self, id: u64, k1: &str, v1: Value, k2: &str, v2: Value, k3: &str, v3: Value) {
            self.put(id, &[(k1, v1), (k2, v2), (k3, v3)]);
        }
        fn put_extra(&self, id: u64, fields: &[(&str, Value)], extra: &[(&str, Value)]) {
            self.put_in(self.col, id, fields, extra, false);
        }
        fn upsert(&self, id: u64, fields: &[(&str, Value)]) {
            self.put_in(self.col, id, fields, &[], true);
        }
        fn parity(&self, sql: &str) -> (Vec<UnifiedRecord>, BorrowedDocumentScanMetrics) {
            let expected = self.run_as(false, sql);
            let _on = BorrowOv::force(true);
            let _ = last_metrics();
            let actual = self.query(sql);
            let m = last_metrics().expect(sql);
            assert_records_eq(&actual, &expected);
            (actual, m)
        }
        fn check_explain(&self, sql: &str, exp: &[(&str, Value)], null_children: bool) {
            let rows = self.query(sql);
            assert_fields(&rows[0], exp);
            if null_children {
                for child in &rows[1..] {
                    for (name, _) in exp {
                        assert_eq!(child.get(name), Some(&VN));
                    }
                }
            }
        }
        fn selective(&self, sql: &str) -> Vec<UnifiedRecord> {
            let (rows, m) = self.parity(sql);
            assert!(m.borrowed_rows > 0);
            rows
        }
        fn timed(
            &self,
            sql: &str,
            borrowed: bool,
        ) -> (
            Vec<UnifiedRecord>,
            f64,
            Option<BorrowedDocumentScanMetrics>,
            u64,
        ) {
            let _ov = BorrowOv::force(borrowed);
            let _ = last_metrics();
            let before = reddb_engine::storage::page_cache::owned_page_clone_hits_total();
            let t0 = Instant::now();
            let res = self.query(sql);
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            let clones = reddb_engine::storage::page_cache::owned_page_clone_hits_total()
                .saturating_sub(before);
            (res, ms, last_metrics(), clones)
        }
        fn probe_bitmap(&self, filter: &Filter, borrowed: bool) -> (DocBitmapScanOutcome, u64) {
            let db = self.rt.db();
            let mgr = db.store().get_collection(self.col).unwrap();
            let mut counters = CountScan::default();
            let out = try_scan_document_collection_with_bitmap(
                &db,
                &mgr,
                self.col,
                self.col,
                filter,
                None,
                usize::MAX,
                true,
                borrowed,
                Some(&mut counters),
                |_| true,
            )
            .unwrap();
            (out, counters.decoded)
        }
    }
    fn expected_equal_any(needle: &Value, array: &Value) -> FilterVerdict {
        match equal_any(needle, array, |a, b| {
            Ok::<_, ()>(runtime_values_equal(a, b))
        })
        .unwrap()
        {
            Some(b) => FilterVerdict::from_bool(b),
            None => FilterVerdict::Unknown,
        }
    }
    #[test]
    fn b159_plain_document_projection_respects_contract_and_body_precedence() {
        let f = DocFixture::new(false, "declared_docs", None);
        let db = f.rt.db();
        db.store().create_collection("untyped_rows").unwrap();
        let body = br#"{"score":42,"profile":{"name":"alice"}}"#.to_vec();
        for table in ["declared_docs", "untyped_rows"] {
            f.write_raw(
                table,
                87,
                StdHashMap::from([("body".into(), vj(&body)), ("score".into(), vi(1))]),
                false,
            );
            let ent = db
                .store()
                .get_collection(table)
                .unwrap()
                .get(EntityId::new(87))
                .unwrap();
            let prep = StoredRows::of(&db, table).read(&ent);
            let rec = runtime_table_record_from_entity_ref(&prep).unwrap();
            if table == "declared_docs" {
                assert_eq!(rec.get("score"), Some(&vi(42)));
                assert!(matches!(rec.get("profile"), Some(Value::Json(_))));
            } else {
                assert!(matches!(prep, std::borrow::Cow::Borrowed(_)));
                assert_eq!(rec.get("score"), Some(&vi(1)));
                assert!(rec.get("profile").is_none());
            }
            assert_eq!(
                ent.data.as_row().unwrap().get_field("body"),
                Some(&vj(&body))
            );
        }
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
            assert_eq!(compact_json_text_eq(raw.as_bytes(), "org", "org_7"), None);
        }
    }
    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn paged_scans_with_a_request_deadline_count_worker_reads_and_observe_cancellation() {
        use crate::runtime::query_budget::{RequestCancellation, Scope};
        use crate::runtime::resource_limits::ResourceLimits;
        use std::sync::atomic::AtomicU64;
        use std::time::Duration;
        let f = DocFixture::paged_forced("catalog_fixture_rows", false);
        let (pad, meta) = (vt("d".repeat(320)), vj(br#"{"org":"team"}"#));
        for i in 1..=1024 {
            let ten = vt(format!("group{}", i % 5));
            f.put(
                i,
                &[
                    ("n", vi(i as i64)),
                    ("tenant", ten),
                    ("meta", meta.clone()),
                    ("padding", pad.clone()),
                ],
            );
        }
        f.checkpoint();
        let req = RequestCancellation::new();
        let _installed = req.install();
        let limits = ResourceLimits {
            max_query_duration: Some(Duration::from_secs(60)),
            ..Default::default()
        };
        let slots = AtomicU64::new(0);
        let _budget = Scope::enter(&limits, &slots).unwrap();
        let sel = "SELECT n FROM catalog_fixture_rows WHERE meta.org = 'team'";
        let agg =
            "SELECT COUNT(*) AS c FROM catalog_fixture_rows WHERE meta.org = 'team' AND n > 12";
        let grp = "SELECT tenant, COUNT(*) AS c FROM catalog_fixture_rows WHERE n > 12 GROUP BY tenant ORDER BY tenant";
        for sql in [sel, agg, grp] {
            let _serial = WorkersOv::force(1);
            let _ = f.query(sql);
            let _ = last_metrics();
            let (expected, ser) = scan_metrics::capture(|| f.query(sql));
            let ser_m = last_metrics().expect(sql);
            assert!(ser_m.leaf_visits >= 8 && ser.logical_page_reads >= ser_m.leaf_visits);
            let _parallel = WorkersOv::force(4);
            let _ = last_metrics();
            let (actual, par) = scan_metrics::capture(|| f.query(sql));
            let m = last_metrics().expect(sql);
            assert_eq!(m.workers_used > 1, sql != grp);
            assert_eq!(ser_m.leaf_visits, m.leaf_visits);
            assert!(par.logical_page_reads >= m.leaf_visits);
            assert_eq!(par.document_scan.unwrap().scanned, 1024);
            assert_records_eq(&actual, &expected);
        }
        let _parallel = WorkersOv::force(4);
        let _ = last_metrics();
        assert_eq!(f.query(&format!("{sel} LIMIT 5")).len(), 5);
        assert_eq!(last_metrics().unwrap().workers_used, 1);
        req.cancel();
        assert!(f
            .rt
            .execute_query(sel)
            .err()
            .unwrap()
            .to_string()
            .contains("query_cancelled"));
    }
    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn paged_ties_and_floating_sums_match_sequential_order_with_an_overlay() {
        let f = DocFixture::paged_forced("catalog_fixture_rows", false);
        let (pad, team, other) = (
            vt("z".repeat(320)),
            vj(br#"{"org":"team"}"#),
            vj(br#"{"org":"other"}"#),
        );
        for i in 1..=1024 {
            let extra = if i == 1 {
                &[("envelope_extra", vb(true))][..]
            } else {
                &[]
            };
            let meta = if i == 1 || i == 1024 {
                team.clone()
            } else {
                other.clone()
            };
            let x = vf(if i == 1024 { 1e16 } else { 0.0 });
            let fields = [
                ("n", vi(i as i64)),
                ("rank_key", vi(1)),
                ("x", x),
                ("meta", meta),
                ("padding", pad.clone()),
            ];
            f.put_extra(i, &fields, extra);
        }
        f.checkpoint();
        f.put2(1025, "x", vf(-1e16), "n", vi(1025));
        f.put2(1026, "x", vf(1.0), "n", vi(1026));
        let tied =
            "SELECT n FROM catalog_fixture_rows WHERE meta.org = 'team' ORDER BY rank_key LIMIT 1";
        let sum = "SELECT SUM(x) AS total FROM catalog_fixture_rows WHERE n > 0";
        for sql in [tied, sum] {
            let _serial = WorkersOv::force(1);
            let expected = f.query(sql);
            assert_eq!(expected.len(), 1);
            let _parallel = WorkersOv::force(4);
            let _ = last_metrics();
            let actual = f.query(sql);
            assert_records_eq(&actual, &expected);
            let m = last_metrics().expect(sql);
            if sql == tied {
                assert!(m.workers_used > 1 && m.fallback_entity_rows > 0);
            } else {
                assert_eq!(m.workers_used, 1);
            }
        }
    }
    #[test]
    fn a_user_kind_does_not_hide_the_document_from_body_predicates() {
        let f = DocFixture::paged("orders");
        f.exec(
            r#"INSERT INTO orders DOCUMENT VALUES ({"n":1,"kind":"purchase","tags":["premium"]})"#,
        );
        for paged in [false, true] {
            if paged {
                f.checkpoint();
            }
            let rows = f.selective(
                "SELECT body.kind AS item_kind FROM orders WHERE 'premium' = ANY(body.tags)",
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("item_kind"), Some(&vt("purchase")));
        }
    }
    #[test]
    fn explicit_body_fields_do_not_pick_up_envelope_values() {
        let f = DocFixture::paged("orders");
        f.exec(r#"INSERT INTO orders DOCUMENT VALUES ({"n":1,"Customer":{"name":"Ana"}})"#);
        for paged in [false, true] {
            if paged {
                f.checkpoint();
            }
            let rows = f.selective("SELECT body.kind AS item_kind, body.collection AS category, body.created_at AS created, body.customer.name AS buyer FROM orders WHERE body.kind IS NULL");
            assert_eq!(rows.len(), 1);
            assert_fields(
                &rows[0],
                &[
                    ("item_kind", VN),
                    ("category", VN),
                    ("created", VN),
                    ("buyer", vt("Ana")),
                ],
            );
        }
    }
    #[test]
    fn document_path_projection_sorts_mixed_rows_without_returning_hidden_fields() {
        let f = DocFixture::paged("orders");
        for json in [
            r#"{"n":1,"rank_key":5,"items":[{"sku":"B"},{"sku":"x"}]}"#,
            r#"{"n":2,"rank_key":1,"items":[{"sku":"A"}]}"#,
            r#"{"n":3,"rank_key":6,"items":[]}"#,
            r#"{"n":4,"rank_key":3,"items":[{"SKU":"D"}]}"#,
            r#"{"n":5,"rank_key":2,"items":[{"sku":null}]}"#,
            r#"{"n":6,"rank_key":4,"items":[{"sku":"A"}]}"#,
        ] {
            f.exec(&format!("INSERT INTO orders DOCUMENT VALUES ({json})"));
        }
        for paged in [false, true] {
            if paged {
                f.checkpoint();
            }
            let rows = f.selective("SELECT body.n AS rank_key, items[0].sku AS code FROM orders WHERE body.n > 0 ORDER BY body.rank_key");
            let exp = [
                (2, Some("A")),
                (5, None),
                (4, Some("D")),
                (6, Some("A")),
                (1, Some("B")),
                (3, None),
            ];
            assert_eq!(rows.len(), 6);
            for (row, (id, code)) in rows.iter().zip(exp) {
                assert_eq!(row.field_count(), 2);
                assert_eq!(row.get("rank_key"), Some(&vi(id)));
                assert_eq!(row.get("code"), Some(&code.map(vt).unwrap_or(VN)));
            }
            let lim = f.selective("SELECT body.n AS order_no, items[0].sku AS code FROM orders WHERE body.n > 0 ORDER BY code ASC NULLS LAST, order_no DESC LIMIT 2");
            assert_eq!(lim.len(), 2);
            assert_eq!(lim[0].get("order_no"), Some(&vi(6)));
            assert_eq!(lim[1].get("order_no"), Some(&vi(2)));
        }
    }
    #[test]
    fn filtered_document_aliases_sort_by_the_resolved_source_before_paging() {
        let f = DocFixture::paged("orders");
        for (n, sc, owner) in [(3, 10, "M"), (2, 20, "M"), (4, 40, "R"), (1, 30, "M")] {
            f.exec(&format!(r#"INSERT INTO orders DOCUMENT VALUES ({{"n":{n},"sort_code":{sc},"owner":{{"name":"{owner}"}},"items":[{{"sku":"A{n}"}}]}})"#));
        }
        for paged in [false, true] {
            if paged {
                f.checkpoint();
            }
            for (order, expected) in [
                ("sort_code", vec![1, 2, 3]),
                ("body.sort_code", vec![3, 2, 1]),
                ("sort_code DESC LIMIT 2", vec![3, 2]),
                ("sort_code LIMIT 1 OFFSET 1", vec![2]),
            ] {
                let sql = format!("SELECT body.n AS sort_code FROM orders WHERE body.owner.name = 'M' ORDER BY {order}");
                let rows = f.selective(&sql);
                assert_eq!(rows.len(), expected.len());
                for (row, val) in rows.iter().zip(expected) {
                    assert_eq!(row.get("sort_code"), Some(&vi(val)));
                }
            }
            for (sql, sku) in [
                ("SELECT JSON_EXTRACT_TEXT(body, '$.items[0].sku') AS sku FROM orders WHERE body.n = 1", "A1"),
                ("SELECT body.n AS sort_code, JSON_EXTRACT_TEXT(body, '$.items[0].sku') AS sku FROM orders WHERE body.owner.name = 'M' ORDER BY sort_code DESC LIMIT 1", "A3"),
            ] {
                let rows = f.selective(sql);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get("sku"), Some(&vt(sku)));
            }
        }
    }
    #[test]
    fn explain_analyze_document_counts_are_scoped_to_the_completed_scan() {
        let f = DocFixture::paged("catalog_fixture_rows");
        for (i, org) in ["acme", "other", "other"].iter().enumerate() {
            f.put2(
                i as u64 + 1,
                "doc_id",
                vi(i as i64),
                "profile",
                vj(format!(r#"{{"org":"{org}"}}"#)),
            );
        }
        f.checkpoint();
        let select = "EXPLAIN ANALYZE SELECT doc_id FROM catalog_fixture_rows WHERE profile.org = 'acme' ORDER BY doc_id";
        {
            let _on = BorrowOv::force(true);
            for (sql, mat, full, rej) in [
                (select, 1, 0, 2),
                ("EXPLAIN ANALYZE SELECT JSON_EXTRACT_TEXT(body, '$.profile.org') AS org FROM catalog_fixture_rows WHERE profile.org = 'acme'", 1, 1, 2),
                ("EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE profile.org = 'acme'", 0, 0, 2),
                ("EXPLAIN ANALYZE SELECT doc_id FROM catalog_fixture_rows WHERE profile.org = 'missing'", 0, 0, 3),
            ] {
                f.check_explain(
                    sql,
                    &[
                        ("borrowed_document_scan", vb(true)),
                        ("documents_scanned", vu(3)),
                        ("documents_materialized", vu(mat)),
                        ("documents_fully_decoded", vu(full)),
                        ("documents_rejected_before_materialization", vu(rej)),
                    ],
                    true,
                );
            }
        }
        let off = f.run_as(false, select);
        assert_fields(
            &off[0],
            &[
                ("borrowed_document_scan", vb(false)),
                ("documents_scanned", vu(3)),
                ("documents_fully_decoded", VN),
            ],
        );
        f.exec("CREATE TABLE ordinary_rows (n INT)");
        assert!(f.query("EXPLAIN ANALYZE SELECT n FROM ordinary_rows")[0]
            .get("documents_scanned")
            .is_none());
    }
    #[test]
    fn explain_analyze_document_count_examines_matches_and_rejections() {
        let f = DocFixture::resident_forced("catalog_fixture_rows");
        for (id, tag) in [(1, "premium"), (2, "basic")] {
            f.put1(id, "tags", va(vec![vt(tag)]));
            f.check_explain(
                "EXPLAIN ANALYZE SELECT COUNT(*) FROM catalog_fixture_rows WHERE 'premium' = ANY(body.tags)",
                &[("rows_examined", vu(id)), ("documents_scanned", vu(id)), ("rows_matched", vu(1)), ("resident_rows", VN), ("decoded_rows", VN)],
                false,
            );
        }
    }
    #[test]
    fn explain_analyze_document_entity_fallback_counts_each_row_once() {
        let f = DocFixture::resident_forced("catalog_fixture_rows");
        f.put_extra(
            1,
            &[("score", vi(2))],
            &[("score", vi(1)), ("other", vi(5))],
        );
        for (count, borrowed) in [(1, false), (2, true)] {
            if borrowed {
                f.put1(2, "score", vi(3));
            }
            f.check_explain(
                "EXPLAIN ANALYZE SELECT score FROM catalog_fixture_rows WHERE body.score > 0",
                &[
                    ("borrowed_document_scan", vb(borrowed)),
                    ("documents_scanned", vu(count)),
                    ("documents_materialized", vu(count)),
                    ("documents_fully_decoded", VN),
                ],
                false,
            );
        }
    }
    #[test]
    fn explain_analyze_document_metrics_respect_row_level_security() {
        let f = DocFixture::new(false, "private_docs", None);
        f.exec("ALTER COLLECTION private_docs ENABLE ROW LEVEL SECURITY");
        let nulls = [
            ("borrowed_document_scan", VN),
            ("documents_scanned", VN),
            ("documents_materialized", VN),
            ("documents_fully_decoded", VN),
            ("documents_rejected_before_materialization", VN),
        ];
        for sql in [
            "EXPLAIN ANALYZE SELECT * FROM private_docs",
            "EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM private_docs",
        ] {
            f.check_explain(sql, &nulls, false);
        }
    }
    #[test]
    fn b147c_nested_sql_matches_canonical_select_and_count() {
        let f = DocFixture::paged("catalog_fixture_rows");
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
            f.put2(i as u64 + 1, "doc_id", vi(i as i64), "profile", vj(raw));
        }
        f.checkpoint();
        for sql in [
            "SELECT doc_id FROM catalog_fixture_rows WHERE profile.org = 'org_7' ORDER BY doc_id",
            "SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE profile.org = 'org_7'",
        ] {
            assert_eq!(f.parity(sql).1.borrowed_rows, 10);
        }
    }
    #[test]
    fn b725_a_range_of_large_numbers_does_not_decode_the_undecided_documents() {
        let f = DocFixture::paged_forced("catalog_fixture_rows", true);
        for i in 0..1000i64 {
            f.put2(i as u64 + 1, "score", vi(i), "name", vt(format!("n{i}")));
        }
        f.checkpoint();
        let probe = |low: i64, borrowed: bool| {
            let flt = Filter::And(
                Box::new(cmp_score(CompareOp::Ge, low)),
                Box::new(cmp_score(CompareOp::Lt, low + 10)),
            );
            f.probe_bitmap(&flt, borrowed)
        };
        for _ in 0..2 {
            probe(13, true);
        }
        assert_eq!(probe(13, true), (DocBitmapScanOutcome::Handled, 10));
        assert_eq!(
            probe(300, true),
            (DocBitmapScanOutcome::FallbackToRowScan, 0)
        );
        assert_eq!(probe(300, false), (DocBitmapScanOutcome::Handled, 744));
        f.upsert(8, &[("score", vi(305)), ("name", vt("n7"))]);
        let by_name = |sql: &str| {
            let mut rows = f.query(sql);
            rows.sort_by_key(|row| format!("{:?}", row.get("name")));
            rows
        };
        for (cond, n_rows, borrowed) in [
            ("score >= 13 AND score < 23", 10, false),
            ("score >= 250 AND score < 260", 10, true),
            ("score >= 300 AND score < 310", 11, true),
            ("score > 990 AND score <= 2000", 9, true),
            ("score = 3 OR score = 700", 2, true),
            ("NOT (score < 300 OR score >= 310)", 11, true),
        ] {
            let sql = format!("SELECT name, score FROM catalog_fixture_rows WHERE {cond}");
            let count = format!("SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE {cond}");
            let (exp, exp_c) = {
                let (_off, _bmp) = (BorrowOv::force(false), BmpOv::force(false));
                (by_name(&sql), f.query(&count))
            };
            assert_eq!(exp.len(), n_rows);
            for _ in 0..3 {
                assert_records_eq(&by_name(&sql), &exp);
            }
            let _ = last_metrics();
            assert_records_eq(&by_name(&sql), &exp);
            assert_eq!(last_metrics().is_some(), borrowed);
            assert_records_eq(&f.query(&count), &exp_c);
        }
    }
    #[test]
    fn b147a_wide_scores_prune_decodes_and_unknown_scores_use_borrowed_scan() {
        let f = DocFixture::paged_forced("catalog_fixture_rows", true);
        for i in 0..1000i64 {
            f.put2(
                i as u64 + 1,
                "score",
                vi(i),
                "other",
                if i < 600 { vf(7.5) } else { vi(42) },
            );
        }
        f.checkpoint();
        let filter = cmp_score(CompareOp::Lt, 10);
        for _ in 0..2 {
            f.probe_bitmap(&filter, true);
        }
        assert_eq!(
            f.probe_bitmap(&filter, true),
            (DocBitmapScanOutcome::Handled, 10)
        );
        let sql = "SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE other < 10";
        let expected = f.run_off_both(sql);
        for _ in 0..4 {
            f.query(sql);
        }
        let _ = last_metrics();
        assert_records_eq(&f.query(sql), &expected);
        assert_eq!(last_metrics().unwrap().borrowed_rows, 1000);
    }
    #[test]
    fn duplicate_keys_preserve_last_wins_precedence_for_filter_and_aggregate() {
        let f = DocFixture::paged("dup_docs");
        f.put3(1, "score", vi(10), "tenant", vt("east"), "score", vi(90));
        f.put3(2, "score", vi(90), "tenant", vt("east"), "score", vi(10));
        f.put2(3, "score", vi(60), "tenant", vt("west"));
        f.checkpoint();
        let canonical = f.run_as(false, "SELECT * FROM dup_docs ORDER BY rid");
        assert_eq!(canonical.len(), 3);
        for (r, s) in canonical.iter().zip([90, 10, 60]) {
            assert_eq!(r.get("score"), Some(&vi(s)));
        }
        let exp_filt: Vec<_> = canonical
            .iter()
            .filter(|r| matches!(r.get("score"), Some(Value::Integer(s)) if *s >= 50))
            .collect();
        let (sel, ms, agg, ma) = {
            let _on = BorrowOv::force(true);
            let _ = last_metrics();
            let s =
                f.query("SELECT rid, score, tenant FROM dup_docs WHERE score >= 50 ORDER BY rid");
            let ms = last_metrics().unwrap();
            let a = f.query("SELECT tenant, COUNT(*) AS cnt, SUM(score) AS total FROM dup_docs WHERE score >= 50 GROUP BY tenant ORDER BY tenant");
            let ma = last_metrics().unwrap();
            (s, ms, a, ma)
        };
        assert_eq!((sel.len(), sel.len(), agg.len()), (2, exp_filt.len(), 2));
        for (a, e) in sel.iter().zip(exp_filt) {
            for col in ["rid", "score", "tenant"] {
                assert_eq!(a.get(col), e.get(col));
            }
        }
        for (r, (rid, s)) in sel.iter().zip([(1, 90), (3, 60)]) {
            assert_fields(r, &[("rid", vu(rid)), ("score", vi(s))]);
        }
        for (r, (t, c, tot)) in agg.iter().zip([("east", 1, 90), ("west", 1, 60)]) {
            assert_fields(r, &[("tenant", vt(t)), ("cnt", vi(c)), ("total", vi(tot))]);
        }
        for m in [ms, ma] {
            assert_eq!((m.borrowed_rows, m.owned_hot_page_clones), (3, 0));
        }
    }
    #[test]
    fn body_vs_envelope_field_collision_falls_back_cleanly_with_exact_precedence() {
        let f = DocFixture::paged("collide_docs");
        f.put2(1, "score", vi(80), "tenant", vt("t1"));
        f.put_extra(
            2,
            &[("score", vi(90)), ("tenant", vt("t1"))],
            &[("score", vi(10)), ("env_only", vi(7))],
        );
        f.checkpoint();
        let (sel, _) = f
            .parity("SELECT rid, score, env_only FROM collide_docs WHERE score >= 50 ORDER BY rid");
        let (_, m) = f.parity("SELECT tenant, COUNT(*) AS cnt, SUM(score) AS total FROM collide_docs WHERE score >= 50 GROUP BY tenant");
        assert_eq!(sel.len(), 2);
        assert_fields(&sel[1], &[("score", vi(90)), ("env_only", vi(7))]);
        assert_eq!((m.borrowed_rows, m.fallback_entity_rows), (1, 1));
    }
    #[test]
    fn dictionary_encoded_bodies_work_end_to_end_and_preserve_last_wins() {
        let mut dict = KeyDictionary::new();
        let mut dict_body = Vec::new();
        let entries = [
            ("score", &vi(15)),
            ("tenant", &vt("eu")),
            ("rare_tag", &vt("first")),
            ("score", &vi(85)),
            ("rare_tag", &vt("second")),
        ];
        document_body_codec::encode_with_dictionary(
            &entries,
            &mut dict,
            |k| matches!(k, "score" | "tenant"),
            &mut dict_body,
        )
        .unwrap();
        let mut off = [None; 3];
        document_body_codec::resolve_field_offsets_last_wins(
            &dict_body,
            Some(&dict),
            &["score", "tenant", "rare_tag"],
            &mut off,
        )
        .unwrap();
        assert_eq!(
            decode_borrowed_value_at_offset(&dict_body, off[0].unwrap()),
            Ok(BorrowedDocValue::Integer(85))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&dict_body, off[1].unwrap()),
            Ok(BorrowedDocValue::Text("eu"))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&dict_body, off[2].unwrap()),
            Ok(BorrowedDocValue::Text("second"))
        );
        let f = DocFixture::paged("dict_docs");
        f.write_raw(
            "dict_docs",
            1,
            StdHashMap::from([("body".into(), vj(&dict_body))]),
            false,
        );
        f.checkpoint();
        let sql = "SELECT COUNT(*) AS n FROM dict_docs WHERE score >= 50";
        assert_records_eq(&f.run_as(true, sql), &f.run_as(false, sql));
    }
    #[test]
    fn nested_dotted_paths_mixed_numerics_and_overlay_match_stock_with_zero_page_clones() {
        if crate::runtime::ran_page_counter_test_in_child() {
            return;
        }
        let f = DocFixture::paged("nested_docs");
        let pad = vt("p".repeat(120));
        for i in 1u64..=300 {
            let score = if i % 4 == 0 {
                vu((i % 200) + 1)
            } else if i % 11 == 0 {
                VN
            } else {
                vi((i % 200) as i64)
            };
            let bal = if i % 7 == 0 {
                vu(i * 10)
            } else if i % 13 == 0 {
                VN
            } else {
                vi((i as i64) * 10 - 500)
            };
            let doc = [
                ("score", score),
                ("risk", vi((i % 250) as i64)),
                ("tenant", vt(format!("t_{}", i % 8))),
                ("balance", bal),
                ("meta", org_tier(i % 6, i % 5)),
                ("pad", pad.clone()),
            ];
            f.put(i, &doc);
        }
        f.checkpoint();
        for (id, s, r, t, b, tier, upd) in [
            (5, 111, 10, "t_0", 9999, 4, true),
            (301, 120, 20, "t_1", 500, 3, false),
        ] {
            let doc = [
                ("score", vi(s)),
                ("risk", vi(r)),
                ("tenant", vt(t)),
                ("balance", vi(b)),
                ("meta", org_tier(1, tier)),
            ];
            f.put_in("nested_docs", id, &doc, &[], upd);
        }
        for sql in [
            "SELECT rid, tenant, score, meta.org FROM nested_docs WHERE meta.org = 'org_1' AND meta.tier >= 2 ORDER BY rid",
            "SELECT rid, score FROM nested_docs WHERE score >= 22 AND score < 162 AND risk < 191 ORDER BY rid LIMIT 25",
            "SELECT tenant, COUNT(*) AS cnt, COUNT(balance) AS nn, SUM(balance) AS total FROM nested_docs WHERE score >= 22 AND score < 162 AND risk < 191 GROUP BY tenant ORDER BY tenant",
            "SELECT meta.org, COUNT(*) AS cnt, SUM(balance) AS total FROM nested_docs WHERE meta.tier >= 1 GROUP BY meta.org ORDER BY meta.org",
            "SELECT COUNT(*) AS cnt FROM nested_docs WHERE body.meta.org = 'org_1'",
        ] {
            let (_, m) = f.parity(sql);
            assert_eq!((m.owned_hot_page_clones, m.fallback_entity_rows), (0, 0));
            assert!(m.leaf_visits > 0 && m.borrowed_rows > 0);
        }
    }
    #[test]
    fn rls_policy_forces_ordinary_full_record_handling() {
        let f = DocFixture::paged("rls_docs");
        for i in 1u64..=40 {
            let owner = if i % 2 == 0 { "alice" } else { "bob" };
            f.exec(&format!(
                r#"INSERT INTO rls_docs DOCUMENT VALUES ({{"owner":"{owner}","score":{i}}})"#
            ));
        }
        f.checkpoint();
        f.exec("ALTER COLLECTION rls_docs ENABLE ROW LEVEL SECURITY");
        f.exec("CREATE POLICY alice_only ON rls_docs FOR SELECT USING (owner = 'alice')");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").unwrap();
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .unwrap();
        f.rt.set_auth_store(auth);
        let (_auth_guard, _on) = (AuthResetGuard, BorrowOv::force(true));
        let _ = last_metrics();
        set_anonymous_request(false);
        set_current_auth_identity("analyst".into(), Role::Read);
        let rows = f.query("SELECT owner, COUNT(*) AS cnt FROM rls_docs GROUP BY owner");
        clear_current_auth_identity();
        assert!(last_metrics().is_none());
        assert_eq!(rows.len(), 1);
        assert_fields(&rows[0], &[("owner", vt("alice")), ("cnt", vi(20))]);
    }
    #[test]
    fn masked_with_policy_forces_ordinary_full_record_handling() {
        let f = DocFixture::paged("masked_docs");
        for i in 1u64..=20 {
            let email = vt(format!("user{i}@secret.io"));
            f.put_extra(
                i,
                &[("score", vi(i as i64))],
                &[("email", email), ("score", vi(i as i64))],
            );
        }
        f.checkpoint();
        let mut contract = f.rt.db().collection_contract("masked_docs").unwrap();
        contract
            .declared_columns
            .push(reddb_engine::catalog::DeclaredColumnContract {
                name: "email".into(),
                data_type: "TEXT".into(),
                masking: Some(reddb_types::catalog::ColumnMaskingFunction::Email),
                ..Default::default()
            });
        f.rt.db()
            .save_collection_contract(contract.clone())
            .unwrap();
        f.rt.sync_table_masking_from_contract(&contract);
        let (_auth_guard, _on) = (AuthResetGuard, BorrowOv::force(true));
        let _ = last_metrics();
        clear_current_auth_identity();
        set_anonymous_request(true);
        let rows = f.query("SELECT email FROM masked_docs WHERE score <= 5 ORDER BY score");
        set_anonymous_request(false);
        assert!(last_metrics().is_none());
        assert_eq!(rows.len(), 5);
        for row in &rows {
            let Value::Text(email) = row.get("email").unwrap() else {
                panic!("{row:?}");
            };
            assert!(email.contains("***") && !email.starts_with("user"));
        }
    }
    #[test]
    fn morsel_parallel_paged_document_scan_eliminates_page_clones_and_matches_stock() {
        if crate::runtime::ran_page_counter_test_in_child() {
            return;
        }
        let f = DocFixture::paged("wide_docs");
        const ROWS: u64 = 2_400;
        let (pa, pb, pc) = (vt("a".repeat(28)), vt("b".repeat(28)), vt("c".repeat(28)));
        for i in 1..=ROWS {
            let doc = [
                ("score", vi(((i * 37) % 240) as i64)),
                ("risk", vi(((i * 53) % 250) as i64)),
                ("tenant", vt(format!("t_{}", i % 8))),
                ("balance", vi(((i * 19) % 10_000) as i64 - 2_000)),
                ("meta", org_tier(i % 16, i % 5)),
                ("f01", pa.clone()),
                ("f02", pb.clone()),
                ("f03", pc.clone()),
                ("f04", vi((i % 97) as i64)),
                ("f05", vi((i % 89) as i64)),
                ("f06", vb(i % 2 == 0)),
                ("f07", vf((i as f64) * 0.25)),
            ];
            f.put(i, &doc);
        }
        f.checkpoint();
        let sql_group = "SELECT tenant, COUNT(*) AS cnt, COUNT(balance) AS nn, SUM(balance) AS total FROM wide_docs WHERE score >= 22 AND score < 162 AND risk < 191 GROUP BY tenant ORDER BY tenant";
        let sql_nested =
            "SELECT rid, id, tenant, score FROM wide_docs WHERE meta.org = 'org_3' ORDER BY rid";
        let _ = f.query(sql_group);
        let (stock_g, stock_g_ms, _, stock_g_clones) = f.timed(sql_group, false);
        let (stock_n, stock_n_ms, _, stock_n_clones) = f.timed(sql_nested, false);
        let (fast_g, fast_g_ms, mg, _) = f.timed(sql_group, true);
        let (fast_n, fast_n_ms, mn, _) = f.timed(sql_nested, true);
        let (mg, mn) = (mg.unwrap(), mn.unwrap());
        assert_records_eq(&fast_g, &stock_g);
        assert_records_eq(&fast_n, &stock_n);
        assert_eq!(
            (
                mg.borrowed_rows,
                mg.owned_hot_page_clones,
                mg.fallback_entity_rows
            ),
            (ROWS, 0, 0)
        );
        assert!(mg.leaf_visits >= 10 && stock_g_clones > 0);
        assert_eq!((mn.borrowed_rows, mn.owned_hot_page_clones), (ROWS, 0));
        let (worker_sums, pm) = f
            .mgr()
            .try_scan_borrowed_documents_parallel(
                None,
                usize::MAX,
                4,
                2,
                || (0u64, 0i128),
                |acc, _, item| {
                    if let BorrowedDocumentScanItem::Borrowed(doc) = item {
                        let mut off = [None; 3];
                        resolve_field_offsets_last_wins(
                            doc.body,
                            None,
                            &["score", "risk", "balance"],
                            &mut off,
                        )
                        .unwrap();
                        let int_at = |k: usize| match decode_borrowed_value_at_offset(
                            doc.body,
                            off[k].unwrap(),
                        )
                        .unwrap()
                        {
                            BorrowedDocValue::Integer(n) => n,
                            _ => unreachable!(),
                        };
                        if (22..162).contains(&int_at(0)) && int_at(1) < 191 {
                            acc.0 += 1;
                            acc.1 += i128::from(int_at(2));
                        }
                    }
                    true
                },
            )
            .unwrap();
        let par_rows: u64 = worker_sums.iter().map(|x| x.0).sum();
        let par_sum: i128 = worker_sums.iter().map(|x| x.1).sum();
        let sql_rows: u64 = fast_g
            .iter()
            .map(|r| match r.get("cnt") {
                Some(Value::Integer(n)) => *n as u64,
                Some(Value::UnsignedInteger(n)) => *n,
                _ => 0,
            })
            .sum();
        let sql_sum: i128 = fast_g
            .iter()
            .map(|r| match r.get("total") {
                Some(Value::Integer(n)) => i128::from(*n),
                Some(Value::Float(v)) => *v as i128,
                _ => 0,
            })
            .sum();
        assert_eq!((par_rows, par_sum), (sql_rows, sql_sum));
        assert!(pm.workers_used >= 2);
        assert_eq!((pm.owned_hot_page_clones, pm.borrowed_rows), (0, ROWS));
        eprintln!(
            "[B-42 microbench {ROWS} wide docs, {} leaves] GROUP BY: stock={stock_g_ms:.2}ms (clones={stock_g_clones}) vs borrowed={fast_g_ms:.2}ms (clones={}, workers={}, speedup={:.2}x) | NESTED meta.org: stock={stock_n_ms:.2}ms (clones={stock_n_clones}) vs borrowed={fast_n_ms:.2}ms (clones={}, workers={}, speedup={:.2}x) | 4-worker parallel morsels: workers={}, clones={}",
            mg.leaf_visits, mg.owned_hot_page_clones, mg.workers_used, stock_g_ms / fast_g_ms.max(0.001),
            mn.owned_hot_page_clones, mn.workers_used, stock_n_ms / fast_n_ms.max(0.001), pm.workers_used, pm.owned_hot_page_clones,
        );
    }
    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn document_scans_use_spare_workers_and_match_saturated_serial_scans() {
        use crate::transport::execution_admission::ExecutionPermit;
        let f = DocFixture::resident_forced("scan_budget_docs");
        let _workers = WorkersOv::force(4);
        let gate = f.rt.execution_admission();
        gate.set_analytics_max_concurrency(2).unwrap();
        let mut parent = gate.try_acquire_classified(false).unwrap();
        let query = "SELECT n FROM scan_budget_docs WHERE n >= 257 ORDER BY n";
        for segment in 0..3 {
            for i in 1..=1024 {
                let id = 1024 * segment + i;
                f.put(id, &[("n", vi(id as i64))]);
            }
            let busy = gate.try_acquire_classified(false).unwrap();
            let expected = ExecutionPermit::with_scan_caller(Some(&mut parent), || f.query(query));
            assert_eq!(last_metrics().unwrap().workers_used, 1);
            assert_eq!(expected.len(), (segment as usize + 1) * 1024 - 256);
            drop(busy);
            let before = gate.metrics_snapshot();
            let direct = f.query(query);
            assert_eq!(last_metrics().unwrap().workers_used, 1);
            assert_records_eq(&direct, &expected);
            let actual = ExecutionPermit::with_scan_caller(Some(&mut parent), || f.query(query));
            let workers = last_metrics().unwrap().workers_used;
            if segment == 0 {
                assert_eq!(workers, 2);
            } else {
                assert!((1..=2).contains(&workers));
            }
            assert_records_eq(&actual, &expected);
            assert_eq!(gate.active(), 1);
            assert_eq!(gate.metrics_snapshot(), before);
            f.mgr().force_seal().unwrap();
        }
        drop(parent);
        assert_eq!(gate.active(), 0);
    }
    #[test]
    fn b42b_resident_document_parity_filters_aggregates_nested_mvcc_and_fallbacks() {
        let f = DocFixture::resident("res_docs");
        let put_res = |i: u64, score: Value, amt: Value, tier: u64, extra: &[(&str, Value)]| {
            let doc = [
                ("doc_id", vi(i as i64)),
                ("region", vt(format!("reg_{}", i % 6))),
                ("score", score),
                ("amount", amt),
                ("profile", org_tier(i % 8, tier)),
            ];
            f.put_extra(i, &doc, extra);
        };
        for i in 1u64..=320 {
            let score = if i % 13 == 0 {
                VN
            } else if i % 5 == 0 {
                vu((i * 17) % 100)
            } else {
                vi(((i * 17) % 100) as i64)
            };
            let amt = if i % 11 == 0 {
                VN
            } else {
                vi(((i * 29) % 5_000) as i64 - 500)
            };
            let extra: Vec<(&str, Value)> = match i {
                19 => vec![("score", vi(1)), ("env_tag", vt("envelope"))],
                23 => vec![(MODERATION_STATUS_FIELD, vt(MODERATION_STATUS_PENDING))],
                29 => vec![(MODERATION_STATUS_FIELD, vt(MODERATION_STATUS_REJECTED))],
                31 => vec![(MODERATION_STATUS_FIELD, vt(""))],
                _ => vec![],
            };
            put_res(i, score, amt, i % 5, &extra);
        }
        let mgr = f.mgr();
        assert!(!mgr.has_backing());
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
        for w in [1usize, 4usize] {
            let _w = WorkersOv::force(w);
            for sql in queries {
                let (_, m) = f.parity(sql);
                assert_eq!((m.owned_hot_page_clones, m.fallback_entity_rows), (0, 2));
                assert!(m.borrowed_rows > 0);
            }
        }
        {
            let (_on, _w) = (BorrowOv::force(true), WorkersOv::force(2));
            let before = f.query("SELECT COUNT(*) AS cnt FROM res_docs");
            f.exec("BEGIN");
            f.exec(r#"INSERT INTO res_docs DOCUMENT VALUES ({"doc_id":999,"region":"reg_0","score":99,"amount":100})"#);
            assert_ne!(
                f.query("SELECT COUNT(*) AS cnt FROM res_docs")[0].get("cnt"),
                before[0].get("cnt")
            );
            f.exec("ROLLBACK");
            assert_eq!(
                f.query("SELECT COUNT(*) AS cnt FROM res_docs")[0].get("cnt"),
                before[0].get("cnt")
            );
        }
        for (range, amt, tier) in [(321u64..=420, 100i64, 3), (421u64..=460, 200i64, 4)] {
            mgr.force_seal().unwrap();
            for i in range {
                put_res(i, vi((i % 100) as i64), vi(amt), tier, &[]);
            }
        }
        assert!(mgr.segment_ids().len() >= 3);
        {
            let _w = WorkersOv::force(4);
            for sql in [
                "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM res_docs GROUP BY region ORDER BY region",
                "SELECT doc_id, score FROM res_docs WHERE score < 15 ORDER BY doc_id",
                "SELECT profile.org, COUNT(*) AS cnt FROM res_docs WHERE profile.tier >= 3 GROUP BY profile.org ORDER BY profile.org",
            ] {
                let (_, m) = f.parity(sql);
                assert!(m.borrowed_rows >= 450 && m.owned_hot_page_clones == 0);
            }
        }
        f.exec("CREATE DOCUMENT dup_res_docs");
        f.put_in(
            "dup_res_docs",
            1,
            &[("doc_id", vi(1)), ("score", vi(5)), ("score", vi(88))],
            &[],
            false,
        );
        {
            let (_on, _w) = (BorrowOv::force(true), WorkersOv::force(2));
            assert_eq!(
                f.query("SELECT * FROM dup_res_docs")[0].get("score"),
                Some(&vi(88))
            );
            assert_eq!(
                f.query("SELECT COUNT(*) AS cnt FROM dup_res_docs WHERE score < 10")[0].get("cnt"),
                Some(&vi(0))
            );
            let gt50 = f.query("SELECT doc_id, score FROM dup_res_docs WHERE score > 50");
            assert_eq!((gt50.len(), gt50[0].get("score")), (1, Some(&vi(88))));
        }
        f.exec("CREATE DOCUMENT secret_res_docs");
        f.put_in(
            "secret_res_docs",
            1,
            &[
                ("score", vi(42)),
                ("token", Value::Secret(b"top-secret".to_vec())),
            ],
            &[],
            false,
        );
        {
            let _on = BorrowOv::force(true);
            let _ = last_metrics();
            let _ =
                f.rt.execute_query("SELECT token FROM secret_res_docs WHERE score = 42");
            assert!(last_metrics().is_none());
        }
    }
    #[test]
    fn b42c_contractless_replica_resident_document_uses_borrowed_scan_safely() {
        let f = DocFixture::new(false, "", Some((false, None)));
        let store = f.rt.db().store();
        let _ = store.get_or_create_collection("replica_docs");
        assert!(f.rt.db().collection_contract("replica_docs").is_none());
        for i in 1u64..=120 {
            let doc = [
                ("doc_id", vi(i as i64)),
                ("region", vt(format!("r_{}", i % 4))),
                ("score", vi((i % 50) as i64)),
                ("profile", vj(format!(r#"{{"org":"o_{}"}}"#, i % 5))),
            ];
            f.put_in("replica_docs", i, &doc, &[], false);
        }
        for sql in [
            "SELECT COUNT(*) AS cnt FROM replica_docs WHERE score < 10",
            "SELECT doc_id, region, score FROM replica_docs WHERE score < 10 ORDER BY doc_id",
            "SELECT region, COUNT(*) AS cnt, SUM(score) AS total FROM replica_docs GROUP BY region ORDER BY region",
            "SELECT doc_id, profile.org FROM replica_docs WHERE profile.org = 'o_2' ORDER BY doc_id",
            "SELECT doc_id, score FROM replica_docs ORDER BY doc_id LIMIT 15",
        ] {
            let (_, m) = f.parity(sql);
            assert_eq!((m.borrowed_rows, m.fallback_entity_rows), (120, 0));
        }
        let _ = store.get_or_create_collection("replica_tbl");
        for i in 1u64..=40 {
            let m = StdHashMap::from([
                ("id".into(), vi(i as i64)),
                ("val".into(), vi((i * 10) as i64)),
            ]);
            f.write_raw("replica_tbl", i, m, false);
        }
        let _on = BorrowOv::force(true);
        let _ = last_metrics();
        assert_eq!(
            f.query("SELECT id, val FROM replica_tbl WHERE id <= 5 ORDER BY id")
                .len(),
            5
        );
        assert!(last_metrics().is_none());
    }
    #[test]
    fn b42b_resident_morsel_parallel_scaling_and_speedup_24500_docs() {
        let f = DocFixture::resident("scale_docs");
        const ROWS: u64 = 24_500;
        let (pa, pb, pc) = (vt("a".repeat(32)), vt("b".repeat(32)), vt("c".repeat(32)));
        for i in 1..=ROWS {
            let doc = [
                ("doc_id", vi(i as i64)),
                ("score", vi(((i * 37) % 100) as i64)),
                ("region", vt(format!("reg_{}", i % 8))),
                ("amount", vi(((i * 19) % 10_000) as i64 - 2_000)),
                ("profile", org_tier(i % 16, i % 5)),
                ("f01", pa.clone()),
                ("f02", pb.clone()),
                ("f03", pc.clone()),
                ("f04", vi((i % 97) as i64)),
                ("f05", vb(i % 2 == 0)),
            ];
            f.put(i, &doc);
        }
        let mgr = f.mgr();
        assert!(!mgr.has_backing() && mgr.segment_ids().len() == 1);
        let sql_group = "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM scale_docs GROUP BY region ORDER BY region";
        let sql_count = "SELECT COUNT(*) AS cnt FROM scale_docs WHERE score < 10";
        let sql_nested = "SELECT doc_id, region, score, profile.org FROM scale_docs WHERE profile.org = 'org_3' ORDER BY doc_id";
        let (stock_g, stock_g_ms, _, _) = f.timed(sql_group, false);
        let (stock_c, stock_c_ms, _, _) = f.timed(sql_count, false);
        let (stock_n, stock_n_ms, _, _) = f.timed(sql_nested, false);
        let bench_3 =
            |sql: &str, expected: &[UnifiedRecord], workers: usize, strict: bool| -> f64 {
                let (mut runs, mut res, mut m) = (
                    Vec::with_capacity(3),
                    Vec::new(),
                    BorrowedDocumentScanMetrics::default(),
                );
                for _ in 0..3 {
                    let (r, ms, metrics, _) = f.timed(sql, true);
                    (res, m) = (r, metrics.unwrap());
                    runs.push(ms);
                }
                runs.sort_by(|a, b| a.total_cmp(b));
                assert_records_eq(&res, expected);
                assert_eq!((m.borrowed_rows, m.workers_used), (ROWS, workers));
                if strict {
                    assert_eq!((m.fallback_entity_rows, m.owned_hot_page_clones), (0, 0));
                }
                runs[1]
            };
        let (mut gt, mut ct, mut nt) = (Vec::new(), Vec::new(), Vec::new());
        for w in [1usize, 2, 4, 8] {
            let (_on, _w) = (BorrowOv::force(true), WorkersOv::force(w));
            let _ = f.query(sql_group);
            gt.push(bench_3(sql_group, &stock_g, w, true));
            ct.push(bench_3(sql_count, &stock_c, w, false));
            nt.push(bench_3(sql_nested, &stock_n, w, false));
        }
        {
            use crate::utils::hardware_governor::{
                HardwareGreedMode, HostPressureSample, PsiMetric,
            };
            let (_on, _w) = (BorrowOv::force(true), WorkersOv::force(0));
            let sample = HostPressureSample {
                memory_psi: Some(PsiMetric {
                    full_avg10: 50.0,
                    ..Default::default()
                }),
                ..Default::default()
            };
            f.rt.hardware_governor().evaluate_sample(sample, 0.95, 2.0);
            assert_eq!(f.rt.hardware_governor().mode(), HardwareGreedMode::Yielding);
            let _ = last_metrics();
            let _ = f.query(sql_group);
            assert_eq!(last_metrics().unwrap().workers_used, 1);
        }
        eprintln!(
            "[B-42b resident 24,500 docs] GROUP BY: stock={stock_g_ms:.2}ms vs 1t={:.2}ms ({:.1}x) / 2t={:.2}ms ({:.1}x) / 4t={:.2}ms ({:.1}x) / 8t={:.2}ms ({:.1}x) | COUNT WHERE: stock={stock_c_ms:.2}ms vs 1t={:.2}ms / 2t={:.2}ms / 4t={:.2}ms / 8t={:.2}ms | NESTED profile.org: stock={stock_n_ms:.2}ms vs 1t={:.2}ms / 2t={:.2}ms / 4t={:.2}ms / 8t={:.2}ms",
            gt[0], stock_g_ms / gt[0].max(0.001), gt[1], stock_g_ms / gt[1].max(0.001),
            gt[2], stock_g_ms / gt[2].max(0.001), gt[3], stock_g_ms / gt[3].max(0.001),
            ct[0], ct[1], ct[2], ct[3], nt[0], nt[1], nt[2], nt[3],
        );
    }
    #[test]
    fn b90b_document_id_fallback_to_logical_id_only_when_body_lacks_id() {
        let _g = DocScanGuard::lock(false, Some(true));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b90b_doc_id.rdb");
        let open = || {
            let preset =
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection();
            let opts = RedDBOptions::persistent(&path)
                .with_storage_profile(preset)
                .unwrap();
            let rt = RedDBRuntime::with_options(opts).unwrap();
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            rt
        };
        let rid_of = |rt: &RedDBRuntime, sql: &str| match rt.rows(sql)[0].get("rid") {
            Some(Value::UnsignedInteger(n)) => *n,
            Some(Value::Integer(n)) => *n as u64,
            other => panic!("{other:?}"),
        };
        let chk = |rt: &RedDBRuntime, tbl: &str, pred: &str, exp: Option<&str>| {
            let rows = rt.rows(&format!("SELECT name FROM {tbl} WHERE {pred}"));
            match exp {
                Some(name) => assert_eq!((rows.len(), rows[0].get("name")), (1, Some(&vt(name)))),
                None => assert_eq!(rows.len(), 0),
            }
        };
        let verify = |rt: &RedDBRuntime, a: u64, f: u64, n: u64, full: bool| {
            let _ = last_metrics();
            chk(
                rt,
                "docs_no_id",
                &format!("id BETWEEN {a} AND {a}"),
                Some("alpha"),
            );
            assert!(last_metrics().unwrap().borrowed_rows >= 2);
            chk(
                rt,
                "docs_with_id",
                &format!("id BETWEEN {f} AND {f}"),
                Some("second"),
            );
            chk(rt, "docs_with_id", &format!("id BETWEEN {n} AND {n}"), None);
            if full {
                chk(rt, "docs_no_id", &format!("id = {a}"), Some("alpha"));
                chk(
                    rt,
                    "docs_no_id",
                    &format!("body.id BETWEEN {a} AND {a}"),
                    None,
                );
                chk(rt, "docs_with_id", "id BETWEEN 50 AND 50", Some("first"));
                chk(rt, "docs_with_id", &format!("id = {f}"), Some("second"));
                chk(rt, "docs_with_id", &format!("id = {n}"), None);
            }
        };
        let (a, f_rid, n) = {
            let rt = open();
            rt.exec("CREATE DOCUMENT docs_no_id");
            rt.exec(r#"INSERT INTO docs_no_id DOCUMENT VALUES ({"name":"alpha","score":10})"#);
            rt.exec(r#"INSERT INTO docs_no_id DOCUMENT VALUES ({"name":"beta","score":20})"#);
            let a = rid_of(&rt, "SELECT rid FROM docs_no_id WHERE name = 'alpha'");
            rt.exec("CREATE DOCUMENT docs_with_id");
            rt.exec(r#"INSERT INTO docs_with_id DOCUMENT VALUES ({"id":50,"name":"first"})"#);
            let f_rid = rid_of(&rt, "SELECT rid FROM docs_with_id WHERE name = 'first'");
            rt.exec(&format!(
                r#"INSERT INTO docs_with_id DOCUMENT VALUES ({{"id":{f_rid},"name":"second"}})"#
            ));
            rt.exec(r#"INSERT INTO docs_with_id DOCUMENT VALUES ({"id":null,"name":"null_id"})"#);
            let n = rid_of(&rt, "SELECT rid FROM docs_with_id WHERE name = 'null_id'");
            verify(&rt, a, f_rid, n, true);
            rt.checkpoint().unwrap();
            verify(&rt, a, f_rid, n, true);
            (a, f_rid, n)
        };
        verify(&open(), a, f_rid, n, false);
    }
    #[test]
    fn borrowed_document_any_and_indexed_comparisons_match_sql() {
        let f = DocFixture::paged("catalog_fixture_rows");
        let item = |p| vj(format!(r#"{{"price":{p}}}"#));
        let cases = [
            (va(vec![vt("cor1")]), va(vec![item(101)])),
            (va(vec![vt("cor10")]), vj(br#"[{"price":201}]"#)),
            (va(vec![]), va(vec![])),
            (va(vec![VN]), vj(br#"[{"price":101}]"#)),
            (va(vec![VN, vt("cor1")]), va(vec![item(100), item(200)])),
            (VN, VN),
            (vt("cor1"), VN),
            (va(vec![vi(7)]), va(vec![item(110)])),
        ];
        for (idx, (tags, items)) in cases.into_iter().enumerate() {
            f.put3(
                idx as u64 + 1,
                "doc_id",
                vi(idx as i64 + 1),
                "tags",
                tags,
                "items",
                items,
            );
        }
        f.put1(9, "doc_id", vi(9));
        f.checkpoint();
        for pfx in ["", "body."] {
            let (any, price) = (
                format!("'cor1' = ANY({pfx}tags)"),
                format!("{pfx}items[0].price > 100"),
            );
            for (pred, ids) in [
                (any.clone(), vec![1, 5]),
                (format!("NOT ({any})"), vec![2, 3, 8]),
                (format!("NOT (NULL = ANY({pfx}tags))"), vec![3]),
                (format!("7 = ANY({pfx}tags)"), vec![8]),
                (format!("{any} OR doc_id = 4"), vec![1, 4, 5]),
                (format!("NOT ({any} OR doc_id = 2)"), vec![3, 8]),
                (
                    format!("NOT ({any} AND doc_id = 4)"),
                    vec![1, 2, 3, 5, 6, 7, 8, 9],
                ),
                (price.clone(), vec![1, 2, 4, 8]),
                (format!("{any} AND {price}"), vec![1]),
                (format!("{pfx}items[1].price > 100"), vec![5]),
            ] {
                let sql =
                    format!("SELECT doc_id FROM catalog_fixture_rows WHERE {pred} ORDER BY doc_id");
                let actual: Vec<_> = f
                    .selective(&sql)
                    .into_iter()
                    .map(|r| r.get("doc_id").cloned())
                    .collect();
                let exp: Vec<_> = ids.into_iter().map(|id| Some(vi(id))).collect();
                assert_eq!(actual, exp);
            }
        }
    }
    #[test]
    fn borrowed_document_any_matches_json_decoder_and_validates_suffixes() {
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
            let (bytes, array) = (raw.as_bytes(), vj(raw));
            for needle in [vt("cor1"), vt(""), vt("café"), VN, vi(7)] {
                let exp = expected_equal_any(&needle, &array);
                let fast = (compact && !matches!(needle, Value::Integer(_))).then_some(exp);
                assert_eq!(compact_json_text_any(bytes, &needle), fast);
                let res = ResolvedDocValue::Borrowed(BorrowedDocValue::Json(bytes));
                assert_eq!(
                    evaluate_doc_equal_any(&needle, res, &[], false).unwrap(),
                    exp
                );
            }
        }
    }
    #[test]
    fn borrowed_document_any_json_arrays_and_count() {
        let f = DocFixture::paged("catalog_fixture_rows");
        for (idx, tags) in [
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
            f.put2(
                idx as u64 + 1,
                "tags",
                vj(tags),
                "profile",
                vj(format!(r#"{{"tags":{tags}}}"#)),
            );
        }
        f.checkpoint();
        for field in ["tags", "body.tags", "profile.tags", "body.profile.tags"] {
            for pred in [
                format!("'cor1' = ANY({field})"),
                format!("NOT ('cor1' = ANY({field}))"),
            ] {
                let rows = f.selective(&format!(
                    "SELECT COUNT(*) AS n FROM catalog_fixture_rows WHERE {pred}"
                ));
                assert_eq!((rows.len(), rows[0].get("n")), (1, Some(&vi(2))));
            }
        }
    }
    #[test]
    fn borrowed_document_any_respects_literal_keys_and_body_key_case() {
        let f = DocFixture::paged("catalog_fixture_rows");
        let (hit, miss) = (va(vec![vt("premium")]), va(vec![vt("regular")]));
        for (idx, mut fields) in [
            vec![("Tags", hit.clone())],
            vec![("Tags", hit.clone()), ("tags", miss.clone())],
            vec![("tags", hit.clone()), ("Tags", miss.clone())],
            vec![("tags", hit.clone()), ("body.tags", miss.clone())],
            vec![("tags", miss.clone()), ("body.tags", hit.clone())],
            vec![("Tags", miss.clone()), ("TAGS", hit.clone())],
            vec![("Tags", hit.clone()), ("TAGS", miss.clone())],
            vec![("tags", hit.clone()), ("body.tags", VN)],
        ]
        .into_iter()
        .enumerate()
        {
            fields.push(("doc_id", vi(idx as i64 + 1)));
            f.put(idx as u64 + 1, &fields);
        }
        f.checkpoint();
        for (pred, ids) in [
            ("'premium' = ANY(body.tags)", vec![1, 3, 5, 6]),
            ("NOT ('premium' = ANY(body.tags))", vec![2, 4, 7]),
            ("'premium' = ANY(tags)", vec![3, 4, 8]),
            ("NOT ('premium' = ANY(tags))", vec![2, 5]),
        ] {
            let sql =
                format!("SELECT doc_id FROM catalog_fixture_rows WHERE {pred} ORDER BY doc_id");
            let actual = f.selective(&sql);
            assert_eq!(actual.len(), ids.len());
            for (row, id) in actual.iter().zip(ids) {
                assert_eq!(row.get("doc_id"), Some(&vi(id)));
            }
        }
    }
    #[test]
    fn borrowed_document_any_preserves_three_valued_truth() {
        for items in [
            vec![],
            vec![VN],
            vec![vt("cor10")],
            vec![VN, vt("cor1")],
            vec![vt("cor1"), VN],
            vec![vt("cor10"), VN],
            vec![vt("cor1"), vi(7)],
            vec![vt("x".repeat(8192)), VN],
        ] {
            let array = va(items);
            let mut bytes = Vec::new();
            document_body_codec::encode(&[("tags", &array)], &mut bytes).unwrap();
            let mut off = [None];
            resolve_field_offsets_last_wins(&bytes, None, &["tags"], &mut off).unwrap();
            let bor = decode_borrowed_value_at_offset(&bytes, off[0].unwrap()).unwrap();
            for needle in [vt("cor1"), VN, vi(7)] {
                let exp = expected_equal_any(&needle, &array);
                for through_body in [false, true] {
                    let got = evaluate_doc_equal_any(
                        &needle,
                        ResolvedDocValue::Borrowed(bor),
                        &bytes,
                        through_body,
                    )
                    .unwrap();
                    assert_eq!(got, exp);
                }
            }
        }
    }
}
