use super::json_writers::timeseries_tags_json_value;
use super::*;
use crate::storage::query::planner::stats_catalog::PersistedTableStats;
use crate::storage::timeseries::HypertableSpec;
use crate::storage::unified::entity::UnifiedEntity;
use crate::storage::unified::hash_index::HashCandidates;
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use std::collections::HashSet;

pub(super) fn sealed_time_filter<'a>(
    spec: &'a HypertableSpec,
    query: &TableQuery,
    filter: &Filter,
) -> Option<SealedTimeFilter<'a>> {
    if crate::runtime::function_budget::stored_function_active() {
        return None;
    }
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let field = FieldRef::column("", &spec.time_column);
    if !matches!(
        super::filter_compiled::classify_field(&field, &query.table, alias),
        super::filter_compiled::EntityFieldKind::RowField(_)
    ) {
        return None;
    }
    crate::storage::query::planner::hypertable_pruning::sealed_time_filter(spec, alias, filter)
}

pub(crate) fn extract_entity_id_from_filter(
    filter: &Option<reddb_rql::ast::Filter>,
) -> Option<u64> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    let filter = filter.as_ref()?;
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let field_name = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if field_name != "rid" && field_name != "entity_id" {
                return None;
            }
            match value {
                Value::Integer(n) => Some(*n as u64),
                Value::UnsignedInteger(n) => Some(*n),
                Value::Text(s) => s.parse::<u64>().ok(),
                _ => None,
            }
        }
        Filter::And(_, _) if super::table::runtime_filter_contains_compare_expr(filter) => None,
        Filter::And(left, right) => extract_entity_id_from_filter(&Some(*left.clone()))
            .or_else(|| extract_entity_id_from_filter(&Some(*right.clone()))),
        _ => None,
    }
}

pub(crate) fn extract_entity_ids_in_from_filter(
    filter: &Option<reddb_rql::ast::Filter>,
) -> Option<Vec<EntityId>> {
    use reddb_rql::ast::{FieldRef, Filter};
    fn collect_in_ids(filter: &Filter) -> Option<Vec<EntityId>> {
        match filter {
            Filter::In { field, values } => {
                let FieldRef::TableColumn { column, .. } = field else {
                    return None;
                };
                if column != "rid" && column != "entity_id" {
                    return None;
                }
                let mut ids = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        Value::Integer(n) if *n >= 0 => ids.push(EntityId::new(*n as u64)),
                        Value::UnsignedInteger(n) => ids.push(EntityId::new(*n)),
                        Value::Text(s) => {
                            if let Ok(n) = s.parse::<u64>() {
                                ids.push(EntityId::new(n));
                            }
                        }
                        Value::Null => {}
                        _ => {}
                    }
                }
                ids.sort_unstable();
                ids.dedup();
                Some(ids)
            }
            Filter::And(left, right) => collect_in_ids(left).or_else(|| collect_in_ids(right)),
            _ => None,
        }
    }
    collect_in_ids(filter.as_ref()?)
}

pub(crate) fn bind_typed_filter(db: &RedDB, table: &str, alias: &str, filter: &mut Filter) {
    use crate::runtime::text_comparison::ColumnTypes;
    use reddb_types::DataType;
    let columns = ColumnTypes::new(db, table, alias);
    fn bind(value: &mut Value, field: &FieldRef, columns: &ColumnTypes<'_>) {
        if let Some(bound) = columns.literal(field, value) {
            *value = bound;
        }
    }
    fn visit_lists(expr: &mut Expr, columns: &ColumnTypes<'_>) {
        match expr {
            Expr::InList { target, values, .. } => {
                if let Expr::Column { field, .. } = target.as_ref() {
                    for value in values {
                        if let Expr::Literal { value, .. } = value {
                            bind(value, field, columns);
                        }
                    }
                }
            }
            Expr::UnaryOp { operand, .. } => visit_lists(operand, columns),
            Expr::BinaryOp { lhs, rhs, .. } => {
                visit_lists(lhs, columns);
                visit_lists(rhs, columns);
            }
            _ => {}
        }
    }
    fn visit(filter: &mut Filter, columns: &ColumnTypes<'_>) {
        match filter {
            Filter::Compare { field, value, .. } => bind(value, field, columns),
            Filter::Between { field, low, high } => {
                bind(low, field, columns);
                bind(high, field, columns);
            }
            Filter::In { field, values } => {
                for value in values {
                    bind(value, field, columns);
                }
            }
            Filter::CompareExpr {
                lhs: Expr::Column { field, .. },
                op: CompareOp::Eq,
                rhs:
                    Expr::Cast {
                        inner,
                        target: DataType::Uuid,
                        ..
                    },
            } if columns.get(field) == Some(DataType::Uuid) => {
                if let Expr::Literal {
                    value: Value::Text(text),
                    ..
                } = inner.as_ref()
                {
                    if let Ok(value) = reddb_types::coerce::coerce(text, DataType::Uuid, None) {
                        *filter = Filter::Compare {
                            field: field.clone(),
                            op: CompareOp::Eq,
                            value,
                        };
                    }
                }
            }
            Filter::CompareExpr { lhs, rhs, .. } => match (lhs, rhs) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. })
                | (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                    bind(value, field, columns);
                }
                (lhs, rhs) => {
                    visit_lists(lhs, columns);
                    visit_lists(rhs, columns);
                }
            },
            Filter::And(left, right) | Filter::Or(left, right) => {
                visit(left, columns);
                visit(right, columns);
            }
            Filter::Not(inner) => visit(inner, columns),
            _ => {}
        }
    }
    visit(filter, &columns);
}

pub(crate) fn names_nested_field(db: &RedDB, table: &str, alias: &str, field: &FieldRef) -> bool {
    use crate::catalog::CollectionModel;
    let FieldRef::TableColumn {
        table: before_dot,
        column,
    } = field
    else {
        return false;
    };
    if before_dot.is_empty() || runtime_table_context_matches(before_dot, Some(table), Some(alias))
    {
        return false;
    }
    let whole_row = match db
        .collection_contract_arc(table)
        .map(|contract| contract.declared_model)
    {
        Some(CollectionModel::Document) => "body",
        Some(CollectionModel::TimeSeries(_)) => "tags",
        Some(CollectionModel::Graph(_)) => "properties",
        None if is_universal_query_source(table) => return false,
        _ => return true,
    };
    before_dot != whole_row || matches!(column.as_str(), "rid" | "entity_id")
}

pub(crate) fn hide_nested_fields(db: &RedDB, table: &str, alias: &str, filter: &mut Filter) {
    let nested = |field: &FieldRef| names_nested_field(db, table, alias, field);
    let nested_place = |expr: &Expr| {
        matches!(expr, Expr::FunctionCall { name, args, .. }
            if (name.eq_ignore_ascii_case("HAVERSINE")
                || name.get(..4).is_some_and(|start| start.eq_ignore_ascii_case("GEO_")))
                && matches!(args.first(), Some(Expr::Column { field, .. }) if nested(field)))
    };
    let hide = match &*filter {
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => nested(field),
        Filter::CompareFields { left, right, .. } => nested(left) || nested(right),
        Filter::CompareExpr { lhs, rhs, .. } => nested_place(lhs) || nested_place(rhs),
        Filter::And(..) | Filter::Or(..) | Filter::Not(_) => false,
    };
    if hide {
        let condition = std::mem::replace(filter, Filter::IsNull(FieldRef::column("", "")));
        *filter = Filter::Not(Box::new(Filter::Not(Box::new(condition))));
    } else if let Filter::And(left, right) | Filter::Or(left, right) = filter {
        hide_nested_fields(db, table, alias, left);
        hide_nested_fields(db, table, alias, right);
    }
}

pub(crate) fn bound_table_filter(db: &RedDB, query: &TableQuery) -> Option<Filter> {
    let mut filter = effective_table_filter(query)?;
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    bind_typed_filter(db, &query.table, alias, &mut filter);
    hide_nested_fields(db, &query.table, alias, &mut filter);
    Some(filter)
}

const MAX_AND_CONJUNCTS: usize = 128;

pub(crate) const HASH_SELECTIVITY_PROBE_CAP: usize = 256;

const HASH_SELECTIVITY_PROBE_ADAPTIVE_CAP: usize = 2_048;

pub(crate) enum HashConjunct<'a> {
    Eq {
        column: &'a str,
        key: Vec<u8>,
        value: &'a Value,
    },
    In {
        column: &'a str,
        values: &'a [Value],
    },
}

impl<'a> HashConjunct<'a> {
    #[inline]
    pub(crate) fn column(&self) -> &'a str {
        match self {
            Self::Eq { column, .. } | Self::In { column, .. } => column,
        }
    }
    #[inline]
    pub(crate) fn is_eq(&self) -> bool {
        matches!(self, Self::Eq { .. })
    }
    #[inline]
    pub(crate) fn key_count(&self) -> usize {
        match self {
            Self::Eq { .. } => 1,
            Self::In { values, .. } => values.len(),
        }
    }
}

pub(crate) struct RankedHashCandidate<'a> {
    pub(crate) conjunct: HashConjunct<'a>,
    pub(crate) index: super::super::index_store::RegisteredIndex,
    pub(crate) is_paged: bool,
    pub(crate) is_unique_eq: bool,
    pub(crate) exact_count: Option<usize>,
    pub(crate) probe_lower_bound: usize,
    pub(crate) estimated_rows: Option<f64>,
    pub(crate) ast_order: usize,
}

impl RankedHashCandidate<'_> {
    fn cmp_selectivity(&self, other: &Self) -> std::cmp::Ordering {
        other
            .is_unique_eq
            .cmp(&self.is_unique_eq)
            .then_with(|| match (self.exact_count, other.exact_count) {
                (Some(left), Some(right)) => left.cmp(&right),
                (Some(_), None) if other.probe_lower_bound > 0 => std::cmp::Ordering::Less,
                (None, Some(_)) if self.probe_lower_bound > 0 => std::cmp::Ordering::Greater,
                (Some(left), None) => {
                    if left <= 64 {
                        std::cmp::Ordering::Less
                    } else if let Some(right_est) = other.estimated_rows {
                        (left as f64).total_cmp(&right_est)
                    } else {
                        std::cmp::Ordering::Less
                    }
                }
                (None, Some(right)) => {
                    if right <= 64 {
                        std::cmp::Ordering::Greater
                    } else if let Some(left_est) = self.estimated_rows {
                        left_est.total_cmp(&(right as f64))
                    } else {
                        std::cmp::Ordering::Greater
                    }
                }
                (None, None) => match (self.estimated_rows, other.estimated_rows) {
                    (Some(left), Some(right)) => left.total_cmp(&right),
                    _ => std::cmp::Ordering::Equal,
                },
            })
            .then_with(|| other.conjunct.is_eq().cmp(&self.conjunct.is_eq()))
            .then_with(|| self.conjunct.key_count().cmp(&other.conjunct.key_count()))
            .then_with(|| self.ast_order.cmp(&other.ast_order))
    }
}

pub(crate) fn extract_all_hash_conjuncts<'a>(
    filter: &'a reddb_rql::ast::Filter,
    out: &mut Vec<HashConjunct<'a>>,
) {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    let mut stack = Vec::with_capacity(8);
    stack.push(filter);
    let mut visited = 0usize;
    while let Some(node) = stack.pop() {
        visited += 1;
        if visited > MAX_AND_CONJUNCTS {
            break;
        }
        match node {
            Filter::And(left, right) => {
                if stack.len() + 2 <= MAX_AND_CONJUNCTS {
                    stack.push(right);
                    stack.push(left);
                }
            }
            Filter::Compare {
                field: FieldRef::TableColumn { column, .. },
                op: CompareOp::Eq,
                value,
            } => {
                if let Some(key) = hash_lookup_key(value) {
                    out.push(HashConjunct::Eq {
                        column: column.as_str(),
                        key: key.as_ref().to_vec(),
                        value,
                    });
                }
            }
            Filter::In {
                field: FieldRef::TableColumn { column, .. },
                values,
            } => {
                if values.len() == 1 {
                    if let Some(key) = hash_lookup_key(&values[0]) {
                        out.push(HashConjunct::Eq {
                            column: column.as_str(),
                            key: key.as_ref().to_vec(),
                            value: &values[0],
                        });
                    }
                } else if values.iter().all(|v| hash_lookup_key(v).is_some()) {
                    out.push(HashConjunct::In {
                        column: column.as_str(),
                        values: values.as_slice(),
                    });
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn extract_index_candidate(
    filter: &reddb_rql::ast::Filter,
) -> Option<(String, Vec<u8>)> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => {
            let column = match field {
                FieldRef::TableColumn { column, .. } => column.clone(),
                _ => return None,
            };
            let bytes = hash_lookup_key(value)?.as_ref().to_vec();
            Some((column, bytes))
        }
        Filter::And(left, right) => {
            extract_index_candidate(left).or_else(|| extract_index_candidate(right))
        }
        _ => None,
    }
}

fn find_single_col_hash_in_list(
    indices: &[super::super::index_store::RegisteredIndex],
    column: &str,
    filter: Option<&reddb_rql::ast::Filter>,
) -> Option<super::super::index_store::RegisteredIndex> {
    use super::super::index_store::IndexMethodKind;
    indices
        .iter()
        .filter(|index| {
            index.columns.len() == 1
                && index
                    .columns
                    .first()
                    .is_some_and(|candidate| candidate == column)
                && matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
                && index.predicate_implied_by(filter)
        })
        .min_by(|left, right| {
            let left_is_hash = matches!(left.method, IndexMethodKind::Hash);
            let right_is_hash = matches!(right.method, IndexMethodKind::Hash);
            (
                !left.unique,
                !left.is_partial(),
                !left_is_hash,
                left.name.as_str(),
            )
                .cmp(&(
                    !right.unique,
                    !right.is_partial(),
                    !right_is_hash,
                    right.name.as_str(),
                ))
        })
        .cloned()
}

fn select_best_equality_conjunct<'a>(
    filter: &'a reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    count_search_telemetry: bool,
) -> Option<(
    &'a str,
    Vec<u8>,
    &'a Value,
    super::super::index_store::RegisteredIndex,
)> {
    let mut all = Vec::new();
    extract_all_hash_conjuncts(filter, &mut all);
    let mut eq_only: Vec<(&'a str, Vec<u8>, &'a Value)> = Vec::new();
    for item in all {
        if let HashConjunct::Eq { column, key, value } = item {
            eq_only.push((column, key, value));
        }
    }
    if eq_only.is_empty() {
        return None;
    }
    if eq_only.len() == 1 {
        let (column, key, value) = eq_only.pop().expect("invariant: len == 1");
        let index = if count_search_telemetry {
            idx_store.find_hash_index_for_column_matching(table, column, filter)?
        } else {
            let indices = idx_store.list_indices(table);
            find_single_col_hash_in_list(&indices, column, Some(filter))?
        };
        return Some((column, key, value, index));
    }
    let indices = (!count_search_telemetry).then(|| idx_store.list_indices(table));
    let mut resolved = Vec::new();
    for (ast_order, (column, key, value)) in eq_only.into_iter().enumerate() {
        let index = match &indices {
            Some(list) => find_single_col_hash_in_list(list, column, Some(filter)),
            None => idx_store.find_hash_index_for_column_matching(table, column, filter),
        };
        if let Some(index) = index {
            resolved.push((ast_order, column, key, value, index));
        }
    }
    if resolved.is_empty() {
        return None;
    }
    if resolved.len() == 1 {
        let (_, column, key, value, index) = resolved.pop().expect("invariant: len == 1");
        return Some((column, key, value, index));
    }
    if let Some(pos) = resolved.iter().position(|(_, _, _, _, idx)| idx.unique) {
        let (_, column, key, value, index) = resolved.swap_remove(pos);
        return Some((column, key, value, index));
    }
    let mut best_idx = 0usize;
    let mut best_score = (u8::MAX, usize::MAX, 0usize, usize::MAX);
    for (pos, (ast_order, column, key, value, index)) in resolved.iter().enumerate() {
        let lookup_name = index.hash_lookup_name();
        let exact_resident = idx_store
            .hash
            .index_handle(table, lookup_name.as_ref())
            .and_then(|handle| handle.lookup_resident_with(key, |ids| ids.len()));
        let score = if let Some(count) = exact_resident {
            (0u8, count, 0usize, *ast_order)
        } else if let Some((count, capped)) =
            idx_store.probe_paged_btree_eq_count(table, column, value, HASH_SELECTIVITY_PROBE_CAP)
        {
            if !capped {
                (0u8, count, 0usize, *ast_order)
            } else {
                (2u8, usize::MAX, 0usize, *ast_order)
            }
        } else if let Some(stats) = idx_store.hash.index_stats(table, lookup_name.as_ref()) {
            (
                1u8,
                usize::MAX,
                usize::MAX.saturating_sub(stats.distinct_keys),
                *ast_order,
            )
        } else {
            (2u8, usize::MAX, 0usize, *ast_order)
        };
        if score < best_score {
            best_score = score;
            best_idx = pos;
        }
    }
    let (_, column, key, value, index) = resolved.swap_remove(best_idx);
    Some((column, key, value, index))
}

pub(crate) fn find_equality_index(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Option<(Vec<u8>, super::super::index_store::RegisteredIndex)> {
    let (_, key, _, index) = select_best_equality_conjunct(filter, table, idx_store, true)?;
    Some((key, index))
}

pub(crate) fn find_unique_hash_only_equality_index<'a>(
    filter: &'a reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Option<(
    &'a str,
    Vec<u8>,
    &'a Value,
    super::super::index_store::RegisteredIndex,
)> {
    let uniques = idx_store.unique_indexes(table);
    let has_single_col_hash_unique = uniques.iter().any(|idx| {
        idx.columns.len() == 1 && !idx_store.has_paged_btree_for_columns(table, &idx.columns)
    });
    if !has_single_col_hash_unique {
        return None;
    }
    let mut conjuncts = Vec::new();
    extract_all_hash_conjuncts(filter, &mut conjuncts);
    for conjunct in conjuncts {
        let HashConjunct::Eq { column, key, value } = conjunct else {
            continue;
        };
        if let Some(idx) = uniques.iter().find(|idx| {
            idx.columns.len() == 1
                && idx.columns[0] == column
                && idx.predicate_implied_by(Some(filter))
                && !idx_store.has_paged_btree_for_columns(table, &idx.columns)
        }) {
            return Some((column, key, value, idx.clone()));
        }
    }
    None
}

fn paged_hash_hint_digests(
    db: &RedDB,
    table: &str,
    column: &str,
    raw_key: &[u8],
) -> ([u8; 32], Option<[u8; 32]>) {
    use crate::catalog::CollectionModel;
    use reddb_types::DataType;
    use sha2::{Digest, Sha256};
    let pure: [u8; 32] = Sha256::digest(raw_key).into();
    let Some(contract) = db.collection_contract_arc(table) else {
        return (pure, None);
    };
    if contract.declared_model != CollectionModel::TABLE {
        return (pure, None);
    }
    let Some(declared) = contract
        .declared_columns
        .iter()
        .find(|col| col.name == column)
    else {
        return (pure, None);
    };
    let Some(ty) = DataType::from_sql_name(&declared.data_type) else {
        return (pure, None);
    };
    let mut ordered = pure;
    let wrote = match ty {
        DataType::Integer | DataType::BigInt => {
            if let Ok(bytes) = <[u8; 8]>::try_from(raw_key) {
                let flipped = u64::from_le_bytes(bytes) ^ (1u64 << 63);
                ordered[..8].copy_from_slice(&flipped.to_be_bytes());
                true
            } else {
                false
            }
        }
        DataType::UnsignedInteger => {
            if let Ok(bytes) = <[u8; 8]>::try_from(raw_key) {
                ordered[..8].copy_from_slice(&u64::from_le_bytes(bytes).to_be_bytes());
                true
            } else {
                false
            }
        }
        DataType::Text => {
            let n = raw_key.len().min(16);
            ordered[..n].copy_from_slice(&raw_key[..n]);
            ordered[n..16].fill(0);
            true
        }
        DataType::Uuid if raw_key.len() == 16 => {
            ordered[..16].copy_from_slice(raw_key);
            true
        }
        _ => false,
    };
    if wrote && ordered != pure {
        (ordered, Some(pure))
    } else {
        (pure, None)
    }
}

fn probe_paged_hash_key_count(
    db: &RedDB,
    table: &str,
    index: &super::super::index_store::RegisteredIndex,
    column: &str,
    raw_key: &[u8],
    idx_store: &super::super::index_store::IndexStore,
    cap: usize,
) -> Option<(usize, bool)> {
    let lookup_name = index.hash_lookup_name();
    let handle = idx_store.hash.index_handle(table, lookup_name.as_ref())?;
    if let Some(count) = handle.lookup_resident_with(raw_key, |ids| ids.len()) {
        return Some((count.min(cap), count > cap));
    }
    let store = db.store();
    let published_id = store.published_secondary_identity(table, &index.name)?;
    let secondary = store.secondary_index_unfenced(table, &index.name, &published_id)?;
    let (primary_digest, fallback_digest) = paged_hash_hint_digests(db, table, column, raw_key);
    let count_digest = |digest: &[u8; 32]| -> Option<usize> {
        let mut cursor = secondary.candidates(digest).ok()?;
        let mut counted = 0usize;
        while counted <= cap {
            match cursor.next_id() {
                Ok(Some(_)) => counted += 1,
                Ok(None) => break,
                Err(_) => return None,
            }
        }
        Some(counted)
    };
    let mut counted = count_digest(&primary_digest)?;
    if counted == 0 {
        if let Some(fallback) = fallback_digest {
            counted = count_digest(&fallback)?;
        }
    }
    if counted == 0 && handle.try_contains_key(raw_key) == Some(true) {
        return None;
    }
    Some((counted.min(cap), counted > cap))
}

fn probe_hash_conjunct_count(
    db: &RedDB,
    table: &str,
    index: &super::super::index_store::RegisteredIndex,
    is_paged: bool,
    conjunct: &HashConjunct<'_>,
    idx_store: &super::super::index_store::IndexStore,
    cap: usize,
) -> Option<(usize, bool)> {
    let lookup_name = index.hash_lookup_name();
    if !is_paged {
        return match conjunct {
            HashConjunct::Eq { key, .. } => {
                let count = idx_store
                    .hash
                    .lookup_resident_with(table, lookup_name.as_ref(), key, |ids| ids.len())
                    .ok()??;
                Some((count, false))
            }
            HashConjunct::In { values, .. } => {
                let mut seen = HashSet::with_capacity(values.len());
                let mut total = 0usize;
                for value in *values {
                    let key = hash_lookup_key(value)?;
                    if !seen.insert(key.as_ref().to_vec()) {
                        continue;
                    }
                    let count = idx_store
                        .hash
                        .lookup_resident_with(table, lookup_name.as_ref(), key.as_ref(), |ids| {
                            ids.len()
                        })
                        .ok()??;
                    total = total.saturating_add(count);
                }
                Some((total, false))
            }
        };
    }
    let has_paged_btree = idx_store.has_paged_btree_for_columns(table, &index.columns);
    match conjunct {
        HashConjunct::Eq { column, key, value } => {
            if has_paged_btree {
                idx_store.probe_paged_btree_eq_count(table, column, value, cap)
            } else {
                probe_paged_hash_key_count(db, table, index, column, key, idx_store, cap)
            }
        }
        HashConjunct::In { column, values } => {
            let mut seen = HashSet::with_capacity(values.len());
            let mut total = 0usize;
            for value in *values {
                let key = hash_lookup_key(value)?;
                if !seen.insert(key.as_ref().to_vec()) {
                    continue;
                }
                let remaining = cap.saturating_sub(total);
                let (part, capped) = if has_paged_btree {
                    idx_store.probe_paged_btree_eq_count(table, column, value, remaining)?
                } else {
                    probe_paged_hash_key_count(
                        db,
                        table,
                        index,
                        column,
                        key.as_ref(),
                        idx_store,
                        remaining,
                    )?
                };
                if capped {
                    return Some((cap, true));
                }
                total = total.saturating_add(part);
                if total > cap {
                    return Some((cap, true));
                }
            }
            Some((total, false))
        }
    }
}

fn stats_column_value(value: &Value) -> Option<crate::storage::query::planner::ColumnValue> {
    use crate::storage::query::planner::ColumnValue;
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(ColumnValue::Int(*n)),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok().map(ColumnValue::Int),
        Value::Float(f) if f.is_finite() => Some(ColumnValue::Float(*f)),
        Value::Text(s) => Some(ColumnValue::Text(s.to_string())),
        _ => None,
    }
}

fn estimate_hash_conjunct_rows(
    persisted: &PersistedTableStats,
    conjunct: &HashConjunct<'_>,
) -> Option<f64> {
    let table_stats = persisted.table.as_ref()?;
    let row_count = table_stats.row_count.max(1) as f64;
    let column = conjunct.column();
    let col_stats = table_stats.columns.iter().find(|c| c.name == column);
    let mcv = persisted.mcvs.get(column);
    let single_selectivity = |value: &Value| -> Option<f64> {
        if let (Some(mcv), Some(cv)) = (mcv, stats_column_value(value)) {
            if let Some(freq) = mcv.frequency_of(&cv) {
                return Some(freq.clamp(0.0, 1.0));
            }
            if let Some(col) = col_stats {
                if col.distinct_count > 0 {
                    let residual = (1.0 - mcv.total_frequency()).max(0.0);
                    let non_mcv = col.distinct_count.saturating_sub(mcv.len() as u64).max(1);
                    return Some((residual / non_mcv as f64).clamp(0.0, 1.0));
                }
            }
        }
        col_stats
            .filter(|col| col.distinct_count > 0)
            .map(|col| (1.0 / col.distinct_count as f64).clamp(0.0, 1.0))
    };
    match conjunct {
        HashConjunct::Eq { value, .. } => single_selectivity(value).map(|s| row_count * s),
        HashConjunct::In { values, .. } => {
            if values.is_empty() {
                return Some(0.0);
            }
            let mut total = 0.0f64;
            let mut any = false;
            for value in *values {
                if let Some(sel) = single_selectivity(value) {
                    total += sel;
                    any = true;
                }
            }
            any.then_some(row_count * total.min(1.0))
        }
    }
}

pub(crate) fn rank_hash_conjuncts<'a>(
    db: &RedDB,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    filter: Option<&reddb_rql::ast::Filter>,
    raw: Vec<HashConjunct<'a>>,
    keys_max_paged: usize,
    keys_max_resident: usize,
) -> Vec<RankedHashCandidate<'a>> {
    if raw.is_empty() {
        return Vec::new();
    }
    let indices = idx_store.list_indices(table);
    let mut candidates: Vec<RankedHashCandidate<'a>> = Vec::with_capacity(raw.len());
    for (ast_order, conjunct) in raw.into_iter().enumerate() {
        let Some(index) = find_single_col_hash_in_list(&indices, conjunct.column(), filter) else {
            continue;
        };
        let is_paged = idx_store
            .hash
            .is_paged(table, index.hash_lookup_name().as_ref());
        if let HashConjunct::In { values, .. } = &conjunct {
            let max_keys = if is_paged {
                keys_max_paged
            } else {
                keys_max_resident
            };
            if values.len() > max_keys {
                continue;
            }
        }
        if let HashConjunct::Eq { column, key, .. } = &conjunct {
            if candidates.iter().any(|existing| {
                matches!(
                    &existing.conjunct,
                    HashConjunct::Eq {
                        column: existing_col,
                        key: existing_key,
                        ..
                    } if *existing_col == *column && existing_key == key
                )
            }) {
                continue;
            }
        }
        let is_unique_eq = index.unique && conjunct.is_eq();
        candidates.push(RankedHashCandidate {
            conjunct,
            index,
            is_paged,
            is_unique_eq,
            exact_count: None,
            probe_lower_bound: 0,
            estimated_rows: None,
            ast_order,
        });
    }
    if candidates.len() <= 1 {
        return candidates;
    }
    let has_unique_eq = candidates.iter().any(|c| c.is_unique_eq);
    if !has_unique_eq {
        for candidate in &mut candidates {
            if let Some((count, capped)) = probe_hash_conjunct_count(
                db,
                table,
                &candidate.index,
                candidate.is_paged,
                &candidate.conjunct,
                idx_store,
                HASH_SELECTIVITY_PROBE_CAP,
            ) {
                if capped {
                    candidate.probe_lower_bound = HASH_SELECTIVITY_PROBE_CAP.saturating_add(1);
                } else {
                    candidate.exact_count = Some(count);
                }
            }
        }
        let any_small_exact = candidates.iter().any(|c| {
            c.exact_count
                .is_some_and(|n| n <= HASH_SELECTIVITY_PROBE_CAP)
        });
        let unresolved_count = candidates
            .iter()
            .filter(|c| c.exact_count.is_none())
            .count();
        if !any_small_exact && unresolved_count >= 2 {
            let persisted =
                crate::storage::query::planner::stats_catalog::load_table_stats(&db.store(), table);
            let mut any_estimated = false;
            for candidate in &mut candidates {
                if let Some(est) = estimate_hash_conjunct_rows(&persisted, &candidate.conjunct) {
                    candidate.estimated_rows = Some(est);
                    any_estimated = true;
                }
            }
            if !any_estimated {
                for candidate in &mut candidates {
                    if candidate.probe_lower_bound == 0 {
                        continue;
                    }
                    if let Some((count, capped)) = probe_hash_conjunct_count(
                        db,
                        table,
                        &candidate.index,
                        candidate.is_paged,
                        &candidate.conjunct,
                        idx_store,
                        HASH_SELECTIVITY_PROBE_ADAPTIVE_CAP,
                    ) {
                        if capped {
                            candidate.probe_lower_bound =
                                HASH_SELECTIVITY_PROBE_ADAPTIVE_CAP.saturating_add(1);
                        } else {
                            candidate.exact_count = Some(count);
                            candidate.probe_lower_bound = 0;
                        }
                    }
                }
            }
        }
    }
    candidates.sort_by(|left, right| left.cmp_selectivity(right));
    candidates
}

pub(crate) fn rank_hash_candidates<'a>(
    db: &RedDB,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    filter: &'a reddb_rql::ast::Filter,
    keys_max_paged: usize,
    keys_max_resident: usize,
) -> Vec<RankedHashCandidate<'a>> {
    let mut raw = Vec::new();
    extract_all_hash_conjuncts(filter, &mut raw);
    rank_hash_conjuncts(
        db,
        table,
        idx_store,
        Some(filter),
        raw,
        keys_max_paged,
        keys_max_resident,
    )
}

pub(crate) fn find_hash_in_conjunct<'a>(
    filter: &'a reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Option<(
    &'a str,
    &'a [Value],
    super::super::index_store::RegisteredIndex,
)> {
    use reddb_rql::ast::{FieldRef, Filter};
    match filter {
        Filter::In {
            field: FieldRef::TableColumn { column, .. },
            values,
        } => {
            if values.is_empty() || values.iter().any(|v| hash_lookup_key(v).is_none()) {
                return None;
            }
            let idx = idx_store.find_hash_index_for_column_matching(table, column, filter)?;
            Some((column.as_str(), values.as_slice(), idx))
        }
        Filter::And(..) => {
            let mut conjuncts = Vec::new();
            extract_all_hash_conjuncts(filter, &mut conjuncts);
            let indices = idx_store.list_indices(table);
            for conjunct in conjuncts {
                let HashConjunct::In { column, values } = conjunct else {
                    continue;
                };
                if values.is_empty() {
                    continue;
                }
                if let Some(idx) = find_single_col_hash_in_list(&indices, column, Some(filter)) {
                    return Some((column, values, idx));
                }
            }
            None
        }
        _ => None,
    }
}

pub(crate) fn hash_only_conjunct_beats_paged_btree(
    db: &RedDB,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    filter: &reddb_rql::ast::Filter,
) -> bool {
    if !matches!(filter, reddb_rql::ast::Filter::And(..)) {
        return false;
    }
    let indices = idx_store.list_indices(table);
    let has_hash_only = indices.iter().any(|idx| {
        idx.columns.len() == 1
            && idx.is_hash()
            && idx.predicate_implied_by(Some(filter))
            && !idx_store.has_paged_btree_for_columns(table, &idx.columns)
    });
    if !has_hash_only {
        return false;
    }
    let Some((btree_count, btree_capped)) =
        idx_store.best_paged_btree_probe_count(table, filter, HASH_SELECTIVITY_PROBE_CAP)
    else {
        return false;
    };
    if !btree_capped && btree_count <= 1 {
        return false;
    }
    let keys_max = db
        .store()
        .get_collection(table)
        .map_or(0, |manager| manager.count() / 32)
        .max(128);
    let ranked = rank_hash_candidates(db, table, idx_store, filter, keys_max, keys_max.max(1024));
    let Some(best_hash) = ranked.iter().find(|candidate| {
        candidate.index.is_hash()
            && !idx_store.has_paged_btree_for_columns(table, &candidate.index.columns)
    }) else {
        return false;
    };
    if best_hash.is_unique_eq {
        return true;
    }
    match (best_hash.exact_count, btree_capped) {
        (Some(_), true) => true,
        (Some(hash_count), false) => hash_count < btree_count,
        (None, true) => {
            let Some(top) = ranked.first() else {
                return false;
            };
            let Some(top_est) = top.estimated_rows else {
                return false;
            };
            top.index.is_hash()
                && !idx_store.has_paged_btree_for_columns(table, &top.index.columns)
                && ranked.iter().any(|other| {
                    idx_store.has_paged_btree_for_columns(table, &other.index.columns)
                        && other.estimated_rows.is_some_and(|est| est > top_est)
                })
        }
        _ => false,
    }
}

pub(crate) fn has_hash_in_conjunct(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> bool {
    if !matches!(
        filter,
        reddb_rql::ast::Filter::In { .. } | reddb_rql::ast::Filter::And(..)
    ) {
        return false;
    }
    let mut conjuncts = Vec::new();
    extract_all_hash_conjuncts(filter, &mut conjuncts);
    if conjuncts.is_empty() {
        return false;
    }
    let indices = idx_store.list_indices(table);
    conjuncts.iter().any(|c| {
        matches!(c, HashConjunct::In { .. })
            && find_single_col_hash_in_list(&indices, c.column(), Some(filter)).is_some()
    })
}

pub(crate) fn lookup_hash_conjunct(
    table: &str,
    index: &super::super::index_store::RegisteredIndex,
    is_paged: bool,
    conjunct: &HashConjunct<'_>,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<HashCandidates, crate::RedDBError> {
    let lookup_name = index.hash_lookup_name();
    match conjunct {
        HashConjunct::Eq { key, .. } => idx_store
            .hash_lookup(table, lookup_name.as_ref(), key)
            .map_err(|err| crate::err!(Internal, "hash index lookup failed: {err}")),
        HashConjunct::In { values, .. } => {
            if values.is_empty() {
                return Ok(Vec::new().into());
            }
            if !is_paged {
                if let Some(ids) = idx_store
                    .hash
                    .lookup_union_owned(
                        table,
                        lookup_name.as_ref(),
                        values.iter().map(|value| {
                            hash_lookup_key(value).expect("invariant: validated IN hash keys")
                        }),
                    )
                    .map_err(|err| crate::err!(Internal, "hash IN index lookup failed: {err}"))?
                {
                    return Ok(ids);
                }
            }
            hash_in_lookup_by_key(table, lookup_name.as_ref(), values, idx_store)
        }
    }
}

fn index_candidate_literal(filter: &reddb_rql::ast::Filter) -> Option<(&str, &Value)> {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } if *op == CompareOp::Eq => match (field, value) {
            (
                FieldRef::TableColumn { column, .. },
                Value::Text(_)
                | Value::Integer(_)
                | Value::BigInt(_)
                | Value::UnsignedInteger(_)
                | Value::Uuid(_),
            ) => Some((column.as_str(), value)),
            _ => None,
        },
        Filter::And(left, right) => {
            index_candidate_literal(left).or_else(|| index_candidate_literal(right))
        }
        _ => None,
    }
}

pub(crate) fn hash_column_literal_matches_declared_type(
    db: &RedDB,
    table: &str,
    column: &str,
    literal: &Value,
) -> bool {
    use reddb_types::DataType;
    let Some(contract) = db.collection_contract_arc(table) else {
        return false;
    };
    let Some(declared) = contract
        .declared_columns
        .iter()
        .find(|declared| declared.name == column)
    else {
        return false;
    };
    matches!(
        (
            reddb_types::knowledge::resolve_type_name(&declared.data_type),
            literal
        ),
        (Some(DataType::Uuid), Value::Uuid(_))
            | (Some(DataType::Text), Value::Text(_))
            | (
                Some(DataType::Integer | DataType::BigInt),
                Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_)
            )
    )
}

pub(crate) fn hash_column_in_values_match_declared_type(
    db: &RedDB,
    table: &str,
    column: &str,
    values: &[Value],
) -> bool {
    use reddb_types::DataType;
    let Some(contract) = db.collection_contract_arc(table) else {
        return false;
    };
    let Some(declared) = contract
        .declared_columns
        .iter()
        .find(|declared| declared.name == column)
    else {
        return false;
    };
    let resolved = reddb_types::knowledge::resolve_type_name(&declared.data_type);
    values.iter().all(|literal| {
        matches!(
            (resolved, literal),
            (Some(DataType::Uuid), Value::Uuid(_))
                | (Some(DataType::Text), Value::Text(_))
                | (
                    Some(DataType::Integer | DataType::BigInt),
                    Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_)
                )
        )
    })
}

pub(crate) fn hash_conjunct_miss_answers_filter(
    db: &RedDB,
    table: &str,
    conjunct: &HashConjunct<'_>,
) -> bool {
    match conjunct {
        HashConjunct::Eq { column, value, .. } => {
            hash_column_literal_matches_declared_type(db, table, column, value)
        }
        HashConjunct::In { column, values } => {
            hash_column_in_values_match_declared_type(db, table, column, values)
        }
    }
}

pub(crate) fn hash_miss_answers_filter(
    db: &RedDB,
    table: &str,
    filter: &reddb_rql::ast::Filter,
) -> bool {
    if let Some(runtime) = db.runtime.get().and_then(|weak| weak.upgrade()) {
        if let Some((column, _, literal, _)) =
            select_best_equality_conjunct(filter, table, runtime.index_store_ref(), false)
        {
            return hash_column_literal_matches_declared_type(db, table, column, literal);
        }
    }
    let Some((column, literal)) = index_candidate_literal(filter) else {
        return false;
    };
    hash_column_literal_matches_declared_type(db, table, column, literal)
}

pub(crate) fn hash_in_miss_answers_filter(
    db: &RedDB,
    table: &str,
    filter: &reddb_rql::ast::Filter,
) -> bool {
    use reddb_rql::ast::{FieldRef, Filter};
    let Filter::In {
        field: FieldRef::TableColumn { column, .. },
        values,
    } = filter
    else {
        return false;
    };
    hash_column_in_values_match_declared_type(db, table, column, values)
}

pub(crate) fn extract_all_eq_candidates<'a>(
    filter: &'a reddb_rql::ast::Filter,
    out: &mut Vec<HashConjunct<'a>>,
) {
    extract_all_hash_conjuncts(filter, out);
}

pub(crate) fn extract_zone_predicates(
    filter: &reddb_rql::ast::Filter,
    out: &mut Vec<(
        String,
        reddb_types::Value,
        crate::storage::unified::segment::ZoneColPredKind,
    )>,
) {
    use crate::storage::unified::segment::ZoneColPredKind;
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    match filter {
        Filter::Compare { field, op, value } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return,
            };
            if col.starts_with('_') || col == "rid" || col == "entity_id" {
                return;
            }
            let kind = match op {
                CompareOp::Eq => ZoneColPredKind::Eq,
                CompareOp::Gt => ZoneColPredKind::Gt,
                CompareOp::Ge => ZoneColPredKind::Gte,
                CompareOp::Lt => ZoneColPredKind::Lt,
                CompareOp::Le => ZoneColPredKind::Lte,
                _ => return,
            };
            out.push((col.to_string(), value.clone(), kind));
        }
        Filter::Between { field, low, high } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return,
            };
            if col.starts_with('_') || col == "rid" || col == "entity_id" {
                return;
            }
            out.push((col.to_string(), low.clone(), ZoneColPredKind::Gte));
            out.push((col.to_string(), high.clone(), ZoneColPredKind::Lte));
        }
        Filter::And(left, right) => {
            extract_zone_predicates(left, out);
            extract_zone_predicates(right, out);
        }
        _ => {}
    }
}

pub(crate) fn extract_select_column_names(projections: &[Projection]) -> Vec<String> {
    if projections.is_empty() || projections.iter().any(|p| matches!(p, Projection::All)) {
        return Vec::new();
    }
    projections
        .iter()
        .filter_map(|p| match p {
            Projection::Column(c) | Projection::Alias(c, _) if !c.starts_with("LIT:") => {
                Some(projection_source_column(c))
            }
            Projection::Field(FieldRef::TableColumn { table, column }, _)
                if !table.is_empty() && column.contains('.') =>
            {
                Some(table.clone())
            }
            Projection::Field(FieldRef::TableColumn { column, .. }, _) => {
                Some(projection_source_column(column))
            }
            _ => None,
        })
        .collect()
}

fn projection_source_column(column: &str) -> String {
    column
        .split_once('.')
        .map(|(head, _)| head.to_string())
        .unwrap_or_else(|| column.to_string())
}

pub(super) fn native_filter_value(data: &EntityData, column: &str) -> Option<Value> {
    match data {
        EntityData::Vector(vector) => match column {
            "content" => vector.content.as_deref().map(Value::text),
            "dimension" => Some(Value::UnsignedInteger(vector.dense.len() as u64)),
            _ => None,
        },
        EntityData::TimeSeries(ts) => match column {
            "metric" => Some(Value::text(ts.metric.as_str())),
            "timestamp_ns" | "timestamp" | "time" => Some(Value::UnsignedInteger(ts.timestamp_ns)),
            "value" => Some(Value::Float(ts.value)),
            "tags" => Some(timeseries_tags_json_value(&ts.tags)),
            _ => ts.fields.get(column).cloned(),
        },
        _ => None,
    }
}

pub(crate) fn resolve_entity_field<'a>(
    entity: &'a UnifiedEntity,
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;
    let (column, document_path) = match field {
        FieldRef::TableColumn { table, column } => {
            if !table.is_empty()
                && !runtime_table_context_matches(
                    table.as_str(),
                    Some(table_name),
                    Some(table_alias),
                )
            {
                return resolve_entity_document_path(entity, &format!("{table}.{column}"))
                    .map(Cow::Owned);
            }
            let document_path = column.contains('.').then_some(column.as_str());
            (column.as_str(), document_path)
        }
        _ => return None,
    };
    match column {
        "rid" | "entity_id" => {
            return Some(Cow::Owned(Value::UnsignedInteger(
                entity.logical_id().raw(),
            )));
        }
        "created_at" => {
            if let Some(value) =
                crate::runtime::retention_sweeper::maintenance_timestamp(entity, "created_at")
            {
                return Some(Cow::Owned(value));
            }
            if let Some(value) = entity
                .data
                .as_row()
                .and_then(|row| row.get_field("created_at"))
            {
                return Some(Cow::Borrowed(value));
            }
            return Some(Cow::Owned(Value::UnsignedInteger(entity.created_at)));
        }
        "updated_at" => {
            if let Some(value) =
                crate::runtime::retention_sweeper::maintenance_timestamp(entity, "updated_at")
            {
                return Some(Cow::Owned(value));
            }
            if let Some(value) = entity
                .data
                .as_row()
                .and_then(|row| row.get_field("updated_at"))
            {
                return Some(Cow::Borrowed(value));
            }
            return Some(Cow::Owned(Value::UnsignedInteger(entity.updated_at)));
        }
        "red_sequence_id" => {
            return Some(Cow::Owned(Value::UnsignedInteger(entity.sequence_id)));
        }
        "red_collection" => {
            return Some(Cow::Owned(Value::text(
                entity.kind.collection().to_string(),
            )));
        }
        "red_kind" => {
            return Some(Cow::Owned(Value::text(
                entity.kind.storage_type().to_string(),
            )));
        }
        "row_id" => {
            if let crate::storage::unified::entity::EntityKind::TableRow { row_id, .. } =
                &entity.kind
            {
                return Some(Cow::Owned(Value::UnsignedInteger(*row_id)));
            }
            return None;
        }
        _ => {}
    }
    if let Some(row) = entity.data.as_row() {
        if let Some(Value::Json(bytes)) = row.get_field("body") {
            if let Some(value) = crate::document_body::read_body_field(bytes, column) {
                return Some(Cow::Owned(value));
            }
        }
        if let Some(value) = row.get_field(column) {
            return Some(Cow::Borrowed(value));
        }
    }
    if let EntityData::Node(ref node) = entity.data {
        if let Some(value) = node.properties.get(column) {
            return Some(Cow::Borrowed(value));
        }
    }
    if let EntityData::Edge(ref edge) = entity.data {
        if column == "weight" {
            return Some(Cow::Owned(Value::Float(edge.weight as f64)));
        }
        if let Some(value) = edge.properties.get(column) {
            return Some(Cow::Borrowed(value));
        }
    }
    if let EntityData::TimeSeries(ref ts) = entity.data {
        match column {
            "metric" => return Some(Cow::Owned(Value::text(ts.metric.as_str()))),
            "timestamp_ns" | "timestamp" | "time" => {
                return Some(Cow::Owned(Value::UnsignedInteger(ts.timestamp_ns)));
            }
            "value" => return Some(Cow::Owned(Value::Float(ts.value))),
            "tags" => return Some(Cow::Owned(timeseries_tags_json_value(&ts.tags))),
            _ => {
                if let Some(value) = ts.fields.get(column) {
                    return Some(Cow::Borrowed(value));
                }
            }
        }
        if let Some(path) = document_path {
            if let Some(value) = resolve_entity_document_path(entity, path) {
                return Some(Cow::Owned(value));
            }
        }
        return None;
    }
    if let Some(value) = native_filter_value(&entity.data, column) {
        return Some(Cow::Owned(value));
    }
    if let Some(path) = document_path {
        if let Some(value) = resolve_entity_document_path(entity, path) {
            return Some(Cow::Owned(value));
        }
    }
    match &entity.kind {
        EntityKind::GraphNode(ref gn) => match column {
            "label" => return Some(Cow::Owned(Value::text(gn.label.to_string()))),
            "node_type" => return Some(Cow::Owned(Value::text(gn.node_type.to_string()))),
            _ => {}
        },
        EntityKind::GraphEdge(ref ge) => match column {
            "label" => return Some(Cow::Owned(Value::text(ge.label.to_string()))),
            "from_rid" => {
                if let Ok(id) = ge.from_node.parse::<u64>() {
                    return Some(Cow::Owned(Value::UnsignedInteger(id)));
                }
            }
            "to_rid" => {
                if let Ok(id) = ge.to_node.parse::<u64>() {
                    return Some(Cow::Owned(Value::UnsignedInteger(id)));
                }
            }
            "from_node" => return Some(Cow::Owned(Value::text(ge.from_node.to_string()))),
            "to_node" => return Some(Cow::Owned(Value::text(ge.to_node.to_string()))),
            _ => {}
        },
        _ => {}
    }
    if column == "id" {
        return Some(Cow::Owned(Value::UnsignedInteger(
            entity.logical_id().raw(),
        )));
    }
    None
}

pub(crate) fn resolve_entity_document_path(entity: &UnifiedEntity, path: &str) -> Option<Value> {
    let segments = parse_runtime_document_path(path);
    let (root, tail) = segments.split_first()?;
    if let Some(row) = entity.data.as_row() {
        if let Some(Value::Json(bytes)) = row.get_field("body").filter(|_| root != "body") {
            if let Some(value) = crate::document_body::read_body_field(bytes, path) {
                return Some(value);
            }
            if let Some(value) = crate::document_body::read_body_field(bytes, root) {
                return resolve_runtime_document_path_from_value(&value, tail);
            }
        }
        if let Some(value) = row.get_field(root) {
            if tail.is_empty() {
                return Some(value.clone());
            }
            return resolve_runtime_document_path_from_value(value, tail);
        }
    }
    let graph_properties = match &entity.data {
        EntityData::Node(node) => Some(&node.properties),
        EntityData::Edge(edge) => Some(&edge.properties),
        _ => None,
    };
    if let Some(properties) = graph_properties {
        let (root, tail) = if root == "properties" {
            tail.split_first()?
        } else {
            (root, tail)
        };
        if let Some(value) = properties.get(root) {
            if tail.is_empty() {
                return Some(value.clone());
            }
            return resolve_runtime_document_path_from_value(value, tail);
        }
    }
    if let EntityData::TimeSeries(ref ts) = entity.data {
        let root_value = match root.as_str() {
            "tags" => Some(timeseries_tags_json_value(&ts.tags)),
            other => ts.fields.get(other).cloned(),
        }?;
        if tail.is_empty() {
            return Some(root_value);
        }
        return resolve_runtime_document_path_from_value(&root_value, tail);
    }
    if let EntityData::QueueMessage(ref message) = entity.data {
        if root != "payload" {
            return None;
        }
        if tail.is_empty() {
            return Some(message.payload.clone());
        }
        return resolve_runtime_document_path_from_value(&message.payload, tail);
    }
    None
}

pub(crate) enum HashLookupKey<'a> {
    Borrowed(&'a [u8]),
    Inline([u8; 8]),
}

impl AsRef<[u8]> for HashLookupKey<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Inline(bytes) => bytes,
        }
    }
}

pub(crate) fn hash_lookup_key(value: &Value) -> Option<HashLookupKey<'_>> {
    match value {
        Value::Text(text) => Some(HashLookupKey::Borrowed(text.as_bytes())),
        Value::Uuid(bytes) => Some(HashLookupKey::Borrowed(bytes)),
        Value::Integer(value) | Value::BigInt(value) => {
            Some(HashLookupKey::Inline(value.to_le_bytes()))
        }
        Value::UnsignedInteger(value) => Some(HashLookupKey::Inline(value.to_le_bytes())),
        _ => None,
    }
}

pub(crate) fn try_hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<Option<HashCandidates>, crate::RedDBError> {
    hash_eq_lookup(filter, table, idx_store, false)
}

fn hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    resident_only: bool,
) -> Result<Option<HashCandidates>, crate::RedDBError> {
    hash_eq_lookup_with_context(filter, filter, table, idx_store, resident_only)
}

fn hash_eq_lookup_with_context(
    filter: &reddb_rql::ast::Filter,
    full_filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
    resident_only: bool,
) -> Result<Option<HashCandidates>, crate::RedDBError> {
    use reddb_rql::ast::{FieldRef, Filter};
    if let Filter::In { field, values } = filter {
        let FieldRef::TableColumn { column, .. } = field else {
            return Ok(None);
        };
        let Some(idx) = idx_store.find_hash_index_for_column_matching(table, column, full_filter)
        else {
            return Ok(None);
        };
        let name = idx.hash_lookup_name();
        if values.iter().any(|value| hash_lookup_key(value).is_none()) {
            return Ok(None);
        }
        let keys = values
            .iter()
            .map(|value| hash_lookup_key(value).expect("invariant: every IN key was validated"));
        return idx_store
            .hash
            .lookup_union_owned(table, &name, keys)
            .map_err(crate::RedDBError::internal);
    }
    if let Some((key, index)) =
        find_equality_index_with_context(filter, full_filter, table, idx_store)
    {
        if resident_only {
            return idx_store
                .hash
                .lookup_union_owned(
                    table,
                    &index.hash_lookup_name(),
                    std::iter::once(key.as_slice()),
                )
                .map_err(crate::RedDBError::internal);
        }
        return idx_store
            .hash_lookup(table, &index.hash_lookup_name(), &key)
            .map(Some)
            .map_err(crate::RedDBError::Internal);
    }
    if matches!(filter, Filter::And(..)) {
        let mut conjuncts = Vec::new();
        extract_all_hash_conjuncts(filter, &mut conjuncts);
        for conjunct in conjuncts {
            let HashConjunct::In { column, values } = conjunct else {
                continue;
            };
            let Some(idx) =
                idx_store.find_hash_index_for_column_matching(table, column, full_filter)
            else {
                continue;
            };
            let name = idx.hash_lookup_name();
            let keys = values.iter().map(|value| {
                hash_lookup_key(value).expect("invariant: every IN key was validated")
            });
            if let Some(ids) = idx_store
                .hash
                .lookup_union_owned(table, &name, keys)
                .map_err(crate::RedDBError::internal)?
            {
                return Ok(Some(ids));
            }
            if !resident_only && values.len() <= 128 {
                return hash_in_lookup_by_key(table, &name, values, idx_store).map(Some);
            }
        }
    }
    Ok(None)
}

fn find_equality_index_with_context(
    filter: &reddb_rql::ast::Filter,
    full_filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Option<(Vec<u8>, super::super::index_store::RegisteredIndex)> {
    if std::ptr::eq(filter, full_filter) {
        return find_equality_index(filter, table, idx_store);
    }
    let mut all = Vec::new();
    extract_all_hash_conjuncts(filter, &mut all);
    for item in all {
        if let HashConjunct::Eq { column, key, .. } = item {
            if let Some(idx) =
                idx_store.find_hash_index_for_column_matching(table, column, full_filter)
            {
                return Some((key, idx));
            }
        }
    }
    None
}

pub(crate) fn hash_in_lookup_by_key(
    table: &str,
    index_name: &str,
    values: &[Value],
    idx_store: &super::super::index_store::IndexStore,
) -> Result<HashCandidates, crate::RedDBError> {
    let mut seen_keys = HashSet::with_capacity(values.len());
    let mut parts: Vec<HashCandidates> = Vec::with_capacity(values.len());
    let mut total_ids = 0usize;
    for value in values {
        let key = hash_lookup_key(value).expect("invariant: validated IN hash keys");
        if !seen_keys.insert(key.as_ref().to_vec()) {
            continue;
        }
        let part = idx_store
            .hash_lookup(table, index_name, key.as_ref())
            .map_err(|err| crate::err!(Internal, "paged hash IN index lookup failed: {err}"))?;
        if !part.is_empty() {
            total_ids = total_ids.saturating_add(part.len());
            parts.push(part);
        }
    }
    if total_ids == 0 {
        return Ok(Vec::new().into());
    }
    if parts.len() == 1 {
        return Ok(parts.pop().expect("invariant: single non-empty IN part"));
    }
    let mut combined =
        idx_store.collect_candidates(parts.iter().flat_map(|part| part.iter().copied()))?;
    drop(parts);
    let slice = combined.as_mut_slice();
    if slice.len() > 1 {
        slice.sort_unstable_by_key(|id| id.raw());
        let mut unique = 1usize;
        for i in 1..slice.len() {
            if slice[i] != slice[unique - 1] {
                slice[unique] = slice[i];
                unique += 1;
            }
        }
        combined.truncate(unique);
    }
    Ok(combined)
}

pub(crate) fn try_resident_hash_eq_lookup(
    filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<Option<HashCandidates>, crate::RedDBError> {
    hash_eq_lookup(filter, table, idx_store, true)
}

pub(crate) fn try_resident_hash_eq_lookup_with_context(
    leaf: &reddb_rql::ast::Filter,
    full_filter: &reddb_rql::ast::Filter,
    table: &str,
    idx_store: &super::super::index_store::IndexStore,
) -> Result<Option<HashCandidates>, crate::RedDBError> {
    hash_eq_lookup_with_context(leaf, full_filter, table, idx_store, true)
}

#[cfg(test)]
pub(crate) fn evaluate_entity_filter(
    entity: &UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> bool {
    evaluate_entity_filter_with_db(None, entity, filter, table_name, table_alias)
}

pub(crate) fn evaluate_entity_filter_with_db(
    db: Option<&RedDB>,
    entity: &UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> bool {
    evaluate_entity_filter_result_with_db(db, entity, filter, table_name, table_alias)
        .unwrap_or(false)
}

fn try_resolve_entity_filter_field<'a>(
    entity: &'a UnifiedEntity,
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<Option<std::borrow::Cow<'a, Value>>> {
    match resolve_entity_field(entity, field, table_name, table_alias) {
        Some(value) if matches!(value.as_ref(), Value::Secret(_)) => {
            try_secret_runtime_input(value.into_owned())
                .map(|value| value.map(std::borrow::Cow::Owned))
        }
        value => Ok(value),
    }
}

fn reads_field(filter: &Filter, table: &str, name: &str) -> bool {
    let first = |column: &str| {
        let first = column.split('.').next();
        first.is_some_and(|first| first.eq_ignore_ascii_case(name))
    };
    let named = |field: &FieldRef| {
        matches!(field, FieldRef::TableColumn { table, column }
            if table.eq_ignore_ascii_case(name) || first(column))
    };
    match filter {
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => named(field),
        Filter::CompareFields { left, right, .. } => named(left) || named(right),
        Filter::CompareExpr { .. } => {
            let mut columns = std::collections::BTreeSet::new();
            crate::runtime::authz::policy_columns::collect_filter_columns(
                filter,
                table,
                None,
                &mut columns,
            );
            columns.iter().any(|column| first(column))
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            reads_field(left, table, name) || reads_field(right, table, name)
        }
        Filter::Not(inner) => reads_field(inner, table, name),
    }
}

pub(super) fn needs_vector_metadata(entity: &UnifiedEntity, filter: &Filter, table: &str) -> bool {
    matches!(entity.data, EntityData::Vector(_)) && reads_field(filter, table, "metadata")
}

pub(super) fn filters_metadata(filter: &Filter, table: &str) -> bool {
    reads_field(filter, table, "metadata")
}

pub(super) fn with_vector_metadata<'a>(
    db: &RedDB,
    record: &'a UnifiedRecord,
    table_name: &str,
) -> RedDBResult<Option<std::borrow::Cow<'a, UnifiedRecord>>> {
    use std::borrow::Cow;
    if record.get("red_entity_type").and_then(Value::as_text) != Some("vector") {
        return Ok(Some(Cow::Borrowed(record)));
    }
    let Some(Value::UnsignedInteger(rid)) = record.get("rid") else {
        return Ok(None);
    };
    let id = crate::storage::EntityId::new(*rid);
    let store = db.store();
    let metadata = store.try_get_metadata(table_name, id, usize::MAX)?;
    if metadata.is_none() && store.get(table_name, id).is_none() {
        return Ok(None);
    }
    let metadata = crate::application::entity::metadata_to_json(&metadata.unwrap_or_default());
    let mut record = record.clone();
    record.set("metadata", Value::Json(metadata.to_string().into_bytes()));
    Ok(Some(Cow::Owned(record)))
}

fn with_series_tags<'a>(
    db: &RedDB,
    entity: &'a UnifiedEntity,
) -> Option<std::borrow::Cow<'a, UnifiedEntity>> {
    use std::borrow::Cow;
    let EntityData::TimeSeries(point) = &entity.data else {
        return Some(Cow::Borrowed(entity));
    };
    let Some(series) = point.series_id.filter(|_| point.tags.is_empty()) else {
        return Some(Cow::Borrowed(entity));
    };
    let tags = crate::runtime::impl_timeseries::kept_series_tags(
        &db.store(),
        entity.kind.collection(),
        series,
    )?;
    let mut entity = entity.clone();
    if let EntityData::TimeSeries(point) = &mut entity.data {
        point.tags = tags;
    }
    Some(Cow::Owned(entity))
}

pub(crate) fn stored_text(
    db: &RedDB,
    entity: &UnifiedEntity,
    table_name: &str,
    column: &str,
) -> Option<std::sync::Arc<str>> {
    let field = FieldRef::column("", column);
    let value = if matches!(entity.data, EntityData::Vector(_)) {
        let mut record = crate::runtime::record_search::runtime_any_record_from_entity_ref(entity)?;
        let metadata = db
            .store()
            .try_get_metadata(entity.kind.collection(), entity.id, usize::MAX)
            .ok()?
            .unwrap_or_default();
        let metadata = crate::application::entity::metadata_to_json(&metadata);
        record.set("metadata", Value::Json(metadata.to_string().into_bytes()));
        crate::runtime::join_filter::resolve_runtime_field(&record, &field, Some(table_name), None)
    } else {
        let entity = with_series_tags(db, entity)?;
        resolve_entity_field(&entity, &field, table_name, table_name)
            .map(std::borrow::Cow::into_owned)
    };
    match value? {
        Value::Text(text) => Some(text),
        Value::Json(bytes) => match crate::json::from_slice(&bytes).ok()? {
            crate::json::Value::String(text) => Some(text.into()),
            _ => None,
        },
        _ => None,
    }
}

pub(crate) fn evaluate_vector_filter(
    db: Option<&RedDB>,
    entity: &UnifiedEntity,
    metadata: &crate::storage::Metadata,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let Some(mut record) =
        crate::runtime::record_search::runtime_any_record_from_entity_ref(entity)
    else {
        return Ok(false);
    };
    let metadata = crate::application::entity::metadata_to_json(metadata);
    record.set("metadata", Value::Json(metadata.to_string().into_bytes()));
    crate::runtime::join_filter::evaluate_runtime_filter_result_with_db(
        db,
        &record,
        filter,
        Some(table_name),
        Some(table_alias),
    )
}

pub(crate) fn evaluate_entity_filter_result_with_db(
    db: Option<&RedDB>,
    entity: &UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let document = db.map(|db| crate::runtime::record_search::document_from_text(db, entity));
    let entity = match &document {
        Some(Ok(Some(document))) => document,
        Some(Err(_)) => return Ok(false),
        _ => entity,
    };
    evaluate_readable_entity(db, entity, filter, table_name, table_alias)
}

fn evaluate_readable_entity(
    db: Option<&RedDB>,
    entity: &UnifiedEntity,
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> RedDBResult<bool> {
    let hydrated = match (&entity.data, db) {
        (_, Some(db)) if needs_vector_metadata(entity, filter, table_name) => {
            if entity.id.raw() == 0 {
                return Ok(false);
            }
            let metadata = db
                .store()
                .try_get_metadata(entity.kind.collection(), entity.id, usize::MAX)?
                .unwrap_or_default();
            return evaluate_vector_filter(
                Some(db),
                entity,
                &metadata,
                filter,
                table_name,
                table_alias,
            );
        }
        (EntityData::TimeSeries(_), Some(db)) if reads_field(filter, table_name, "tags") => {
            let Some(entity) = with_series_tags(db, entity) else {
                return Ok(false);
            };
            entity
        }
        _ => std::borrow::Cow::Borrowed(entity),
    };
    let entity = hydrated.as_ref();
    Ok(match filter {
        Filter::Compare { field, op, value } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .map(|candidate| try_compare_runtime_values(candidate.as_ref(), value, *op))
                .transpose()?
                .unwrap_or(false)
        }
        Filter::CompareFields { left, op, right } => {
            let left_val = try_resolve_entity_filter_field(entity, left, table_name, table_alias)?;
            let right_val =
                try_resolve_entity_filter_field(entity, right, table_name, table_alias)?;
            match (left_val, right_val) {
                (Some(l), Some(r)) => try_compare_runtime_values(l.as_ref(), r.as_ref(), *op)?,
                _ => false,
            }
        }
        Filter::Not(inner)
            if db.is_none() || !super::table::runtime_filter_contains_compare_expr(inner) =>
        {
            !evaluate_readable_entity(db, entity, inner, table_name, table_alias)?
        }
        Filter::CompareExpr { .. } | Filter::Not(_) => {
            let exact = crate::runtime::rule_columns::with_exact_names(filter, |field| {
                resolve_entity_field(entity, field, table_name, table_alias).is_some()
            });
            if let Some(admitted) = exact {
                return Ok(admitted);
            }
            let Some(db) = db else { return Ok(true) };
            let table_record = runtime_table_record_from_entity(entity.clone());
            let record = match table_record {
                Some(r) => Some(r),
                None => super::super::record_search_helpers::any_record_from_entity(entity.clone()),
            };
            let Some(record) = record else {
                return Ok(false);
            };
            return super::super::join_filter::evaluate_runtime_filter_result_with_db(
                Some(db),
                &record,
                filter,
                Some(table_name),
                Some(table_alias),
            );
        }
        Filter::And(left, right) => {
            evaluate_readable_entity(db, entity, left, table_name, table_alias)?
                && evaluate_readable_entity(db, entity, right, table_name, table_alias)?
        }
        Filter::Or(left, right) => {
            evaluate_readable_entity(db, entity, left, table_name, table_alias)?
                || evaluate_readable_entity(db, entity, right, table_name, table_alias)?
        }
        Filter::IsNull(field) => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .map(|value| value.as_ref() == &Value::Null)
                .unwrap_or(true)
        }
        Filter::IsNotNull(field) => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .map(|value| value.as_ref() != &Value::Null)
                .unwrap_or(false)
        }
        Filter::In { field, values } => {
            let Some(candidate) =
                try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
            else {
                return Ok(false);
            };
            let mut matched = false;
            for value in values {
                if try_compare_runtime_values(candidate.as_ref(), value, CompareOp::Eq)? {
                    matched = true;
                    break;
                }
            }
            matched
        }
        Filter::Between { field, low, high } => {
            let Some(candidate) =
                try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
            else {
                return Ok(false);
            };
            try_compare_runtime_values(candidate.as_ref(), low, CompareOp::Ge)?
                && try_compare_runtime_values(candidate.as_ref(), high, CompareOp::Le)?
        }
        Filter::Like { field, pattern } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .and_then(|v| runtime_value_text_cow(v.as_ref()))
                .is_some_and(|value| like_matches(value.as_ref(), pattern))
        }
        Filter::StartsWith { field, prefix } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .and_then(|v| runtime_value_text_cow(v.as_ref()))
                .is_some_and(|value| value.starts_with(prefix.as_str()))
        }
        Filter::EndsWith { field, suffix } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .and_then(|v| runtime_value_text_cow(v.as_ref()))
                .is_some_and(|value| value.ends_with(suffix.as_str()))
        }
        Filter::Contains { field, substring } => {
            try_resolve_entity_filter_field(entity, field, table_name, table_alias)?
                .as_ref()
                .is_some_and(|value| runtime_value_contains(value.as_ref(), substring))
        }
    })
}

fn runtime_value_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::Array(values) => values
            .iter()
            .any(|value| runtime_value_contains(value, needle)),
        Value::Json(bytes) => {
            crate::serde_json::from_slice::<crate::serde_json::Value>(bytes)
                .ok()
                .is_some_and(|json| json_value_contains(&json, needle))
                || String::from_utf8_lossy(bytes).contains(needle)
        }
        other => runtime_value_text_cow(other).is_some_and(|value| value.contains(needle)),
    }
}

fn json_value_contains(value: &crate::serde_json::Value, needle: &str) -> bool {
    match value {
        crate::serde_json::Value::Array(values) => values
            .iter()
            .any(|value| json_value_contains(value, needle)),
        crate::serde_json::Value::String(value) => value == needle,
        crate::serde_json::Value::Integer(value) => value.to_string() == needle,
        crate::serde_json::Value::Number(value) => value.to_string() == needle,
        crate::serde_json::Value::Decimal(value) => value == needle,
        crate::serde_json::Value::Bool(value) => value.to_string() == needle,
        crate::serde_json::Value::Null | crate::serde_json::Value::Object(_) => false,
    }
}
