use super::*;
use crate::catalog::{CollectionModel, SchemaMode};
use crate::physical::CollectionContract;
use crate::runtime::impl_core::{capture_current_snapshot, CurrentSnapshotGuard, SnapshotContext};
use crate::runtime::index_store::{
    value_to_sorted_key, IndexMethodKind, IndexStore, RegisteredIndex,
};
use crate::runtime::record_search::set_source_collection;
use crate::storage::query::planner::{CanonicalLogicalNode, CanonicalPlanner};
use crate::storage::unified::hash_index::HashCandidates;
use reddb_rql::ast::TableSource;
use reddb_rql::schema_expression::SchemaExpression;
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::{CanonicalKey, DataType};
use std::collections::BTreeMap;

type JoinInputs = (Vec<UnifiedRecord>, Vec<UnifiedRecord>);

const SMALL_SIDE_ROWS_MAX: usize = 1_000;

const LARGE_SIDE_SHARE: usize = 5;
const LARGE_SIDE_ROWS_MIN: usize = 1_024;
const LARGE_SIDE_ROWS_MAX: usize = 200_000;

const ROW_COLUMNS: [&str; 14] = [
    "rid",
    "entity_id",
    "kind",
    "rkind",
    "collection",
    "rcollection",
    "tenant",
    "rtenant",
    "created_at",
    "rcreated_at",
    "updated_at",
    "rupdated_at",
    "red_entity_id",
    "body",
];

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Whole,
    Text,
    Uuid,
    Boolean,
}

fn kind_of_value(value: &Value) -> Option<Kind> {
    match value {
        Value::Integer(_) | Value::BigInt(_) => Some(Kind::Whole),
        Value::Text(_) => Some(Kind::Text),
        Value::Uuid(_) => Some(Kind::Uuid),
        Value::Boolean(_) => Some(Kind::Boolean),
        _ => None,
    }
}

struct Side<'a> {
    table: &'a TableQuery,
    contract: std::sync::Arc<CollectionContract>,
    join_column: &'a str,
    rows: usize,
    own: Option<Filter>,
    policy: Option<Filter>,
}

impl<'a> Side<'a> {
    fn new(
        runtime: &RedDBRuntime,
        db: &RedDB,
        table: &'a TableQuery,
        field: &'a FieldRef,
    ) -> RedDBResult<Option<Self>> {
        let FieldRef::TableColumn {
            table: relation,
            column: join_column,
        } = field
        else {
            return Ok(None);
        };
        let plain = matches!(table.source, None | Some(TableSource::Name(_)))
            && table.as_of.is_none()
            && !table.has_expansion()
            && table.sessionize.is_none()
            && !table.distinct
            && table.distinct_on.is_empty()
            && table.grouping_sets.is_empty()
            && table.group_by.is_empty()
            && table.group_by_exprs.is_empty()
            && table.having.is_none()
            && table.having_expr.is_none()
            && table.order_by.is_empty()
            && table.limit.is_none()
            && table.limit_param.is_none()
            && table.offset.is_none()
            && table.offset_param.is_none()
            && matches!(
                effective_table_projections(table).as_slice(),
                [] | [Projection::All]
            );
        if !plain || !(relation.is_empty() || names(table, relation)) {
            return Ok(None);
        }
        let Some(contract) = db.collection_contract_arc(&table.table) else {
            return Ok(None);
        };
        if contract.declared_model != CollectionModel::TABLE {
            return Ok(None);
        }
        let Some(rows) = db
            .store()
            .get_collection(&table.table)
            .map(|manager| manager.count())
        else {
            return Ok(None);
        };
        let policy = if runtime.is_rls_enabled(&table.table) {
            if crate::runtime::virtual_columns::contract_has_virtual_generated_columns(&contract) {
                return Ok(None);
            }
            match crate::runtime::rls_injection::plain_select_policy(runtime, &table.table)? {
                Some(policy) => Some(policy),
                None => return Ok(None),
            }
        } else {
            None
        };
        let folded = policy.as_ref().and_then(|policy| {
            let policy = TableQuery {
                filter: Some(policy.clone()),
                where_expr: None,
                ..table.clone()
            };
            bound_table_filter(db, &policy)
        });
        let own = bound_table_filter(db, table).and_then(|own| {
            let of_policy = |part: &Filter| {
                let mut parts = folded.iter().flat_map(conjuncts);
                parts.any(|policy| policy == part)
            };
            all_of(conjuncts(&own).filter(|part| !of_policy(part)).cloned())
        });
        let side = Self {
            table,
            contract,
            join_column,
            rows,
            own,
            policy,
        };
        let own_is_plain = side
            .own
            .as_ref()
            .is_none_or(|own| conjuncts(own).all(|part| side.compares_own_column(part, true)));
        Ok(own_is_plain.then_some(side))
    }
    fn kind_of_column(&self, column: &str) -> Option<Kind> {
        let declared = self
            .contract
            .declared_columns
            .iter()
            .find(|declared| declared.name == column)?;
        let is_virtual = |expression: &SchemaExpression| expression.is_virtual();
        if ROW_COLUMNS.contains(&column) || declared.generated.as_ref().is_some_and(is_virtual) {
            return None;
        }
        match reddb_types::knowledge::resolve_type_name(&declared.data_type)? {
            DataType::Integer | DataType::BigInt => Some(Kind::Whole),
            DataType::Text => Some(Kind::Text),
            DataType::Uuid => Some(Kind::Uuid),
            DataType::Boolean => Some(Kind::Boolean),
            _ => None,
        }
    }
    fn compares_own_column(&self, filter: &Filter, unqualified: bool) -> bool {
        let compares = |field: &FieldRef, values: &[&Value]| {
            let FieldRef::TableColumn { table, column } = field else {
                return false;
            };
            if !(names(self.table, table) || (unqualified && table.is_empty())) {
                return false;
            }
            let kind = self.kind_of_column(column);
            kind.is_some() && values.iter().all(|value| kind_of_value(value) == kind)
        };
        match filter {
            Filter::Compare { field, value, .. } => compares(field, &[value]),
            Filter::Between { field, low, high } => compares(field, &[low, high]),
            Filter::In { field, values } => {
                !values.is_empty() && compares(field, &values.iter().collect::<Vec<_>>())
            }
            _ => false,
        }
    }
    fn conditions(&self, filter: Option<&Filter>, other: &Side<'_>) -> Vec<Filter> {
        let early = filter.into_iter().flat_map(conjuncts).filter(|part| {
            self.compares_own_column(part, false)
                && condition_column(part).is_some_and(|column| self.is_only_here(column, other))
        });
        self.own
            .iter()
            .flat_map(conjuncts)
            .chain(early)
            .cloned()
            .collect()
    }
    fn is_only_here(&self, column: &str, other: &Side<'_>) -> bool {
        let key = |declared: &crate::physical::DeclaredColumnContract| {
            declared.primary_key && declared.name == column
        };
        self.contract.declared_columns.iter().any(key)
            || (other.contract.schema_mode == SchemaMode::Strict
                && !other
                    .contract
                    .declared_columns
                    .iter()
                    .any(|declared| declared.name.eq_ignore_ascii_case(column)))
    }
    fn rows_max(&self) -> usize {
        (self.rows / LARGE_SIDE_SHARE).clamp(LARGE_SIDE_ROWS_MIN, LARGE_SIDE_ROWS_MAX)
    }
}

fn names(table: &TableQuery, name: &str) -> bool {
    table.alias.as_deref().unwrap_or(&table.table) == name
}

pub(super) fn copy_inner_key_condition(runtime: &RedDBRuntime, db: &RedDB, query: &mut JoinQuery) {
    #[cfg(test)]
    if tests::OFF.get() {
        return;
    }
    let Some(
        filter @ Filter::Compare {
            field: FieldRef::TableColumn { table, column },
            op: CompareOp::Eq,
            value,
        },
    ) = query.filter.as_ref()
    else {
        return;
    };
    let (QueryExpr::Join(inner), QueryExpr::Table(last)) =
        (query.left.as_mut(), query.right.as_ref())
    else {
        return;
    };
    let (QueryExpr::Table(left), QueryExpr::Table(right)) =
        (inner.left.as_ref(), inner.right.as_ref())
    else {
        return;
    };
    if table.is_empty()
        || names(last, table)
        || names(left, table) == names(right, table)
        || !matches!(query.join_type, JoinType::Inner)
        || !matches!(inner.join_type, JoinType::Inner)
        || query.lateral
        || inner.lateral
        || !query.using_columns.is_empty()
        || !inner.using_columns.is_empty()
        || inner.filter.is_some()
        || !inner.group_by.is_empty()
        || inner.having.is_some()
        || !inner.order_by.is_empty()
        || inner.limit.is_some()
        || inner.offset.is_some()
        || inner.limit_param.is_some()
        || inner.offset_param.is_some()
        || !matches!(
            effective_join_projections(inner).as_slice(),
            [] | [Projection::All]
        )
        || crate::runtime::masking::any_active_masking()
        || [left, right, last].iter().any(|source| {
            !matches!(source.source, None | Some(TableSource::Name(_)))
                || runtime.is_rls_enabled(&source.table)
        })
    {
        return;
    }
    let source = if names(left, table) { left } else { right };
    let Some(contract) = db.collection_contract_arc(&source.table) else {
        return;
    };
    if contract.declared_model == CollectionModel::TABLE
        && !ROW_COLUMNS.contains(&column.as_str())
        && kind_of_value(value) == Some(Kind::Whole)
        && contract.declared_columns.iter().any(|c| {
            c.primary_key
                && c.name == *column
                && matches!(
                    reddb_types::knowledge::resolve_type_name(&c.data_type),
                    Some(DataType::Integer | DataType::BigInt)
                )
        })
    {
        inner.filter = Some(filter.clone());
    }
}

fn conjuncts(filter: &Filter) -> Box<dyn Iterator<Item = &Filter> + '_> {
    match filter {
        Filter::And(left, right) => Box::new(conjuncts(left).chain(conjuncts(right))),
        other => Box::new(std::iter::once(other)),
    }
}

fn condition_column(filter: &Filter) -> Option<&str> {
    match filter {
        Filter::Compare { field, .. }
        | Filter::Between { field, .. }
        | Filter::In { field, .. } => match field {
            FieldRef::TableColumn { column, .. } => Some(column),
            _ => None,
        },
        _ => None,
    }
}

fn all_of(filters: impl IntoIterator<Item = Filter>) -> Option<Filter> {
    filters
        .into_iter()
        .reduce(|left, right| Filter::And(Box::new(left), Box::new(right)))
}

fn index_of(indexes: &IndexStore, table: &str, column: &str) -> Option<RegisteredIndex> {
    indexes.list_indices(table).into_iter().find(|index| {
        !index.is_partial()
            && index.columns.first().is_some_and(|first| first == column)
            && (index.method == IndexMethodKind::BTree
                || (index.method == IndexMethodKind::Hash && index.columns.len() == 1))
    })
}

pub(super) fn try_inputs(
    runtime: &RedDBRuntime,
    node: &CanonicalLogicalNode,
    query: &JoinQuery,
    join_type: &JoinType,
    fields: [&FieldRef; 2],
) -> RedDBResult<Option<JoinInputs>> {
    #[cfg(test)]
    if tests::OFF.get() {
        return Ok(None);
    }
    let sources = [query.left.as_ref(), query.right.as_ref()];
    let [QueryExpr::Table(left), QueryExpr::Table(right)] = sources else {
        return Ok(None);
    };
    let may_be_small = match join_type {
        JoinType::Inner => [true, true],
        JoinType::LeftOuter => [true, false],
        JoinType::RightOuter => [false, true],
        JoinType::FullOuter | JoinType::Cross => return Ok(None),
    };
    let indexes = runtime.index_store_ref();
    let tables = [left, right];
    let has_index = [0, 1].map(|side| match fields[side] {
        FieldRef::TableColumn { column, .. } => {
            index_of(indexes, &tables[side].table, column).is_some()
        }
        _ => false,
    });
    if !(may_be_small[0] && has_index[1] || may_be_small[1] && has_index[0])
        || names(left, right.alias.as_deref().unwrap_or(&right.table))
        || crate::runtime::function_budget::stored_function_active()
    {
        return Ok(None);
    }
    let Some(snapshot) = capture_current_snapshot() else {
        return Ok(None);
    };
    if snapshot.branch.is_some() || snapshot.serializable_reader.is_some() {
        return Ok(None);
    }
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let (Some(left), Some(right)) = (
        Side::new(runtime, db, left, fields[0])?,
        Side::new(runtime, db, right, fields[1])?,
    ) else {
        return Ok(None);
    };
    let sides = [left, right];
    let [kind, other_kind] = [0, 1].map(|side| sides[side].kind_of_column(sides[side].join_column));
    let Some(kind) = kind.filter(|kind| Some(*kind) == other_kind && *kind != Kind::Boolean) else {
        return Ok(None);
    };
    let filter = bind_join_filter(db, query)?;
    let conditions = [0, 1].map(|side| sides[side].conditions(filter.as_ref(), &sides[1 - side]));
    let has_seek = |side: usize| {
        conditions[side].iter().any(|condition| {
            let equal = matches!(
                condition,
                Filter::Compare {
                    op: CompareOp::Eq,
                    ..
                } | Filter::In { .. }
            );
            equal
                && condition_column(condition).is_some_and(|column| {
                    index_of(indexes, &sides[side].table.table, column).is_some()
                })
        })
    };
    let small = [0, 1]
        .into_iter()
        .filter(|&side| {
            may_be_small[side]
                && has_index[1 - side]
                && (!conditions[side].is_empty() || sides[side].rows <= SMALL_SIDE_ROWS_MAX)
        })
        .min_by_key(|&side| (!has_seek(side), sides[side].rows));
    let Some(small) = small else {
        return Ok(None);
    };
    let large = 1 - small;
    let reader = Reader {
        db,
        indexes,
        snapshot,
    };
    let small_rows = match all_of(conditions[small].iter().cloned()) {
        Some(condition) => {
            let side = &sides[small];
            let found = reader.read_found(side, &conditions[small], |table, _| {
                super::super::expression_residual::candidates(&condition, table, indexes, true)
            })?;
            match found {
                Some(rows) => rows,
                None => reader.read(side, &conditions[small], None)?,
            }
        }
        None => {
            execute_runtime_canonical_expr_node(runtime, &node.children[small], sources[small])?
        }
    };
    let keys = join_keys(
        &sides[small],
        fields[small],
        kind,
        &small_rows,
        &sides[large],
    );
    let large_rows = match keys {
        Some(keys) => {
            let side = &sides[large];
            let own: Vec<_> = side.own.iter().flat_map(conjuncts).cloned().collect();
            reader.read_found(side, &own, |table, rows_max| {
                rows_with_keys(indexes, table, side.join_column, &keys, rows_max)
            })?
        }
        None => None,
    };
    let large_rows = match large_rows {
        Some(rows) => {
            #[cfg(test)]
            tests::READS.set(tests::READS.get() + 1);
            tracing::debug!(
                table = sides[large].table.table,
                small = small_rows.len(),
                rows = rows.len(),
                "join through the index of the join column"
            );
            rows
        }
        None => {
            execute_runtime_canonical_expr_node(runtime, &node.children[large], sources[large])?
        }
    };
    Ok(Some(if small == 0 {
        (small_rows, large_rows)
    } else {
        (large_rows, small_rows)
    }))
}

fn join_keys(
    small: &Side<'_>,
    field: &FieldRef,
    kind: Kind,
    rows: &[UnifiedRecord],
    large: &Side<'_>,
) -> Option<BTreeMap<CanonicalKey, Value>> {
    if rows.len() > SMALL_SIDE_ROWS_MAX {
        return None;
    }
    let is_bigint = large.contract.declared_columns.iter().any(|declared| {
        declared.name == large.join_column
            && reddb_types::knowledge::resolve_type_name(&declared.data_type)
                == Some(DataType::BigInt)
    });
    let mut keys = BTreeMap::new();
    for row in rows {
        let value = resolve_runtime_field(
            row,
            field,
            Some(&small.table.table),
            small.table.alias.as_deref(),
        );
        let value = match value {
            None | Some(Value::Null) => continue,
            Some(value) if kind_of_value(&value) == Some(kind) => value,
            Some(_) => return None,
        };
        let value = match value {
            Value::Integer(number) | Value::BigInt(number) if is_bigint => Value::BigInt(number),
            Value::BigInt(number) => Value::Integer(number),
            other => other,
        };
        keys.insert(value_to_sorted_key(&value)?, value);
    }
    Some(keys)
}

fn rows_with_keys(
    indexes: &IndexStore,
    table: &str,
    column: &str,
    keys: &BTreeMap<CanonicalKey, Value>,
    rows_max: usize,
) -> RedDBResult<Option<HashCandidates>> {
    if keys.is_empty() {
        return Ok(Some(Vec::new().into()));
    }
    let list = Filter::In {
        field: FieldRef::column("", column),
        values: keys.values().cloned().collect(),
    };
    if let Some(found) = indexes.paged_btree_wide_lookup(table, &list)? {
        return Ok(Some(found));
    }
    let sorted = keys.keys().cloned().collect();
    let limit = rows_max.saturating_add(1);
    if let Some(found) = indexes.sorted_in_candidates(table, column, sorted, limit, None)? {
        return Ok(Some(found));
    }
    let Some(index) = indexes.find_hash_index_for_column(table, column) else {
        return Ok(None);
    };
    let name = index.hash_lookup_name();
    let mut found = Vec::new();
    for value in keys.values() {
        let Some(key) = super::super::helpers::hash_lookup_key(value) else {
            return Ok(None);
        };
        let Ok(rows) = indexes.hash_lookup(table, &name, key.as_ref()) else {
            return Ok(None);
        };
        found.extend_from_slice(&rows);
        if found.len() > rows_max {
            break;
        }
    }
    Ok(Some(found.into()))
}

struct Reader<'a> {
    db: &'a RedDB,
    indexes: &'a IndexStore,
    snapshot: SnapshotContext,
}

impl Reader<'_> {
    fn read_found(
        &self,
        side: &Side<'_>,
        conditions: &[Filter],
        find: impl FnOnce(&str, usize) -> RedDBResult<Option<HashCandidates>>,
    ) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
        let table = side.table.table.as_str();
        let (indexes, snapshot) = (self.indexes, &self.snapshot);
        if !super::super::runtime_indexes_queryable(table, indexes)
            || snapshot.index_is_behind(table)
        {
            return Ok(None);
        }
        let generation = indexes.indexed_mutation_generation_for(table);
        let current = || {
            !indexes.indexed_mutation_active_for(table)
                && generation == indexes.indexed_mutation_generation_for(table)
                && !snapshot.writer_began_after(table)
        };
        if !current() || !indexes.await_insert_publications(table, Some(&snapshot.snapshot)) {
            return Ok(None);
        }
        let rows_max = side.rows_max();
        let Some(found) = find(table, rows_max)?.filter(|found| found.len() <= rows_max) else {
            return Ok(None);
        };
        let mut ids: Vec<_> = found.to_vec();
        ids.sort_unstable();
        ids.dedup();
        let mut current_snapshot = snapshot.clone();
        current_snapshot.requires_index_fallback = false;
        current_snapshot.hidden_writers_only = false;
        let _installed = CurrentSnapshotGuard::install(current_snapshot);
        let rows = self.read(side, conditions, Some(&ids));
        if !current() {
            return Ok(None);
        }
        rows.map(Some)
    }
    fn read(
        &self,
        side: &Side<'_>,
        conditions: &[Filter],
        ids: Option<&[EntityId]>,
    ) -> RedDBResult<Vec<UnifiedRecord>> {
        let query = TableQuery {
            filter: all_of(side.policy.iter().chain(conditions).cloned()),
            where_expr: None,
            ..side.table.clone()
        };
        let planner = CanonicalPlanner::new(self.db);
        let plan = match ids {
            Some(ids) => planner.build_over_candidates(&query, ids.len()),
            None => planner.build(&QueryExpr::Table(query.clone())),
        };
        let table_name = query.table.as_str();
        let context = RuntimeTableExecutionContext {
            query: &query,
            table_name,
            table_alias: query.alias.as_deref().unwrap_or(table_name),
            candidate_ids: ids,
        };
        let mut rows = execute_runtime_canonical_table_node(self.db, &plan.root, &context)?;
        if side.own.is_none() && side.policy.is_none() {
            for row in &mut rows {
                set_source_collection(row, table_name);
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
#[path = "join_through_index_tests.rs"]
mod tests;
