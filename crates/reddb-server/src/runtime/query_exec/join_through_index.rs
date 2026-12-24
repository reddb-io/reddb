//! Read the large table of a join through its index when the other side is small.
//!
//! `SELECT … FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 42`
//! needs one customer and the orders of that customer. The small side is read
//! first, with the conditions that name only its own columns. The values of its
//! join column then name the rows of the other table, as `IN (SELECT …)` does.
//! The join and the complete `WHERE` run on these rows as on every other input,
//! and unchanged rows keep the order of a scan.
//!
//! This only leaves out rows that cannot be in the answer:
//! - Only an inner join, or an outer join whose small side keeps all its rows.
//! - Both join columns have the same kind of type, so an index finds every
//!   equal value.
//! - The conditions compare a column with a value and cannot fail. A row policy
//!   is tested before them.
//! - A condition on `c.note` is not used early when the other table can have a
//!   `note` too. A joined row without a `c.note` shows that other value.
//! - A condition on a bare `region` is used early only if the other table cannot
//!   have a `region`, or if it is the primary key of the first table. A joined
//!   row shows the value of its first table.
//! - A table without `STRICT` can have rows with other columns. After a save it
//!   no longer knows all of them, so it can have any column.
//!
//! In all other cases both sides are read as before.
use super::*;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::runtime::dml_target_scan::snapshot_requires_index_fallback_for;
use crate::runtime::impl_core::{capture_current_snapshot, CurrentSnapshotGuard, SnapshotContext};
use crate::runtime::index_store::{
    value_to_sorted_key, IndexMethodKind, IndexStore, RegisteredIndex,
};
use crate::runtime::record_search::set_source_collection;
use crate::storage::query::planner::{CanonicalLogicalNode, CanonicalPlanner};
use crate::storage::unified::hash_index::HashCandidates;
use reddb_rql::ast::TableSource;
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::{CanonicalKey, DataType};
use std::collections::BTreeMap;

type JoinInputs = (Vec<UnifiedRecord>, Vec<UnifiedRecord>);

/// The most rows of the small side.
const SMALL_SIDE_ROWS_MAX: usize = 1_000;

/// A row through the index costs two to three times what it costs in a scan.
const LARGE_SIDE_SHARE: usize = 5;
const LARGE_SIDE_ROWS_MIN: usize = 1_024;
const LARGE_SIDE_ROWS_MAX: usize = 200_000;

/// The names of the columns that every row has by itself.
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
    db: &'a RedDB,
    table: &'a TableQuery,
    contract: std::sync::Arc<CollectionContract>,
    join_column: &'a str,
    rows: usize,
    /// The condition that this table has of its own, as from a view.
    own: Option<Filter>,
    policy: Option<Filter>,
}

impl<'a> Side<'a> {
    /// `None` if only the normal read is right for this table.
    fn new(
        runtime: &RedDBRuntime,
        db: &'a RedDB,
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
            && table.expand.is_none()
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
        let side = Self {
            db,
            table,
            contract,
            join_column,
            rows,
            own: bound_table_filter(db, table),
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
        if ROW_COLUMNS.contains(&column) {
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

    /// Whether `filter` compares a column of this table with values of its
    /// type. Such a test cannot fail.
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

    /// The conditions to read this side with: its own ones, and the parts of
    /// the `WHERE` that only look at one of its columns.
    fn conditions(&self, filter: Option<&Filter>, other: &Side<'_>, is_first: bool) -> Vec<Filter> {
        let early = filter.into_iter().flat_map(conjuncts).filter(|part| {
            let Some(FieldRef::TableColumn { table, column }) = condition_field(part) else {
                return false;
            };
            self.compares_own_column(part, true)
                && (((is_first || !table.is_empty()) && self.is_primary_key(column))
                    || other.cannot_have(column))
        });
        self.own
            .iter()
            .flat_map(conjuncts)
            .chain(early)
            .cloned()
            .collect()
    }

    /// Every row has a value for its primary key.
    fn is_primary_key(&self, column: &str) -> bool {
        self.contract
            .declared_columns
            .iter()
            .any(|declared| declared.primary_key && declared.name == column)
    }

    /// Whether no row of this table can have a value for `column`.
    fn cannot_have(&self, column: &str) -> bool {
        let same = |name: &str| name.eq_ignore_ascii_case(column);
        if self
            .contract
            .declared_columns
            .iter()
            .any(|declared| same(&declared.name))
        {
            return false;
        }
        let table = self.table.table.as_str();
        if !universal_collection_may_have_fields(self.db, table, &[column.to_string()]) {
            return true;
        }
        // The names of the other columns are complete only while every row is
        // in memory.
        self.db
            .store()
            .get_collection(table)
            .is_some_and(|manager| {
                !manager.has_backing()
                    && !manager.has_observed_row_field(column)
                    && !manager
                        .column_schema()
                        .is_some_and(|names| names.iter().any(|name| same(name)))
                    && !manager
                        .observed_extra_row_fields()
                        .iter()
                        .any(|name| same(name))
            })
    }

    fn rows_max(&self) -> usize {
        (self.rows / LARGE_SIDE_SHARE).clamp(LARGE_SIDE_ROWS_MIN, LARGE_SIDE_ROWS_MAX)
    }
}

/// Whether `name` is the name of `table` in this statement.
fn names(table: &TableQuery, name: &str) -> bool {
    table.alias.as_deref().unwrap_or(&table.table) == name
}

/// In (orders JOIN customers) JOIN regions, a condition on customers.id
/// normally reaches the executor after the first join has read every order.
/// Give that join the same condition. Keep the final check as well.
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
    // The key is always present. A missing value from an optional column
    // could resolve to the same name on the third table instead.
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

/// The parts of `filter` that must all be true.
fn conjuncts(filter: &Filter) -> Box<dyn Iterator<Item = &Filter> + '_> {
    match filter {
        Filter::And(left, right) => Box::new(conjuncts(left).chain(conjuncts(right))),
        other => Box::new(std::iter::once(other)),
    }
}

fn condition_field(filter: &Filter) -> Option<&FieldRef> {
    match filter {
        Filter::Compare { field, .. }
        | Filter::Between { field, .. }
        | Filter::In { field, .. } => Some(field),
        _ => None,
    }
}

fn condition_column(filter: &Filter) -> Option<&str> {
    match condition_field(filter)? {
        FieldRef::TableColumn { column, .. } => Some(column),
        _ => None,
    }
}

fn all_of(filters: impl IntoIterator<Item = Filter>) -> Option<Filter> {
    filters
        .into_iter()
        .reduce(|left, right| Filter::And(Box::new(left), Box::new(right)))
}

/// The index that finds the rows of `table` with one value of `column`.
fn index_of(indexes: &IndexStore, table: &str, column: &str) -> Option<RegisteredIndex> {
    indexes.list_indices(table).into_iter().find(|index| {
        index.columns.first().is_some_and(|first| first == column)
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
    let conditions =
        [0, 1].map(|side| sides[side].conditions(filter.as_ref(), &sides[1 - side], side == 0));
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

/// The different values of the join column, in the type of the other table.
/// `None` if the index cannot find the rows of each of them.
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
            // NULL is equal to nothing.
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

/// The rows of `table` with one of `keys`, through the lookups of `IN`. The
/// caller drops an answer with more than `rows_max` rows.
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
        // The normal read reports what is wrong with an index.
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
    /// Reads the rows that `find` names. `None` if there are too many of them,
    /// or if the indexes are behind the snapshot of the statement.
    fn read_found(
        &self,
        side: &Side<'_>,
        conditions: &[Filter],
        find: impl FnOnce(&str, usize) -> RedDBResult<Option<HashCandidates>>,
    ) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
        let table = side.table.table.as_str();
        let (indexes, snapshot) = (self.indexes, &self.snapshot);
        if !super::super::runtime_indexes_queryable(table, indexes)
            || snapshot_requires_index_fallback_for(snapshot, table)
        {
            tests::why("writer in flight at the start", table);
            return Ok(None);
        }
        let generation = indexes.indexed_mutation_generation_for(table);
        let current = || {
            !indexes.indexed_mutation_active_for(table)
                && generation == indexes.indexed_mutation_generation_for(table)
                && !snapshot
                    .manager
                    .real_writer_of_began_after(&snapshot.snapshot, table)
        };
        if indexes.indexed_mutation_active_for(table) {
            tests::why("index being changed", table);
        } else if !current() {
            tests::why("writer began after the snapshot", table);
        }
        if !current() || !indexes.await_insert_publications(table, Some(&snapshot.snapshot)) {
            return Ok(None);
        }
        let rows_max = side.rows_max();
        let Some(found) = find(table, rows_max)?.filter(|found| found.len() <= rows_max) else {
            tests::why("no answer from the index", table);
            return Ok(None);
        };
        // The order of a scan.
        let mut ids: Vec<_> = found.to_vec();
        ids.sort_unstable();
        ids.dedup();
        // Hidden writers change other tables: the indexes of this one are current.
        let mut current_snapshot = snapshot.clone();
        current_snapshot.requires_index_fallback = false;
        current_snapshot.hidden_writers_only = false;
        let _installed = CurrentSnapshotGuard::install(current_snapshot);
        let rows = self.read(side, conditions, Some(&ids));
        if !current() {
            tests::why("changed during the read", table);
            return Ok(None);
        }
        rows.map(Some)
    }

    /// Reads the rows of `ids`, or of the table, that the row policy and then
    /// `conditions` accept.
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
        // As the scan of a table without conditions does.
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
