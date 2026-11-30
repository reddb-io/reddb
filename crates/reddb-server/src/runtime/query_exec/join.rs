//! Join query executor.
//!
//! Handles INNER/LEFT/RIGHT/FULL joins across the canonical plan tree,
//! plus filter/sort/projection passes on join results. Split out of
//! `query_exec.rs` to isolate the ~580-line join code from the rest
//! of the table-scan executor.
//!
//! Uses `use super::*;` to inherit everything query_exec.rs already
//! imports from the runtime module. Public entry point is
//! [`execute_runtime_join_query`].

use super::super::*;
use super::aggregate::NativeAggregateHost;
use super::*;
use crate::runtime::record_search::{JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS};
use reddb_engine::query::labels::projection_name;
use reddb_engine::query::runtime::aggregation::{
    aggregate_projection_result_with_host, base_function_name, CompiledAggPlan, ProjSlot,
    SlottedAggState,
};
use reddb_rql::sql_lowering::{effective_join_filter, effective_join_projections};

pub(crate) fn execute_runtime_join_query(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<UnifiedResult> {
    let records = execute_runtime_canonical_join_query(runtime, query)?;
    let effective_projections = effective_join_projections(query);
    let columns = projected_columns(&records, &effective_projections);

    Ok(UnifiedResult {
        columns,
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    })
}

pub(crate) fn execute_runtime_canonical_join_query(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    validate_projection_functions(&query.return_items)?;
    let db = &runtime.inner.db;
    let plan = CanonicalPlanner::new(db).build(&QueryExpr::Join(query.clone()));
    execute_runtime_canonical_join_node(runtime, &plan.root, query)
}

pub(crate) fn execute_runtime_canonical_join_node(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db = &runtime.inner.db;
    let (left_table_name, left_table_alias, right_table_name, right_table_alias) =
        runtime_join_table_context(query);

    match node.operator.as_str() {
        "filter" => {
            let mut records = execute_runtime_canonical_join_child(runtime, node, query)?;
            if let Some(filter) = effective_join_filter(query).as_ref() {
                records.retain(|record| {
                    evaluate_runtime_join_filter_with_db(
                        Some(db),
                        record,
                        filter,
                        left_table_name,
                        left_table_alias,
                        right_table_name,
                        right_table_alias,
                    )
                });
            }
            Ok(records)
        }
        "join_aggregate" => {
            let projections = effective_join_projections(query);
            let arguments = join_aggregate_arguments(&projections)?;
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            aggregate_join_records(db, &projections, &arguments, &records)
        }
        "sort" | "document_sort" | "entity_sort" => {
            let mut records = execute_runtime_canonical_join_child(runtime, node, query)?;
            if !query.order_by.is_empty() {
                records.sort_by(|left, right| {
                    compare_runtime_join_order_with_db(
                        Some(db),
                        left,
                        right,
                        &query.order_by,
                        left_table_name,
                        left_table_alias,
                        right_table_name,
                        right_table_alias,
                    )
                });
            } else if node.operator == "entity_sort" {
                records.sort_by(compare_runtime_ranked_records);
            }
            Ok(records)
        }
        "offset" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let offset = query.offset.unwrap_or(0) as usize;
            Ok(records.into_iter().skip(offset).collect())
        }
        "limit" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let limit = query.limit.map(|value| value as usize);
            Ok(match limit {
                Some(limit) => records.into_iter().take(limit).collect(),
                None => records,
            })
        }
        "projection" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let effective_projections = effective_join_projections(query);
            records
                .iter()
                .map(|record| {
                    project_runtime_join_record_with_db(
                        Some(db),
                        record,
                        &effective_projections,
                        left_table_name,
                        left_table_alias,
                        right_table_name,
                        right_table_alias,
                    )
                })
                .collect()
        }
        "join" => execute_runtime_canonical_join_base(
            runtime,
            node,
            query,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        ),
        other => Err(RedDBError::Query(format!(
            "unsupported canonical join operator {other}"
        ))),
    }
}

fn join_aggregate_arguments(projections: &[Projection]) -> RedDBResult<Vec<Option<&Projection>>> {
    projections
        .iter()
        .map(|projection| match projection {
            Projection::Function(name, args) => match (base_function_name(name), args.as_slice()) {
                ("COUNT", [Projection::All]) => Ok(None),
                (
                    "SUM" | "AVG",
                    [argument @ Projection::Field(FieldRef::TableColumn { .. }, _)],
                ) => Ok(Some(argument)),
                ("SUM" | "AVG", [argument @ Projection::Column(value)])
                    if value.starts_with("LIT:") =>
                {
                    Ok(Some(argument))
                }
                _ => Err(RedDBError::Query(
                    "join aggregates support COUNT(*) and SUM or AVG of a column or literal".into(),
                )),
            },
            _ => Err(RedDBError::Query(
                "join aggregates support COUNT(*) and SUM or AVG of a column or literal".into(),
            )),
        })
        .collect()
}

fn aggregate_join_records(
    db: &RedDB,
    projections: &[Projection],
    arguments: &[Option<&Projection>],
    records: &[UnifiedRecord],
) -> RedDBResult<Vec<UnifiedRecord>> {
    let plan = CompiledAggPlan::compile(projections).ok_or_else(|| {
        RedDBError::Query("join aggregate projections are too deeply nested".into())
    })?;
    let mut state = SlottedAggState::new(&plan);
    state.count = records.len() as u64;
    let mut sensitive = vec![false; projections.len()];
    let numeric_records = if arguments.iter().any(Option::is_some) {
        records
    } else {
        &[]
    };
    for record in numeric_records {
        let inputs = [JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS].map(|key| {
            match record.get(key) {
                Some(Value::Array(values)) => values.as_slice(),
                _ => &[],
            }
        });
        for (index, (slot, argument)) in plan.proj_slots.iter().zip(arguments).enumerate() {
            let Some(argument) = argument else { continue };
            let value = if matches!(argument, Projection::Field(..)) {
                inputs
                    .iter()
                    .filter_map(|values| values.get(index))
                    .find(|value| !value.is_null())
                    .cloned()
            } else {
                super::super::join_filter::try_eval_projection_value_with_db(
                    Some(db),
                    argument,
                    record,
                )?
            };
            let Some(value) = value else { continue };
            sensitive[index] |= matches!(&value, Value::Secret(_));
            if matches!(slot, ProjSlot::Shared) {
                continue;
            }
            if let Some(value) = super::super::join_filter::try_secret_runtime_input(value)? {
                state.accumulate(&NativeAggregateHost, slot, value);
            }
        }
    }

    let mut result = UnifiedRecord::new();
    for (index, projection) in projections.iter().enumerate() {
        let (_, value) =
            aggregate_projection_result_with_host(&NativeAggregateHost, projection, &state, &plan)
                .expect("validated join aggregate has a result slot");
        let value = if sensitive[index] {
            super::super::execution_context::secret_query_output(value)?
        } else {
            value
        };
        result.set(&projection_name(projection), value);
    }
    Ok(vec![result])
}

fn attach_join_aggregate_columns(
    arguments: &[Option<&Projection>],
    db: &RedDB,
    mut inputs: [(&mut [UnifiedRecord], Option<&str>, Option<&str>); 2],
) -> RedDBResult<()> {
    let contracts = inputs
        .each_ref()
        .map(|(_, name, _)| name.and_then(|name| db.collection_contract_arc(name)));
    let mut bound = [vec![None; arguments.len()], vec![None; arguments.len()]];
    for (index, argument) in arguments.iter().enumerate() {
        let Some(Projection::Field(FieldRef::TableColumn { table, column }, _)) = argument else {
            continue;
        };
        let has_column = |side: usize| {
            contracts[side].as_ref().is_some_and(|contract| {
                contract
                    .declared_columns
                    .iter()
                    .any(|declared| declared.name == *column)
            }) || inputs[side]
                .0
                .iter()
                .any(|record| record.contains_column(column))
        };
        let matching = if table.is_empty() {
            std::array::from_fn(has_column)
        } else {
            inputs
                .each_ref()
                .map(|(_, name, alias)| runtime_table_context_matches(table, *name, *alias))
        };
        let side = match matching {
            [true, false] => 0,
            [false, true] => 1,
            [true, true] => {
                return Err(RedDBError::Query(format!(
                    "join aggregate column {column} is ambiguous"
                )))
            }
            [false, false] => {
                return Err(RedDBError::Query(format!(
                    "join aggregate column {column} does not exist"
                )))
            }
        };
        if contracts[side]
            .as_ref()
            .is_some_and(|contract| !contract.declared_columns.is_empty())
            && !has_column(side)
        {
            return Err(RedDBError::Query(format!(
                "join aggregate column {column} does not exist"
            )));
        }
        bound[side][index] = Some(column.as_str());
    }
    // Carry each source's inputs separately. An absent outer-join source
    // contributes NULL even when the other source has a column of the same name.
    let keys = [JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS];
    for (side, (records, _, _)) in inputs.iter_mut().enumerate() {
        let has_inputs = bound[side].iter().any(Option::is_some);
        for record in records.iter_mut() {
            if keys.iter().any(|key| record.contains_column(key)) {
                return Err(RedDBError::Query(
                    "join input uses a reserved aggregate column".into(),
                ));
            }
            let values = if has_inputs {
                bound[side]
                    .iter()
                    .map(|column| {
                        column
                            .and_then(|column| record.get(column))
                            .cloned()
                            .unwrap_or(Value::Null)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            record.set(keys[side], Value::Array(values));
        }
    }
    Ok(())
}

pub(crate) fn execute_runtime_canonical_join_base(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &JoinQuery,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    if node.children.len() != 2 {
        return Err(RedDBError::Query(
            "canonical join operator must contain exactly two child plans".to_string(),
        ));
    }

    let join_type = canonical_join_type(node)?;
    let left_join_field = canonical_join_field(node, "left_field")?;
    let right_join_field = canonical_join_field(node, "right_field")?;
    let join_strategy = canonical_join_strategy(node)?;

    let synthetic_left_query;
    let left_query = match query.left.as_ref() {
        QueryExpr::Table(table) => table,
        QueryExpr::Join(_) => {
            synthetic_left_query = TableQuery::new("");
            &synthetic_left_query
        }
        _ => {
            return Err(RedDBError::Query(
                "runtime joins currently require a table expression on the left side".to_string(),
            ))
        }
    };

    let mut left_records =
        execute_runtime_canonical_expr_node(runtime, &node.children[0], query.left.as_ref())?;

    let mut right_records =
        execute_runtime_canonical_expr_node(runtime, &node.children[1], query.right.as_ref())?;

    let projections = effective_join_projections(query);
    if has_aggregate_projections(&projections) {
        let arguments = join_aggregate_arguments(&projections)?;
        if arguments.iter().any(Option::is_some) {
            attach_join_aggregate_columns(
                &arguments,
                &runtime.inner.db,
                [
                    (&mut left_records, left_table_name, left_table_alias),
                    (&mut right_records, right_table_name, right_table_alias),
                ],
            )?;
        }
    }
    // Auto-upgrade to hash join for large datasets
    let join_strategy = if matches!(join_strategy, CanonicalJoinStrategy::NestedLoop)
        && left_records.len() * right_records.len() > 10_000
    {
        CanonicalJoinStrategy::HashJoin
    } else {
        join_strategy
    };

    match join_strategy {
        CanonicalJoinStrategy::IndexedNestedLoop => execute_runtime_indexed_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
        ),
        CanonicalJoinStrategy::HashJoin => execute_runtime_hash_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
        ),
        CanonicalJoinStrategy::NestedLoop => execute_runtime_full_scan_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
        ),
        CanonicalJoinStrategy::GraphLookupJoin => execute_runtime_graph_lookup_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
        ),
    }
}

pub(crate) fn execute_runtime_canonical_join_child(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let child = node.children.first().ok_or_else(|| {
        RedDBError::Query(format!(
            "canonical join operator {} is missing its child plan",
            node.operator
        ))
    })?;
    execute_runtime_canonical_join_node(runtime, child, query)
}

pub(crate) fn runtime_join_table_context(
    query: &JoinQuery,
) -> (Option<&str>, Option<&str>, Option<&str>, Option<&str>) {
    let (left_table_name, left_table_alias) = match query.left.as_ref() {
        QueryExpr::Table(table) => (
            Some(table.table.as_str()),
            Some(table.alias.as_deref().unwrap_or(table.table.as_str())),
        ),
        _ => (None, None),
    };
    let (right_table_name, right_table_alias) = match query.right.as_ref() {
        QueryExpr::Table(table) => (
            Some(table.table.as_str()),
            Some(table.alias.as_deref().unwrap_or(table.table.as_str())),
        ),
        QueryExpr::Graph(graph) => (Some("graph"), graph.alias.as_deref().or(Some("graph"))),
        QueryExpr::Path(path) => (Some("path"), path.alias.as_deref().or(Some("path"))),
        QueryExpr::Vector(vector) => (Some("vector"), vector.alias.as_deref().or(Some("vector"))),
        QueryExpr::Hybrid(hybrid) => (Some("hybrid"), hybrid.alias.as_deref().or(Some("hybrid"))),
        QueryExpr::Join(_) => (Some("join"), Some("join")),
        QueryExpr::Insert(_)
        | QueryExpr::Update(_)
        | QueryExpr::Delete(_)
        | QueryExpr::CreateTable(_)
        | QueryExpr::CreateCollection(_)
        | QueryExpr::CreateVector(_)
        | QueryExpr::DropTable(_)
        | QueryExpr::DropGraph(_)
        | QueryExpr::DropVector(_)
        | QueryExpr::DropDocument(_)
        | QueryExpr::DropKv(_)
        | QueryExpr::DropCollection(_)
        | QueryExpr::Truncate(_)
        | QueryExpr::AlterTable(_)
        | QueryExpr::CreateVcsRef(_)
        | QueryExpr::DropVcsRef(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::CreateIndex(_)
        | QueryExpr::DropIndex(_)
        | QueryExpr::ProbabilisticCommand(_)
        | QueryExpr::Ask(_)
        | QueryExpr::SetConfig { .. }
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::SetTenant(_)
        | QueryExpr::ShowTenant
        | QueryExpr::CreateTimeSeries(_)
        | QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
        | QueryExpr::DropTimeSeries(_)
        | QueryExpr::CreateQueue(_)
        | QueryExpr::AlterQueue(_)
        | QueryExpr::DropQueue(_)
        | QueryExpr::QueueSelect(_)
        | QueryExpr::QueueCommand(_)
        | QueryExpr::KvCommand(_)
        | QueryExpr::ConfigCommand(_)
        | QueryExpr::CreateTree(_)
        | QueryExpr::DropTree(_)
        | QueryExpr::TreeCommand(_)
        | QueryExpr::ExplainAlter(_)
        | QueryExpr::TransactionControl(_)
        | QueryExpr::MaintenanceCommand(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
        | QueryExpr::CopyFrom(_)
        | QueryExpr::CreateView(_)
        | QueryExpr::DropView(_)
        | QueryExpr::RefreshMaterializedView(_)
        | QueryExpr::CreatePolicy(_)
        | QueryExpr::DropPolicy(_)
        | QueryExpr::CreateServer(_)
        | QueryExpr::DropServer(_)
        | QueryExpr::CreateForeignTable(_)
        | QueryExpr::DropForeignTable(_)
        | QueryExpr::Grant(_)
        | QueryExpr::Revoke(_)
        | QueryExpr::AlterUser(_)
        | QueryExpr::CreateUser(_)
        | QueryExpr::CreateIamPolicy { .. }
        | QueryExpr::DropIamPolicy { .. }
        | QueryExpr::AttachPolicy { .. }
        | QueryExpr::DetachPolicy { .. }
        | QueryExpr::ShowPolicies { .. }
        | QueryExpr::ShowEffectivePermissions { .. }
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_)
        | QueryExpr::SimulatePolicy { .. }
        | QueryExpr::LintPolicy { .. }
        | QueryExpr::MigratePolicyMode { .. }
        | QueryExpr::CreateMigration(_)
        | QueryExpr::ApplyMigration(_)
        | QueryExpr::RollbackMigration(_)
        | QueryExpr::ExplainMigration(_)
        | QueryExpr::EventsBackfill(_)
        | QueryExpr::EventsBackfillStatus { .. } => (None, None),
        _ => (None, None),
    };

    (
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
}

pub(crate) fn resolve_runtime_join_field(
    record: &UnifiedRecord,
    field: &FieldRef,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> Option<Value> {
    match field {
        FieldRef::TableColumn { table, column } if !table.is_empty() => {
            let matches_left =
                runtime_table_context_matches(table.as_str(), left_table_name, left_table_alias);
            let matches_right =
                runtime_table_context_matches(table.as_str(), right_table_name, right_table_alias);
            // Numeric aggregates carry source presence through null extension,
            // so a qualified WHERE field cannot fall through to the other side.
            let left_present = record.contains_column(JOIN_LEFT_AGGREGATE_INPUTS);
            let right_present = record.contains_column(JOIN_RIGHT_AGGREGATE_INPUTS);
            if (matches_left && right_present && !left_present)
                || (matches_right && left_present && !right_present)
            {
                return None;
            }
            if let Some(value) = record.get(format!("{table}.{column}").as_str()) {
                return Some(value.clone());
            }

            if !(matches_left || matches_right) {
                if left_table_name.is_none() && left_table_alias.is_none() {
                    if let Some(value) = record.get(column.as_str()) {
                        return Some(value.clone());
                    }
                }
                return None;
            }

            record
                .get(column.as_str())
                .cloned()
                .or_else(|| resolve_runtime_document_path(record, column))
        }
        _ => resolve_runtime_field(record, field, None, None),
    }
}

pub(crate) fn project_runtime_join_record(
    source: &UnifiedRecord,
    projections: &[Projection],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> UnifiedRecord {
    project_runtime_join_record_with_db(
        None,
        source,
        projections,
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
    .unwrap_or_else(|_| UnifiedRecord::new())
}

pub(crate) fn project_runtime_join_record_with_db(
    db: Option<&RedDB>,
    source: &UnifiedRecord,
    projections: &[Projection],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> RedDBResult<UnifiedRecord> {
    let select_all = projections.is_empty()
        || projections
            .iter()
            .any(|item| matches!(item, Projection::All));
    let mut record = UnifiedRecord::new();
    record.nodes = source.nodes.clone();
    record.edges = source.edges.clone();
    record.paths = source.paths.clone();
    record.vector_results = source.vector_results.clone();

    if select_all {
        for key in visible_value_keys(source) {
            if let Some(value) = source.get(key.as_str()) {
                let cloned = value.clone();
                record.set_arc(std::sync::Arc::from(key), cloned);
            }
        }
    }

    for projection in projections {
        if matches!(projection, Projection::All) {
            continue;
        }

        let label = projection_name(projection);
        let sensitive =
            super::super::join_filter::projection_uses_secret(projection, source, None, None);
        let value = match projection {
            Projection::Function(_, _) | Projection::Expression(_, _) if sensitive => {
                super::super::join_filter::project_runtime_record_with_db(
                    db,
                    source,
                    std::slice::from_ref(projection),
                    None,
                    None,
                    false,
                    false,
                )?
                .get(&label)
                .cloned()
            }
            Projection::Column(column) | Projection::Alias(column, _) => source
                .get(column.as_str())
                .cloned()
                .or_else(|| resolve_runtime_document_path(source, column)),
            Projection::Field(field, _) => resolve_runtime_join_field(
                source,
                field,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            ),
            Projection::Expression(filter, _) => {
                Some(Value::Boolean(evaluate_runtime_join_filter_with_db(
                    db,
                    source,
                    filter,
                    left_table_name,
                    left_table_alias,
                    right_table_name,
                    right_table_alias,
                )))
            }
            Projection::Function(name, args) => {
                super::super::join_filter::evaluate_scalar_function_with_db(db, name, args, source)
            }
            Projection::All => None,
            Projection::Window { .. } => None,
        };

        let value = value.unwrap_or(Value::Null);
        let value = if sensitive {
            super::super::execution_context::secret_query_output(value)?
        } else {
            value
        };
        record.set_arc(std::sync::Arc::from(label), value);
    }

    Ok(record)
}

pub(crate) fn evaluate_runtime_join_filter(
    record: &UnifiedRecord,
    filter: &Filter,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> bool {
    evaluate_runtime_join_filter_with_db(
        None,
        record,
        filter,
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
}

pub(crate) fn evaluate_runtime_join_filter_with_db(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> bool {
    match filter {
        Filter::Compare { field, op, value } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(|candidate| evaluate_metadata_field_compare(field, candidate, *op, value))
        .or_else(|| {
            resolve_runtime_join_field(
                record,
                field,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            )
            .as_ref()
            .map(|candidate| compare_runtime_values(candidate, value, *op))
        })
        .unwrap_or(false),
        Filter::CompareFields { left, op, right } => {
            let left_val = resolve_runtime_join_field(
                record,
                left,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            let right_val = resolve_runtime_join_field(
                record,
                right,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            match (left_val, right_val) {
                (Some(l), Some(r)) => compare_runtime_values(&l, &r, *op),
                _ => false,
            }
        }
        Filter::CompareExpr { lhs, op, rhs } => {
            // Join-record expression evaluation: delegate to the
            // single-side expr_eval walker using the LEFT table's
            // scope — join-scoped field references embed their own
            // table qualifier, so the walker resolves them via
            // resolve_runtime_field's qualified-column path.
            let l = super::super::expr_eval::evaluate_runtime_expr_with_db(
                db,
                lhs,
                record,
                left_table_name,
                left_table_alias,
            );
            let r = super::super::expr_eval::evaluate_runtime_expr_with_db(
                db,
                rhs,
                record,
                left_table_name,
                left_table_alias,
            );
            match (l, r) {
                (Some(lv), Some(rv)) => compare_runtime_values(&lv, &rv, *op),
                _ => false,
            }
        }
        Filter::And(left, right) => {
            evaluate_runtime_join_filter_with_db(
                db,
                record,
                left,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            ) && evaluate_runtime_join_filter_with_db(
                db,
                record,
                right,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            )
        }
        Filter::Or(left, right) => {
            evaluate_runtime_join_filter_with_db(
                db,
                record,
                left,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            ) || evaluate_runtime_join_filter_with_db(
                db,
                record,
                right,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            )
        }
        Filter::Not(inner) => !evaluate_runtime_join_filter_with_db(
            db,
            record,
            inner,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        ),
        Filter::IsNull(field) => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .map(|value| value == Value::Null)
        .unwrap_or(true),
        Filter::IsNotNull(field) => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .map(|value| value != Value::Null)
        .unwrap_or(false),
        Filter::In { field, values } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .is_some_and(|candidate| {
            evaluate_metadata_field_in(field, candidate, values).unwrap_or_else(|| {
                values
                    .iter()
                    .any(|value| compare_runtime_values(candidate, value, CompareOp::Eq))
            })
        }),
        Filter::Between { field, low, high } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .is_some_and(|candidate| {
            compare_runtime_values(candidate, low, CompareOp::Ge)
                && compare_runtime_values(candidate, high, CompareOp::Le)
        }),
        Filter::Like { field, pattern } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| like_matches(&value, pattern)),
        Filter::StartsWith { field, prefix } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| value.starts_with(prefix)),
        Filter::EndsWith { field, suffix } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| value.ends_with(suffix)),
        Filter::Contains { field, substring } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| value.contains(substring)),
    }
}

pub(crate) fn compare_runtime_join_order(
    left: &UnifiedRecord,
    right: &UnifiedRecord,
    clauses: &[OrderByClause],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> Ordering {
    compare_runtime_join_order_with_db(
        None,
        left,
        right,
        clauses,
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
}

pub(crate) fn compare_runtime_join_order_with_db(
    db: Option<&RedDB>,
    left: &UnifiedRecord,
    right: &UnifiedRecord,
    clauses: &[OrderByClause],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> Ordering {
    for clause in clauses {
        let (left_value, right_value) = if let Some(ref expr) = clause.expr {
            (
                super::super::expr_eval::evaluate_runtime_expr_with_db(
                    db,
                    expr,
                    left,
                    left_table_name,
                    left_table_alias,
                ),
                super::super::expr_eval::evaluate_runtime_expr_with_db(
                    db,
                    expr,
                    right,
                    left_table_name,
                    left_table_alias,
                ),
            )
        } else {
            (
                resolve_runtime_join_field(
                    left,
                    &clause.field,
                    left_table_name,
                    left_table_alias,
                    right_table_name,
                    right_table_alias,
                ),
                resolve_runtime_join_field(
                    right,
                    &clause.field,
                    left_table_name,
                    left_table_alias,
                    right_table_name,
                    right_table_alias,
                ),
            )
        };
        let ordering = compare_runtime_optional_values(
            left_value.as_ref(),
            right_value.as_ref(),
            clause.nulls_first,
        );
        if ordering != Ordering::Equal {
            return if clause.ascending {
                ordering
            } else {
                ordering.reverse()
            };
        }
    }

    runtime_record_identity_key(left).cmp(&runtime_record_identity_key(right))
}
