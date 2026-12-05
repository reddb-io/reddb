//! Feed admitted local rows to the same group bindings, slots and result builder as native.
use super::{host::ReadHost, LocalReadError};
use crate::query::{
    planning::aggregation::{
        prepare_aggregate_runtime_plan, validate_aggregate_projection_shape_with_host,
        AggregateShapeHost,
    },
    runtime::{
        aggregate_results::{
            finish_aggregate_results_with_host, AggregateGroupRef, AggregateResultContext,
            AggregateResultHost,
        },
        aggregation::{build_aggregate_group_key, AggregateHost, CompiledAggPlan, SlottedAggState},
        filter::{evaluate_runtime_filter_result_with_host, FilterHost},
        ordering::sort_records_by_order_by_with_host,
        table_plan::TablePlanHost,
    },
    unified::{UnifiedRecord, UnifiedResult},
};
use reddb_rql::{
    ast::{Expr, Filter, OrderByClause, Projection, TableQuery},
    sql_lowering::{aggregate_filter_projection, projection_to_expr},
};
use reddb_types::Value;
use std::collections::HashMap;

pub(super) fn execute(
    host: &ReadHost<'_>,
    query: &TableQuery,
    projections: &[Projection],
    records: Vec<UnifiedRecord>,
) -> Result<UnifiedResult, LocalReadError> {
    validate_aggregate_projection_shape_with_host(host, query)?;
    let plan = prepare_aggregate_runtime_plan(query)
        .map_err(|error| LocalReadError::Query(error.into()))?;
    let slots = CompiledAggPlan::compile(&plan.aggregate_projections).ok_or_else(|| {
        LocalReadError::Query("aggregate projection exceeds nesting limit".into())
    })?;
    let inputs = plan
        .aggregate_projections
        .iter()
        .map(|projection| {
            let Projection::Function(_, args) = projection else {
                return Ok((None, None));
            };
            let predicate = aggregate_filter_projection(args).map(|(_, filter)| filter);
            let input = match args.first() {
                None | Some(Projection::All) => None,
                Some(arg) => Some(
                    projection_to_expr(arg)
                        .ok_or(LocalReadError::Unsupported(
                            "aggregate input requires runtime expression evaluation",
                        ))?
                        .0,
                ),
            };
            Ok::<_, LocalReadError>((input, predicate))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut groups = HashMap::new();
    for record in host.filter_records(records, false)? {
        let values = plan
            .group_bindings
            .iter()
            .map(|binding| host.evaluate(&binding.expression, &record))
            .collect::<Result<Vec<_>, _>>()?;
        let (_, state) = groups
            .entry(build_aggregate_group_key(&values))
            .or_insert_with(|| (values, SlottedAggState::new(&slots)));
        state.accumulate_row(host, &slots, |index| -> Result<_, LocalReadError> {
            let (input, predicate) = &inputs[index];
            if let Some(filter) = predicate {
                match host.evaluate(filter, &record)? {
                    Value::Boolean(true) => {}
                    Value::Boolean(false) | Value::Null => return Ok(None),
                    _ => {
                        return Err(LocalReadError::Query(
                            "aggregate FILTER must evaluate to boolean or NULL".into(),
                        ))
                    }
                }
            }
            match input {
                Some(expr) => Ok(Some(host.evaluate(expr, &record)?)),
                None => Ok(Some(Value::Boolean(true))),
            }
        })?;
    }
    finish_aggregate_results_with_host(
        host,
        AggregateResultContext {
            query,
            visible_projections: projections,
            runtime_plan: &plan,
            slots: &slots,
            sensitivity_source: None,
        },
        groups
            .values()
            .map(|(group_values, state)| AggregateGroupRef {
                group_values,
                state,
            }),
    )
}

// Local admission validates source expressions and rejects protected fields before scanning.
impl AggregateShapeHost for ReadHost<'_> {
    type Error = LocalReadError;
    fn validate_projection(&self, _: &Projection) -> Result<(), Self::Error> {
        Ok(())
    }
    fn validate_group_expression(&self, _: &Expr) -> Result<(), Self::Error> {
        Ok(())
    }
    fn query_error(&self, message: String) -> Self::Error {
        LocalReadError::Query(message)
    }
}

impl AggregateHost for ReadHost<'_> {
    fn compare_values(&self, left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
        crate::query::runtime::values::runtime_partial_cmp(left, right, &super::host::plaintext)
    }

    fn evaluate_static_projection(&self, projection: &Projection) -> Option<Value> {
        let (expr, _) = projection_to_expr(projection)?;
        crate::query::evaluator::evaluate(&expr, &|_: &reddb_rql::ast::FieldRef| None).ok()
    }
}

struct HavingRow<'a, 'b> {
    host: &'a ReadHost<'b>,
    record: &'a UnifiedRecord,
}

impl FilterHost for HavingRow<'_, '_> {
    type Error = LocalReadError;
    fn secret_query_input(&self, value: Value) -> Option<Value> {
        super::host::plaintext(value)
    }
    fn evaluate_expression(&self, expr: &Expr) -> Result<Option<Value>, Self::Error> {
        Ok(Some(self.host.evaluate(expr, self.record)?))
    }
}

impl AggregateResultHost for ReadHost<'_> {
    type Error = LocalReadError;

    fn guard_materialization(&self, groups: usize) -> Result<(), Self::Error> {
        crate::query::runtime::window_phase::WindowHost::guard_materialization(self, groups)
    }
    fn having_matches(&self, filter: &Filter, record: &UnifiedRecord) -> bool {
        self.try_having_matches(filter, record).unwrap_or(false)
    }
    fn try_having_matches(
        &self,
        filter: &Filter,
        record: &UnifiedRecord,
    ) -> Result<bool, Self::Error> {
        evaluate_runtime_filter_result_with_host(
            &HavingRow { host: self, record },
            record,
            filter,
            None,
            None,
        )
    }
    fn sort_records(&self, records: &mut Vec<UnifiedRecord>, clauses: &[OrderByClause]) {
        sort_records_by_order_by_with_host(self, records, clauses, None, None);
    }
    fn try_sort_records(
        &self,
        records: &mut Vec<UnifiedRecord>,
        clauses: &[OrderByClause],
    ) -> Result<(), Self::Error> {
        AggregateResultHost::sort_records(self, records, clauses);
        self.take_error()
    }
    fn secret_query_output(&self, value: Value) -> Result<Value, Self::Error> {
        crate::query::runtime::projection::ProjectionHost::secret_query_output(self, value)
    }
}
