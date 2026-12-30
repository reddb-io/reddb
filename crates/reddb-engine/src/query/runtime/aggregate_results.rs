//! Canonical native aggregate result assembly over admitted group states.
//! Hosts retain materialization admission, expression effects and secret output policy.
use crate::query::planning::aggregation::{visible_aggregate_output_name, AggregateRuntimePlan};
use crate::query::runtime::aggregation::{
    try_aggregate_projection_result_with_host, AggregateHost, CompiledAggPlan, SlottedAggState,
};
use crate::query::runtime::projection::{
    expression_uses_secret, projection_name, projection_uses_secret,
};
use crate::query::unified::{UnifiedRecord, UnifiedResult};
use reddb_rql::ast::{Expr, Filter, OrderByClause, Projection, TableQuery};
use reddb_types::Value;

pub trait AggregateResultHost: AggregateHost {
    type Error;
    fn guard_materialization(&self, groups: usize) -> Result<(), Self::Error>;
    fn having_matches(&self, filter: &Filter, record: &UnifiedRecord) -> bool;
    fn try_having_matches(
        &self,
        filter: &Filter,
        record: &UnifiedRecord,
    ) -> Result<bool, Self::Error> {
        Ok(self.having_matches(filter, record))
    }
    fn sort_records(&self, records: &mut Vec<UnifiedRecord>, clauses: &[OrderByClause]);
    fn try_sort_records(
        &self,
        records: &mut Vec<UnifiedRecord>,
        clauses: &[OrderByClause],
    ) -> Result<(), Self::Error> {
        self.sort_records(records, clauses);
        Ok(())
    }
    fn evaluate_result_expression(
        &self,
        expr: &Expr,
        record: &UnifiedRecord,
    ) -> Result<Value, Self::Error>;
    fn secret_query_output(&self, value: Value) -> Result<Value, Self::Error>;
    /// Convert a fail-closed aggregate execution error (such as incompatible histogram schemas
    /// or corrupt `RHB1` state) into the host's error type.
    fn aggregate_error(&self, _message: String) -> Option<Self::Error> {
        None
    }
}

/// Prepared, admitted query metadata. Slot states must belong to `slots`.
/// The runtime plan contains resolved group bindings. A sensitivity source summarizes all
/// admitted secret inputs, including rows outside the final result page.
pub struct AggregateResultContext<'a> {
    pub query: &'a TableQuery,
    pub visible_projections: &'a [Projection],
    pub runtime_plan: &'a AggregateRuntimePlan,
    pub slots: &'a CompiledAggPlan,
    pub sensitivity_source: Option<&'a UnifiedRecord>,
}

/// Borrow group state without cloning aggregate buffers or introducing a spill format.
pub struct AggregateGroupRef<'a> {
    pub group_values: &'a [Value],
    pub state: &'a SlottedAggState,
}

pub fn finish_aggregate_results_with_host<'a, H: AggregateResultHost>(
    host: &H,
    context: AggregateResultContext<'_>,
    groups: impl ExactSizeIterator<Item = AggregateGroupRef<'a>>,
) -> Result<UnifiedResult, H::Error> {
    let mut results = AggregateResults::new(host, context);
    results.extend(groups)?;
    results.finish()
}

/// Builds one result across disjoint partitions of aggregate groups.
pub struct AggregateResults<'a, H: AggregateResultHost> {
    host: &'a H,
    context: AggregateResultContext<'a>,
    group_count: usize,
    records: Vec<UnifiedRecord>,
    columns: Vec<String>,
}

impl<'a, H: AggregateResultHost> AggregateResults<'a, H> {
    pub fn new(host: &'a H, context: AggregateResultContext<'a>) -> Self {
        Self {
            host,
            context,
            group_count: 0,
            records: Vec::new(),
            columns: Vec::new(),
        }
    }

    pub fn extend<'group>(
        &mut self,
        groups: impl ExactSizeIterator<Item = AggregateGroupRef<'group>>,
    ) -> Result<(), H::Error> {
        self.group_count = self.group_count.saturating_add(groups.len());
        self.host.guard_materialization(self.group_count)?;
        self.records.reserve(groups.len());
        append_group_records(
            self.host,
            &self.context,
            groups,
            &mut self.records,
            &mut self.columns,
        )
    }

    pub fn finish(self) -> Result<UnifiedResult, H::Error> {
        finish_group_records(
            self.host,
            self.context,
            self.group_count,
            self.records,
            self.columns,
        )
    }
}

fn append_group_records<'a, H: AggregateResultHost>(
    host: &H,
    context: &AggregateResultContext<'_>,
    groups: impl Iterator<Item = AggregateGroupRef<'a>>,
    records: &mut Vec<UnifiedRecord>,
    columns: &mut Vec<String>,
) -> Result<(), H::Error> {
    let AggregateResultContext {
        visible_projections: effective_projections,
        runtime_plan,
        slots: agg_plan,
        ..
    } = *context;
    let has_group_by = !runtime_plan.group_bindings.is_empty();

    for group in groups {
        let mut record = UnifiedRecord::new();

        // Add GROUP BY columns
        if has_group_by {
            for (index, binding) in runtime_plan.group_bindings.iter().enumerate() {
                let Some(value) = group.group_values.get(index).cloned() else {
                    continue;
                };
                let label = &binding.output_label;
                if !columns.contains(label) {
                    columns.push(label.clone());
                }
                record.set(binding.key.as_deref().unwrap_or(label), value.clone());
                record.set(label, value);
            }
        }

        // Add visible aggregate results
        for proj in effective_projections {
            match try_aggregate_projection_result_with_host(host, proj, group.state, agg_plan) {
                Ok(Some((result_name, result_val))) => {
                    if !columns.contains(&result_name) {
                        columns.push(result_name.clone());
                    }
                    record.set(&result_name, result_val);
                }
                Ok(None) => {}
                Err(message) => {
                    if let Some(error) = host.aggregate_error(message) {
                        return Err(error);
                    }
                }
            }
        }

        for proj in &runtime_plan.hidden_aggregates {
            match try_aggregate_projection_result_with_host(host, proj, group.state, agg_plan) {
                Ok(Some((result_name, result_val))) => {
                    record.set(&result_name, result_val);
                }
                Ok(None) => {}
                Err(message) => {
                    if let Some(error) = host.aggregate_error(message) {
                        return Err(error);
                    }
                }
            }
        }

        if runtime_plan
            .having
            .as_ref()
            .map(|filter| host.try_having_matches(filter, &record))
            .transpose()?
            .unwrap_or(true)
        {
            for (label, expression) in &runtime_plan.computed_outputs {
                let value = host.evaluate_result_expression(expression, &record)?;
                if !columns.contains(label) {
                    columns.push(label.clone());
                }
                record.set(label, value);
            }
            records.push(record);
        }
    }

    Ok(())
}

fn finish_group_records<H: AggregateResultHost>(
    host: &H,
    context: AggregateResultContext<'_>,
    group_count: usize,
    mut records: Vec<UnifiedRecord>,
    mut columns: Vec<String>,
) -> Result<UnifiedResult, H::Error> {
    let AggregateResultContext {
        query,
        visible_projections: effective_projections,
        runtime_plan,
        slots: agg_plan,
        sensitivity_source,
    } = context;
    let has_group_by = !runtime_plan.group_bindings.is_empty();

    if let Some(message) = agg_plan.first_histogram_error() {
        if let Some(error) = host.aggregate_error(message.to_string()) {
            return Err(error);
        }
    }

    // If no input rows matched, return a single aggregate row.
    let empty_state = SlottedAggState::new(agg_plan);
    if group_count == 0 && !has_group_by {
        let mut record = UnifiedRecord::new();
        for proj in effective_projections {
            match try_aggregate_projection_result_with_host(host, proj, &empty_state, agg_plan) {
                Ok(Some((result_name, result_val))) => {
                    if !columns.contains(&result_name) {
                        columns.push(result_name.clone());
                    }
                    record.set(&result_name, result_val);
                }
                Ok(None) => {}
                Err(message) => {
                    if let Some(error) = host.aggregate_error(message) {
                        return Err(error);
                    }
                }
            }
        }
        for proj in &runtime_plan.hidden_aggregates {
            match try_aggregate_projection_result_with_host(host, proj, &empty_state, agg_plan) {
                Ok(Some((result_name, result_val))) => {
                    record.set(&result_name, result_val);
                }
                Ok(None) => {}
                Err(message) => {
                    if let Some(error) = host.aggregate_error(message) {
                        return Err(error);
                    }
                }
            }
        }
        if runtime_plan
            .having
            .as_ref()
            .map(|filter| host.try_having_matches(filter, &record))
            .transpose()?
            .unwrap_or(true)
        {
            for (label, expression) in &runtime_plan.computed_outputs {
                let value = host.evaluate_result_expression(expression, &record)?;
                if !columns.contains(label) {
                    columns.push(label.clone());
                }
                record.set(label, value);
            }
            records.push(record);
        }
    }

    if !runtime_plan.order_by.is_empty() {
        host.try_sort_records(&mut records, &runtime_plan.order_by)?;
    }

    if let Some(offset) = query.offset {
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        if offset < records.len() {
            records = records.into_iter().skip(offset).collect();
        } else {
            records.clear();
        }
    }

    if let Some(limit) = query.limit {
        records.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }

    if let Some(sensitivity_source) = sensitivity_source {
        for record in &mut records {
            for projection in effective_projections
                .iter()
                .chain(&runtime_plan.hidden_aggregates)
            {
                if projection_uses_secret(
                    projection,
                    sensitivity_source,
                    Some(&query.table),
                    query.alias.as_deref().or(Some(&query.table)),
                ) {
                    let label = visible_aggregate_output_name(projection)
                        .map(|(_, label)| label)
                        .unwrap_or_else(|| projection_name(projection));
                    if let Some(value) = record.get(&label).cloned() {
                        record.set(&label, host.secret_query_output(value)?);
                    }
                }
            }
            for binding in &runtime_plan.group_bindings {
                if expression_uses_secret(
                    &binding.expression,
                    sensitivity_source,
                    Some(&query.table),
                    query.alias.as_deref().or(Some(&query.table)),
                ) {
                    let label = &binding.output_label;
                    if let Some(value) = record.get(label).cloned() {
                        record.set(label, host.secret_query_output(value)?);
                    }
                }
            }
        }
    }
    Ok(UnifiedResult {
        columns,
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    })
}
