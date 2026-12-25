//! Canonical native aggregate reference planning over an admitted query AST.
//! This plans output references; it does not admit reads or execute expressions.
use crate::query::parameters::visit_expr;
use crate::query::runtime::aggregation::{
    aggregate_argument_key, aggregate_output_name, base_function_name,
    computed_aggregate_projection, has_aggregate_projections, is_aggregate_function,
};
use crate::query::runtime::projection::{field_ref_name, projection_name};
use reddb_rql::ast::{
    BinOp, Expr, FieldRef, Filter, OrderByClause, Projection, SelectItem, Span, TableQuery,
    UnaryOp, WindowFrameBound, WindowSpec,
};
use reddb_rql::projection_literal::{literal_text, typed_literal};
use reddb_rql::sql_lowering::{
    effective_table_group_by_exprs, effective_table_having_filter, effective_table_projections,
    expr_to_filter, filter_to_expr, function_args_to_projections, postgres_text_argument,
    projection_to_expr, sum_distinct_input,
};
use reddb_types::Value;

#[derive(Default)]
pub struct AggregateRuntimePlan {
    pub group_bindings: Vec<AggregateGroupBinding>,
    pub aggregate_projections: Vec<Projection>,
    pub hidden_aggregates: Vec<Projection>,
    pub computed_outputs: Vec<(String, Expr)>,
    /// The columns in the order of the `SELECT` list, if a computed output
    /// reads only grouped columns.
    pub columns: Option<Vec<String>>,
    pub having: Option<Filter>,
    pub order_by: Vec<OrderByClause>,
}

#[derive(Default)]
struct HiddenAggregateRegistry {
    depth_error: bool,
    next_output_suffix: usize,
    reserved_outputs: std::collections::HashSet<String>,
    projections: Vec<Projection>,
    outputs_by_signature: std::collections::HashMap<String, String>,
    /// Names of the grouped expressions in the result, such as `UPPER(name)`.
    group_outputs: std::collections::HashSet<String>,
    /// The grouped columns, while names mean columns and not outputs.
    group_columns: Vec<GroupedColumn>,
    /// The computed outputs, for `HAVING`, which runs before them.
    computed: Vec<(String, Expr)>,
}

impl HiddenAggregateRegistry {
    fn grouped_column(&self, field: &FieldRef) -> Option<&GroupedColumn> {
        self.group_columns.iter().find(|group| group.is(field))
    }

    fn computed_output(&self, field: &FieldRef) -> Option<&Expr> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        self.computed
            .iter()
            .find(|(label, _)| table.is_empty() && label.eq_ignore_ascii_case(column))
            .map(|(_, expression)| expression)
    }

    /// What `HAVING` reads instead of `field`, if that is not the field itself.
    fn in_having(&self, field: &FieldRef) -> Option<Expr> {
        if let Some(group) = self.grouped_column(field) {
            return (group.in_record != *field).then(|| Expr::col(group.in_record.clone()));
        }
        self.computed_output(field).cloned()
    }

    fn ensure_output_name(&mut self, func_name: &str, args: &[Expr]) -> Option<String> {
        let signature = aggregate_expr_signature(func_name, args)?;
        if let Some(output_name) = self.outputs_by_signature.get(&signature) {
            return Some(output_name.clone());
        }

        let projection_args = function_args_to_projections(func_name, args)?;
        if validate_nodes(projection_args.iter().map(Node::Projection)).is_err() {
            self.depth_error = true;
            return None;
        }
        let col_name = aggregate_argument_key(&projection_args)?;
        let mut projection = Projection::Function(func_name.to_string(), projection_args);
        let mut output_name = aggregate_output_name(&projection, func_name, &col_name);
        if self.reserved_outputs.contains(&output_name) {
            loop {
                output_name = format!("__reddb_aggregate_{}", self.next_output_suffix);
                self.next_output_suffix += 1;
                if !self.reserved_outputs.contains(&output_name) {
                    break;
                }
            }
            if let Projection::Function(name, _) = &mut projection {
                *name = format!("{func_name}:{output_name}");
            }
        }
        self.reserved_outputs.insert(output_name.clone());

        self.outputs_by_signature
            .insert(signature, output_name.clone());
        self.projections.push(projection);
        Some(output_name)
    }
}

pub fn prepare_aggregate_runtime_plan(
    query: &TableQuery,
    is_column: &dyn Fn(&str) -> bool,
) -> Result<AggregateRuntimePlan, &'static str> {
    validate_aggregate_planning_depth(query)?;
    let effective_projections = effective_table_projections(query);
    let effective_having = effective_table_having_filter(query);
    validate_nodes(
        effective_projections
            .iter()
            .map(Node::Projection)
            .chain(effective_having.iter().map(Node::Filter)),
    )?;
    let group_bindings = compile_group_bindings(query, &effective_projections, is_column)?;
    let visible_outputs = effective_projections
        .iter()
        .filter_map(visible_aggregate_output_name_unchecked)
        .collect::<std::collections::HashMap<_, _>>();
    let mut reserved_outputs = visible_outputs
        .values()
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    for projection in &effective_projections {
        reserved_outputs.insert(projection_name(projection));
        match projection {
            Projection::Column(column) | Projection::Alias(column, _) => {
                reserved_outputs.insert(column.clone());
            }
            Projection::Field(field, _) => {
                reserved_outputs.insert(field_ref_name(field));
            }
            _ => {}
        }
    }
    for binding in &group_bindings {
        reserved_outputs.insert(binding.output_label.clone());
        reserved_outputs.insert(binding.record_name.clone());
        if let Some(key) = &binding.key {
            reserved_outputs.insert(key.clone());
        }
    }
    let mut hidden = HiddenAggregateRegistry {
        reserved_outputs,
        group_outputs: group_bindings
            .iter()
            .filter(|binding| {
                !matches!(
                    binding.expression,
                    Expr::Column { .. } | Expr::Literal { .. }
                )
            })
            .filter_map(|binding| binding.key.clone())
            .collect(),
        group_columns: group_bindings
            .iter()
            .filter_map(|binding| GroupedColumn::of(query, binding))
            .collect(),
        ..Default::default()
    };

    let mut computed_outputs = Vec::new();
    let mut computes_groups = false;
    for projection in &effective_projections {
        let computed = computed_aggregate_projection(projection).or_else(|| {
            let computed = computed_group_projection(query, &group_bindings, projection);
            computes_groups |= computed.is_some();
            computed
        });
        if let Some((expr, label)) = computed {
            let expression = rewrite_aggregate_expr_refs(&expr, &visible_outputs, &mut hidden);
            computed_outputs.push((label, expression));
        }
    }
    let columns = computes_groups.then(|| {
        let mut columns = Vec::with_capacity(effective_projections.len());
        for projection in &effective_projections {
            let name = output_name(projection);
            if !columns.contains(&name) {
                columns.push(name);
            }
        }
        columns
    });

    hidden.computed.clone_from(&computed_outputs);
    let having = effective_having.as_ref().map(|filter| {
        let expression = filter_to_expr(filter);
        let mut renamed = false;
        visit_expr(&expression, &mut |part| {
            if let Expr::Column { field, .. } = part {
                renamed |= hidden.in_having(field).is_some();
            }
        });
        if renamed {
            let expression =
                rewrite_aggregate_expr_refs(&expression, &visible_outputs, &mut hidden);
            expr_to_filter(&expression)
        } else {
            rewrite_aggregate_filter_refs(filter, &visible_outputs, &mut hidden)
        }
    });
    hidden.computed.clear();
    let grouped_columns = std::mem::take(&mut hidden.group_columns);
    let mut order_by: Vec<_> = query
        .order_by
        .iter()
        .map(|clause| rewrite_aggregate_order_by_refs(clause, &visible_outputs, &mut hidden))
        .collect();
    // `ORDER BY name` is the name of the `SELECT` list first, `t.name` is not.
    for clause in &mut order_by {
        let qualified =
            matches!(&clause.field, FieldRef::TableColumn { table, .. } if !table.is_empty());
        if qualified && clause.expr.is_none() {
            if let Some(group) = grouped_columns.iter().find(|group| group.is(&clause.field)) {
                clause.field = group.in_record.clone();
            }
        }
    }

    if hidden.depth_error {
        return Err(DEPTH_ERROR);
    }
    let mut aggregate_projections = effective_projections.into_iter()
        .filter(|projection| matches!(projection, Projection::Function(name, _) if is_aggregate_function(base_function_name(name))))
        .collect::<Vec<_>>();
    aggregate_projections.extend(hidden.projections.iter().cloned());
    let mut seen = std::collections::HashSet::new();
    aggregate_projections.retain(|projection| {
        let Projection::Function(name, arguments) = projection else {
            return false;
        };
        let name = base_function_name(name).to_uppercase();
        is_aggregate_function(&name)
            && (name == "SUM_DISTINCT"
                || reddb_rql::sql_lowering::aggregate_filter_projection(arguments).is_some()
                || seen.insert(aggregate_projection_signature(&name, arguments)))
    });
    Ok(AggregateRuntimePlan {
        group_bindings,
        aggregate_projections,
        hidden_aggregates: hidden.projections,
        computed_outputs,
        columns,
        having,
        order_by,
    })
}

fn visible_aggregate_output_name_unchecked(projection: &Projection) -> Option<(String, String)> {
    let Projection::Function(name, args) = projection else {
        return None;
    };
    let func_name = base_function_name(name).to_uppercase();
    if !is_aggregate_function(&func_name) {
        return None;
    }

    let signature = aggregate_projection_signature(&func_name, args);
    let col_name = aggregate_argument_key(args)?;
    Some((
        signature,
        aggregate_output_name(projection, &func_name, &col_name),
    ))
}

fn rewrite_aggregate_order_by_refs(
    clause: &OrderByClause,
    visible_outputs: &std::collections::HashMap<String, String>,
    hidden: &mut HiddenAggregateRegistry,
) -> OrderByClause {
    OrderByClause {
        field: clause.field.clone(),
        expr: clause
            .expr
            .as_ref()
            .map(|expr| rewrite_aggregate_expr_refs(expr, visible_outputs, hidden)),
        ascending: clause.ascending,
        nulls_first: clause.nulls_first,
    }
}

fn rewrite_aggregate_filter_refs(
    filter: &Filter,
    visible_outputs: &std::collections::HashMap<String, String>,
    hidden: &mut HiddenAggregateRegistry,
) -> Filter {
    match filter {
        Filter::CompareExpr { lhs, op, rhs } => Filter::CompareExpr {
            lhs: rewrite_aggregate_expr_refs(lhs, visible_outputs, hidden),
            op: *op,
            rhs: rewrite_aggregate_expr_refs(rhs, visible_outputs, hidden),
        },
        Filter::And(left, right) => Filter::And(
            Box::new(rewrite_aggregate_filter_refs(left, visible_outputs, hidden)),
            Box::new(rewrite_aggregate_filter_refs(
                right,
                visible_outputs,
                hidden,
            )),
        ),
        Filter::Or(left, right) => Filter::Or(
            Box::new(rewrite_aggregate_filter_refs(left, visible_outputs, hidden)),
            Box::new(rewrite_aggregate_filter_refs(
                right,
                visible_outputs,
                hidden,
            )),
        ),
        Filter::Not(inner) => Filter::Not(Box::new(rewrite_aggregate_filter_refs(
            inner,
            visible_outputs,
            hidden,
        ))),
        other => other.clone(),
    }
}

fn rewrite_aggregate_expr_refs(
    expr: &Expr,
    visible_outputs: &std::collections::HashMap<String, String>,
    hidden: &mut HiddenAggregateRegistry,
) -> Expr {
    // HAVING and ORDER BY read a group, which has the grouped expression but
    // no longer the columns that it was computed from.
    if !hidden.group_outputs.is_empty()
        && !matches!(expr, Expr::Column { .. } | Expr::Literal { .. })
    {
        if let Some(output) = render_expr_signature_unchecked(expr)
            .filter(|signature| hidden.group_outputs.contains(signature))
        {
            return aggregate_output_expr(output, expr.span());
        }
    }
    match expr {
        Expr::FunctionCall { name, args, span } => {
            let func_name = name.to_uppercase();
            if is_aggregate_function(&func_name) {
                if let Some(signature) = aggregate_expr_signature(&func_name, args) {
                    if let Some(output_name) = visible_outputs.get(&signature) {
                        return aggregate_output_expr(output_name.clone(), *span);
                    }
                }
                if let Some(output_name) = hidden.ensure_output_name(&func_name, args) {
                    return aggregate_output_expr(output_name, *span);
                }
            }

            Expr::FunctionCall {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|arg| rewrite_aggregate_expr_refs(arg, visible_outputs, hidden))
                    .collect(),
                span: *span,
            }
        }
        Expr::BinaryOp { op, lhs, rhs, span } => Expr::BinaryOp {
            op: *op,
            lhs: Box::new(rewrite_aggregate_expr_refs(lhs, visible_outputs, hidden)),
            rhs: Box::new(rewrite_aggregate_expr_refs(rhs, visible_outputs, hidden)),
            span: *span,
        },
        Expr::UnaryOp { op, operand, span } => Expr::UnaryOp {
            op: *op,
            operand: Box::new(rewrite_aggregate_expr_refs(
                operand,
                visible_outputs,
                hidden,
            )),
            span: *span,
        },
        Expr::Cast {
            inner,
            target,
            span,
        } => Expr::Cast {
            inner: Box::new(rewrite_aggregate_expr_refs(inner, visible_outputs, hidden)),
            target: *target,
            span: *span,
        },
        Expr::Case {
            branches,
            else_,
            span,
        } => Expr::Case {
            branches: branches
                .iter()
                .map(|(cond, value)| {
                    (
                        rewrite_aggregate_expr_refs(cond, visible_outputs, hidden),
                        rewrite_aggregate_expr_refs(value, visible_outputs, hidden),
                    )
                })
                .collect(),
            else_: else_
                .as_ref()
                .map(|expr| Box::new(rewrite_aggregate_expr_refs(expr, visible_outputs, hidden))),
            span: *span,
        },
        Expr::IsNull {
            operand,
            negated,
            span,
        } => Expr::IsNull {
            operand: Box::new(rewrite_aggregate_expr_refs(
                operand,
                visible_outputs,
                hidden,
            )),
            negated: *negated,
            span: *span,
        },
        Expr::InList {
            target,
            values,
            negated,
            span,
        } => Expr::InList {
            target: Box::new(rewrite_aggregate_expr_refs(target, visible_outputs, hidden)),
            values: values
                .iter()
                .map(|value| rewrite_aggregate_expr_refs(value, visible_outputs, hidden))
                .collect(),
            negated: *negated,
            span: *span,
        },
        Expr::Between {
            target,
            low,
            high,
            negated,
            span,
        } => Expr::Between {
            target: Box::new(rewrite_aggregate_expr_refs(target, visible_outputs, hidden)),
            low: Box::new(rewrite_aggregate_expr_refs(low, visible_outputs, hidden)),
            high: Box::new(rewrite_aggregate_expr_refs(high, visible_outputs, hidden)),
            negated: *negated,
            span: *span,
        },
        Expr::Column { field, .. } => hidden.in_having(field).unwrap_or_else(|| expr.clone()),
        other => other.clone(),
    }
}

fn aggregate_output_expr(output_name: String, span: Span) -> Expr {
    Expr::Column {
        field: FieldRef::TableColumn {
            table: String::new(),
            column: output_name,
        },
        span,
    }
}

fn aggregate_projection_signature(func_name: &str, args: &[Projection]) -> String {
    use reddb_rql::sql_lowering::aggregate_filter_projection;
    let (inputs, filter) = aggregate_filter_projection(args)
        .map_or((args, None), |(inputs, filter)| (inputs, Some(filter)));
    let rendered = inputs
        .iter()
        .map(render_projection_signature_unchecked)
        .collect::<Vec<_>>()
        .join(",");
    let signature = format!("{func_name}({rendered})");
    let Some(filter) = filter else {
        return signature;
    };
    let predicate =
        render_expr_signature_unchecked(filter).unwrap_or_else(|| format!("{filter:?}"));
    format!("{signature} FILTER (WHERE {predicate})")
}

fn aggregate_expr_signature(func_name: &str, args: &[Expr]) -> Option<String> {
    use reddb_rql::sql_lowering::aggregate_filter_expr;
    let (inputs, filter) =
        aggregate_filter_expr(args).map_or((args, None), |(inputs, filter)| (inputs, Some(filter)));
    let rendered = inputs
        .iter()
        .map(render_expr_signature_unchecked)
        .collect::<Option<Vec<_>>>()?
        .join(",");
    let signature = format!("{func_name}({rendered})");
    let Some(filter) = filter else {
        return Some(signature);
    };
    let predicate = render_expr_signature_unchecked(filter)?;
    Some(format!("{signature} FILTER (WHERE {predicate})"))
}

fn render_projection_signature_unchecked(projection: &Projection) -> String {
    if let Some(value) = typed_literal(projection) {
        return render_value_signature(value);
    }
    if let Some(input) =
        sum_distinct_input(projection).or_else(|| postgres_text_argument(projection))
    {
        return render_expr_signature_unchecked(input).unwrap_or_else(|| format!("{input:?}"));
    }
    match projection {
        Projection::All => "*".to_string(),
        Projection::Column(column) => literal_text(column)
            .map(str::to_string)
            .unwrap_or_else(|| column.clone()),
        Projection::Alias(_, alias) => alias.clone(),
        Projection::Field(field, alias) => alias.clone().unwrap_or_else(|| field_ref_name(field)),
        Projection::Function(name, args) => format!(
            "{}({})",
            base_function_name(name),
            args.iter()
                .map(render_projection_signature_unchecked)
                .collect::<Vec<_>>()
                .join(",")
        ),
        Projection::Expression(filter, alias) => alias
            .clone()
            .unwrap_or_else(|| render_filter_signature(filter)),
        Projection::Window {
            name, args, alias, ..
        } => alias.clone().unwrap_or_else(|| {
            format!(
                "{}({}) OVER (...)",
                name,
                args.iter()
                    .map(render_projection_signature_unchecked)
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }),
    }
}

fn render_filter_signature(filter: &Filter) -> String {
    match filter {
        Filter::Compare { field, op, value } => format!(
            "({}{}{})",
            field_ref_name(field),
            op,
            render_value_signature(value)
        ),
        Filter::CompareFields { left, op, right } => {
            format!("({}{}{})", field_ref_name(left), op, field_ref_name(right))
        }
        Filter::CompareExpr { lhs, op, rhs } => format!(
            "({}{}{})",
            render_expr_signature_unchecked(lhs).unwrap_or_else(|| "expr".to_string()),
            op,
            render_expr_signature_unchecked(rhs).unwrap_or_else(|| "expr".to_string())
        ),
        Filter::And(left, right) => format!(
            "({}AND{})",
            render_filter_signature(left),
            render_filter_signature(right)
        ),
        Filter::Or(left, right) => format!(
            "({}OR{})",
            render_filter_signature(left),
            render_filter_signature(right)
        ),
        Filter::Not(inner) => format!("(NOT{})", render_filter_signature(inner)),
        Filter::IsNull(field) => format!("({}ISNULL)", field_ref_name(field)),
        Filter::IsNotNull(field) => format!("({}ISNOTNULL)", field_ref_name(field)),
        Filter::In { field, values } => format!(
            "{}IN({})",
            field_ref_name(field),
            values
                .iter()
                .map(render_value_signature)
                .collect::<Vec<_>>()
                .join(",")
        ),
        Filter::Between { field, low, high } => format!(
            "{}BETWEEN({},{})",
            field_ref_name(field),
            render_value_signature(low),
            render_value_signature(high)
        ),
        Filter::Like { field, pattern } => format!("{}LIKE({pattern})", field_ref_name(field)),
        Filter::StartsWith { field, prefix } => {
            format!("{}STARTSWITH({prefix})", field_ref_name(field))
        }
        Filter::EndsWith { field, suffix } => {
            format!("{}ENDSWITH({suffix})", field_ref_name(field))
        }
        Filter::Contains { field, substring } => {
            format!("{}CONTAINS({substring})", field_ref_name(field))
        }
    }
}

fn render_expr_signature_unchecked(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal { value, .. } => Some(render_value_signature(value)),
        Expr::Column { field, .. } => Some(field_ref_name(field)),
        Expr::Parameter { index, .. } => Some(format!("${index}")),
        Expr::BinaryOp { op, lhs, rhs, .. } => match op {
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod | BinOp::Concat => {
                Some(format!(
                    "{}({},{})",
                    render_binop_signature_name(*op),
                    render_expr_signature_unchecked(lhs)?,
                    render_expr_signature_unchecked(rhs)?
                ))
            }
            BinOp::Eq
            | BinOp::Ne
            | BinOp::Lt
            | BinOp::Le
            | BinOp::Gt
            | BinOp::Ge
            | BinOp::IsDistinctFrom
            | BinOp::IsNotDistinctFrom => Some(format!(
                "({}{}{})",
                render_expr_signature_unchecked(lhs)?,
                render_binop_compare_symbol(*op),
                render_expr_signature_unchecked(rhs)?
            )),
            BinOp::And => Some(format!(
                "({}AND{})",
                render_expr_signature_unchecked(lhs)?,
                render_expr_signature_unchecked(rhs)?
            )),
            BinOp::Or => Some(format!(
                "({}OR{})",
                render_expr_signature_unchecked(lhs)?,
                render_expr_signature_unchecked(rhs)?
            )),
        },
        Expr::UnaryOp { op, operand, .. } => match op {
            UnaryOp::Neg => Some(format!(
                "NEG({})",
                render_expr_signature_unchecked(operand)?
            )),
            UnaryOp::Not => Some(format!(
                "NOT({})",
                render_expr_signature_unchecked(operand)?
            )),
        },
        Expr::Cast { inner, target, .. } => Some(format!(
            "CAST({},TYPE:{target})",
            render_expr_signature_unchecked(inner)?
        )),
        Expr::FunctionCall { name, args, .. } => Some(format!(
            "{}({})",
            name.to_uppercase(),
            args.iter()
                .map(render_expr_signature_unchecked)
                .collect::<Option<Vec<_>>>()?
                .join(",")
        )),
        Expr::Case {
            branches, else_, ..
        } => {
            let mut parts = Vec::with_capacity(branches.len() * 2 + usize::from(else_.is_some()));
            for (cond, value) in branches {
                parts.push(render_expr_signature_unchecked(cond)?);
                parts.push(render_expr_signature_unchecked(value)?);
            }
            if let Some(else_expr) = else_ {
                parts.push(render_expr_signature_unchecked(else_expr)?);
            }
            Some(format!("CASE({})", parts.join(",")))
        }
        Expr::IsNull {
            operand, negated, ..
        } => Some(format!(
            "{}({})",
            if *negated { "IS_NOT_NULL" } else { "IS_NULL" },
            render_expr_signature_unchecked(operand)?
        )),
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => Some(format!(
            "{}({},{})",
            if *negated { "NOT_IN" } else { "IN" },
            render_expr_signature_unchecked(target)?,
            values
                .iter()
                .map(render_expr_signature_unchecked)
                .collect::<Option<Vec<_>>>()?
                .join(",")
        )),
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => Some(format!(
            "{}({},{},{})",
            if *negated { "NOT_BETWEEN" } else { "BETWEEN" },
            render_expr_signature_unchecked(target)?,
            render_expr_signature_unchecked(low)?,
            render_expr_signature_unchecked(high)?
        )),
        Expr::Subquery { .. } => None,
        Expr::WindowFunctionCall { .. } => None,
    }
}

fn render_binop_signature_name(op: BinOp) -> &'static str {
    match op {
        BinOp::Add => "ADD",
        BinOp::Sub => "SUB",
        BinOp::Mul => "MUL",
        BinOp::Div => "DIV",
        BinOp::Mod => "MOD",
        BinOp::Concat => "||",
        BinOp::Eq
        | BinOp::Ne
        | BinOp::Lt
        | BinOp::Le
        | BinOp::Gt
        | BinOp::Ge
        | BinOp::IsDistinctFrom
        | BinOp::IsNotDistinctFrom => "CMP",
        BinOp::And => "AND",
        BinOp::Or => "OR",
    }
}

fn render_binop_compare_symbol(op: BinOp) -> &'static str {
    match op {
        BinOp::Eq => "=",
        BinOp::Ne => "<>",
        BinOp::Lt => "<",
        BinOp::Le => "<=",
        BinOp::Gt => ">",
        BinOp::Ge => ">=",
        BinOp::IsDistinctFrom => " IS DISTINCT FROM ",
        BinOp::IsNotDistinctFrom => " IS NOT DISTINCT FROM ",
        _ => "?",
    }
}

fn render_value_signature(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Boolean(value) => value.to_string(),
        Value::Integer(value) => value.to_string(),
        Value::UnsignedInteger(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::BigInt(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        Value::Text(value) => value.to_string(),
        other => other.display_string(),
    }
}

/// Same legacy rendering used by native GROUP BY labels. Literal containers
/// and subquery bodies retain the host's parser/admitted-value depth bounds.
pub fn render_projection_signature(projection: &Projection) -> Option<String> {
    validate_nodes([Node::Projection(projection)]).ok()?;
    Some(render_projection_signature_unchecked(projection))
}
pub fn render_expr_signature(expression: &Expr) -> Option<String> {
    validate_nodes([Node::Expr(expression)]).ok()?;
    render_expr_signature_unchecked(expression)
}
pub fn visible_aggregate_output_name(projection: &Projection) -> Option<(String, String)> {
    validate_nodes([Node::Projection(projection)]).ok()?;
    visible_aggregate_output_name_unchecked(projection)
}

const DEPTH_ERROR: &str = "aggregate query exceeds maximum nesting depth";

/// Bound a source expression before a local mutation clones or evaluates it.
pub fn validate_expression_depth(expression: &Expr) -> Result<(), &'static str> {
    validate_nodes([Node::Expr(expression)])
}

/// Bound the AST paths this planner and native admission recursively lower,
/// render or clone. Opaque subquery bodies and nested literal containers retain
/// the existing host parser/value admission limits, as does source resolution.
pub fn validate_aggregate_planning_depth(query: &TableQuery) -> Result<(), &'static str> {
    let mut roots = Vec::new();
    if query.select_items.is_empty() {
        roots.extend(query.columns.iter().map(Node::Projection));
    } else {
        for item in &query.select_items {
            if let SelectItem::Expr { expr, .. } = item {
                roots.push(Node::Expr(expr));
            }
        }
    }
    if let Some(filter) = &query.filter {
        roots.push(Node::Filter(filter));
    } else if let Some(expression) = &query.where_expr {
        roots.push(Node::Expr(expression));
    }
    if let Some(filter) = &query.having {
        roots.push(Node::Filter(filter));
    } else if let Some(expression) = &query.having_expr {
        roots.push(Node::Expr(expression));
    }
    roots.extend(query.group_by_exprs.iter().map(Node::Expr));
    roots.extend(
        query
            .order_by
            .iter()
            .filter_map(|clause| clause.expr.as_ref())
            .map(Node::Expr),
    );
    validate_nodes(roots)
}

enum Node<'a> {
    Projection(&'a Projection),
    Filter(&'a Filter),
    Expr(&'a Expr),
    Window(&'a WindowSpec),
}

fn validate_nodes<'a>(roots: impl IntoIterator<Item = Node<'a>>) -> Result<(), &'static str> {
    inspect_nodes(roots, |_| Ok(true))
}

fn inspect_nodes<'a>(
    roots: impl IntoIterator<Item = Node<'a>>,
    mut inspect: impl FnMut(&Node<'a>) -> Result<bool, &'static str>,
) -> Result<(), &'static str> {
    let mut pending: Vec<_> = roots.into_iter().map(|root| (root, 0)).collect();
    while let Some((node, depth)) = pending.pop() {
        if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
            return Err(DEPTH_ERROR);
        }
        if !inspect(&node)? {
            continue;
        }
        let mut push = |node| pending.push((node, depth + 1));
        match node {
            Node::Projection(projection) => match projection {
                Projection::Function(_, arguments) => {
                    for argument in arguments {
                        push(Node::Projection(argument));
                    }
                }
                Projection::Window { args, window, .. } => {
                    for argument in args {
                        push(Node::Projection(argument));
                    }
                    push(Node::Window(window));
                }
                Projection::Expression(filter, _) => push(Node::Filter(filter)),
                _ => {}
            },
            Node::Filter(filter) => match filter {
                Filter::CompareExpr { lhs, rhs, .. } => {
                    push(Node::Expr(lhs));
                    push(Node::Expr(rhs));
                }
                Filter::And(left, right) | Filter::Or(left, right) => {
                    push(Node::Filter(left));
                    push(Node::Filter(right));
                }
                Filter::Not(inner) => push(Node::Filter(inner)),
                _ => {}
            },
            Node::Expr(expression) => match expression {
                Expr::BinaryOp { lhs, rhs, .. } => {
                    push(Node::Expr(lhs));
                    push(Node::Expr(rhs));
                }
                Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
                    push(Node::Expr(operand))
                }
                Expr::Cast { inner, .. } => push(Node::Expr(inner)),
                Expr::FunctionCall { args, .. } => {
                    for argument in args {
                        push(Node::Expr(argument));
                    }
                }
                Expr::WindowFunctionCall { args, window, .. } => {
                    for argument in args {
                        push(Node::Expr(argument));
                    }
                    push(Node::Window(window));
                }
                Expr::Case {
                    branches, else_, ..
                } => {
                    for (condition, value) in branches {
                        push(Node::Expr(condition));
                        push(Node::Expr(value));
                    }
                    if let Some(value) = else_ {
                        push(Node::Expr(value));
                    }
                }
                Expr::InList { target, values, .. } => {
                    push(Node::Expr(target));
                    for value in values {
                        push(Node::Expr(value));
                    }
                }
                Expr::Between {
                    target, low, high, ..
                } => {
                    push(Node::Expr(target));
                    push(Node::Expr(low));
                    push(Node::Expr(high));
                }
                _ => {}
            },
            Node::Window(window) => {
                for expression in &window.partition_by {
                    push(Node::Expr(expression));
                }
                for item in &window.order_by {
                    push(Node::Expr(&item.expr));
                }
                if let Some(frame) = &window.frame {
                    for bound in std::iter::once(&frame.start).chain(frame.end.as_ref()) {
                        if let WindowFrameBound::Preceding(expression)
                        | WindowFrameBound::Following(expression) = bound
                        {
                            push(Node::Expr(expression));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Canonical group binding, compiled after resolving SELECT aliases.
/// `key` retains the native raw record binding; `output_label` is the visible name.
#[derive(Debug, Clone)]
pub struct AggregateGroupBinding {
    pub expression: Expr,
    pub key: Option<String>,
    pub output_label: String,
    /// The name of the value in the record of a group. It is `key`, unless
    /// another output of the `SELECT` list has that name.
    pub record_name: String,
}

/// A column in `GROUP BY`, and how to read its value from the record of a group.
struct GroupedColumn {
    /// The name without its table, if it is a column of the table in `FROM`.
    own: Option<String>,
    written: FieldRef,
    in_record: FieldRef,
    relation: [String; 2],
}

impl GroupedColumn {
    fn of(query: &TableQuery, binding: &AggregateGroupBinding) -> Option<Self> {
        let Expr::Column { field, .. } = &binding.expression else {
            return None;
        };
        let relation = relation_names(query);
        let shadowed = binding.key.as_ref() != Some(&binding.record_name);
        Some(Self {
            own: own_column(&relation, field).map(str::to_string),
            written: field.clone(),
            in_record: if shadowed {
                FieldRef::column("", &binding.record_name)
            } else {
                field.clone()
            },
            relation,
        })
    }

    fn is(&self, field: &FieldRef) -> bool {
        *field == self.written
            || self.own.as_deref().is_some_and(|own| {
                own_column(&self.relation, field).is_some_and(|name| name.eq_ignore_ascii_case(own))
            })
    }
}

/// The names that the query may write before a column of its table.
fn relation_names(query: &TableQuery) -> [String; 2] {
    let alias = query.alias.as_ref().unwrap_or(&query.table);
    [query.table.clone(), alias.clone()]
}

/// The name of `field` without its table, if it is a column of that table.
fn own_column<'a>(relation: &[String; 2], field: &'a FieldRef) -> Option<&'a str> {
    match field {
        FieldRef::TableColumn { table, column } if table.is_empty() || relation.contains(table) => {
            Some(column.as_str())
        }
        _ => None,
    }
}

/// Backend-specific expression admission (for example native H3 resolution checks).
/// Structural GROUP BY rules and their diagnostics remain canonical.
pub trait AggregateShapeHost {
    type Error;
    fn validate_projection(&self, projection: &Projection) -> Result<(), Self::Error>;
    fn validate_group_expression(&self, expression: &Expr) -> Result<(), Self::Error>;
    fn query_error(&self, message: String) -> Self::Error;
    /// Whether the table in `FROM` has a column `name`.
    fn is_column(&self, name: &str) -> bool;
}

/// `is_column` tells whether the table in `FROM` has a column with a name.
pub fn prepare_aggregate_group_bindings(
    query: &TableQuery,
    is_column: &dyn Fn(&str) -> bool,
) -> Result<Vec<AggregateGroupBinding>, &'static str> {
    validate_aggregate_planning_depth(query)?;
    compile_group_bindings(query, &effective_table_projections(query), is_column)
}

fn compile_group_bindings(
    query: &TableQuery,
    projections: &[Projection],
    is_column: &dyn Fn(&str) -> bool,
) -> Result<Vec<AggregateGroupBinding>, &'static str> {
    let group_by = effective_table_group_by_exprs(query);
    validate_nodes(
        projections
            .iter()
            .map(Node::Projection)
            .chain(group_by.iter().map(Node::Expr)),
    )?;
    let mut resolved = resolve_group_by_names(query, projections, &group_by, is_column);
    validate_nodes(resolved.iter().map(Node::Expr))?;
    let bindings = bind_groups(projections, &resolved);
    // `SELECT id AS name … GROUP BY name` can't mean the column `name`, because
    // `id` would not be grouped. Then it is the name of the `SELECT` list.
    let mut changed = false;
    for (written, resolved) in group_by.iter().zip(&mut resolved) {
        let Some(name) = bare_name(written) else {
            continue;
        };
        let selected = projections.iter().find(|projection| {
            projection_name(projection).eq_ignore_ascii_case(name)
                && !has_aggregate_projections(std::slice::from_ref(projection))
        });
        if let Some(projection) = selected.filter(|projection| {
            !is_grouped(&bindings, projection)
                && computed_group_projection(query, &bindings, projection).is_none()
        }) {
            if let Some((expression, _)) = projection_to_expr(projection) {
                *resolved = expression;
                changed = true;
            }
        }
    }
    if !changed {
        return Ok(bindings);
    }
    validate_nodes(resolved.iter().map(Node::Expr))?;
    Ok(bind_groups(projections, &resolved))
}

/// The name in `GROUP BY name`, which has no table.
fn bare_name(expression: &Expr) -> Option<&str> {
    match expression {
        Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } if table.is_empty() => Some(column.as_str()),
        _ => None,
    }
}

fn bind_groups(projections: &[Projection], groups: &[Expr]) -> Vec<AggregateGroupBinding> {
    groups
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, expression)| {
            let key = group_expr_key(&expression);
            let output_label = group_output_label(projections, &expression);
            let is_column = matches!(expression, Expr::Column { .. });
            let shadowed = key.as_ref().filter(|_| is_column).is_some_and(|key| {
                projections.iter().any(|projection| {
                    output_name(projection).eq_ignore_ascii_case(key)
                        && projection_group_key(projection)
                            .is_none_or(|own| !own.eq_ignore_ascii_case(key))
                })
            });
            let record_name = match &key {
                Some(_) if shadowed => format!("__reddb_group_{index}"),
                Some(key) => key.clone(),
                None => output_label.clone(),
            };
            AggregateGroupBinding {
                expression,
                key,
                output_label,
                record_name,
            }
        })
        .collect()
}

/// The name of a `SELECT` item in the answer.
fn output_name(projection: &Projection) -> String {
    visible_aggregate_output_name_unchecked(projection)
        .map_or_else(|| projection_name(projection), |(_, name)| name)
}

/// Whether the query has a column `name`: the table has it, or the `SELECT`
/// list reads it. A collection of documents doesn't say which fields it has.
fn names_column(
    query: &TableQuery,
    projections: &[Projection],
    is_column: &dyn Fn(&str) -> bool,
    name: &str,
) -> bool {
    if is_column(name) {
        return true;
    }
    let relation = relation_names(query);
    projections.iter().any(|projection| {
        let mut reads = false;
        if let Some((expression, _)) = projection_to_expr(projection) {
            visit_expr(&expression, &mut |part| {
                if let Expr::Column { field, .. } = part {
                    reads |= own_column(&relation, field)
                        .is_some_and(|column| column.eq_ignore_ascii_case(name));
                }
            });
        }
        reads
    })
}

/// The first column in `expression` that is not grouped and that `counts`.
/// The arguments of an aggregate may read every column.
fn ungrouped_column(
    query: &TableQuery,
    bindings: &[AggregateGroupBinding],
    expression: &Expr,
    counts: &dyn Fn(&FieldRef) -> bool,
) -> Option<String> {
    let columns: Vec<_> = bindings
        .iter()
        .filter_map(|binding| GroupedColumn::of(query, binding))
        .collect();
    let mut found = None;
    let _ = inspect_nodes([Node::Expr(expression)], |node| {
        let Node::Expr(part) = node else {
            return Ok(true);
        };
        match part {
            Expr::Column { field, .. } => {
                if found.is_none() && !columns.iter().any(|group| group.is(field)) && counts(field)
                {
                    found = Some(field_ref_name(field));
                }
            }
            Expr::FunctionCall { name, .. }
                if is_aggregate_function(&name.to_ascii_uppercase()) =>
            {
                return Ok(false);
            }
            Expr::Literal { .. } => {}
            _ => {
                let grouped = render_expr_signature_unchecked(part).is_some_and(|signature| {
                    bindings
                        .iter()
                        .any(|binding| binding.key.as_ref() == Some(&signature))
                });
                return Ok(!grouped);
            }
        }
        Ok(true)
    });
    found
}

/// A `SELECT` item computed from grouped columns only, such as `UPPER(name)`
/// with `GROUP BY name`.
fn computed_group_projection(
    query: &TableQuery,
    bindings: &[AggregateGroupBinding],
    projection: &Projection,
) -> Option<(Expr, String)> {
    if bindings.is_empty()
        || has_aggregate_projections(std::slice::from_ref(projection))
        || is_grouped(bindings, projection)
    {
        return None;
    }
    let (expression, alias) = projection_to_expr(projection)?;
    let mut computable = !matches!(expression, Expr::Column { .. });
    visit_expr(&expression, &mut |part| match part {
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => computable = false,
        Expr::FunctionCall { name, .. } if is_aggregate_function(&name.to_ascii_uppercase()) => {
            computable = false;
        }
        _ => {}
    });
    if !computable || ungrouped_column(query, bindings, &expression, &|_| true).is_some() {
        return None;
    }
    let label = alias.unwrap_or_else(|| projection_name(projection));
    Some((expression, label))
}

fn is_grouped(bindings: &[AggregateGroupBinding], projection: &Projection) -> bool {
    projection_group_key(projection).is_some_and(|group_key| {
        bindings
            .iter()
            .filter_map(|binding| binding.key.as_ref())
            .any(|entry| entry.eq_ignore_ascii_case(&group_key))
    })
}

pub fn validate_aggregate_projection_shape_with_host<H: AggregateShapeHost>(
    host: &H,
    query: &TableQuery,
) -> Result<(), H::Error> {
    validate_aggregate_planning_depth(query).map_err(|message| host.query_error(message.into()))?;
    let effective_projections = effective_table_projections(query);
    let is_column = |name: &str| host.is_column(name);
    let bindings = compile_group_bindings(query, &effective_projections, &is_column)
        .map_err(|message| host.query_error(message.into()))?;
    let has_group_by = !bindings.is_empty();

    for projection in &effective_projections {
        host.validate_projection(projection)?;

        if matches!(
            projection,
            Projection::Function(name, _)
                if is_aggregate_function(base_function_name(name))
        ) {
            continue;
        }

        if let Some((expr, label)) = computed_aggregate_projection(projection) {
            inspect_nodes([Node::Expr(&expr)], |node| match node {
                Node::Expr(Expr::Column { field, .. })
                    if !bindings
                        .iter()
                        .filter_map(|binding| binding.key.as_deref())
                        .any(|key| key.eq_ignore_ascii_case(&field_ref_name(field))) =>
                {
                    Err("references a column outside GROUP BY")
                }
                Node::Expr(Expr::FunctionCall { name, .. })
                    if is_aggregate_function(&name.to_ascii_uppercase()) =>
                {
                    Ok(false)
                }
                Node::Expr(Expr::Subquery { .. } | Expr::WindowFunctionCall { .. }) => {
                    Err("contains a subquery or window function")
                }
                _ => Ok(true),
            })
            .map_err(|error| host.query_error(format!("projection `{label}` {error}")))?;
            continue;
        }

        if is_grouped(&bindings, projection)
            || computed_group_projection(query, &bindings, projection).is_some()
        {
            continue;
        }

        let label = projection_name(projection);
        let message = if has_group_by {
            format!("projection `{label}` must appear in GROUP BY or be an aggregate")
        } else {
            format!(
                "projection `{label}` must be an aggregate because the query contains aggregate functions"
            )
        };
        return Err(host.query_error(message));
    }

    for binding in &bindings {
        host.validate_group_expression(&binding.expression)?;
    }

    if let Some(having) = effective_table_having_filter(query) {
        // A column that is not grouped has no value here. PostgreSQL refuses
        // `SUM(v) AS v … HAVING v > 20`, here it is the name of the output.
        let relation = relation_names(query);
        let is_column = |field: &FieldRef| match field {
            FieldRef::TableColumn { table, column } if table.is_empty() => {
                let is_output = effective_projections
                    .iter()
                    .any(|projection| output_name(projection).eq_ignore_ascii_case(column));
                !is_output && names_column(query, &effective_projections, &is_column, column)
            }
            field => own_column(&relation, field).is_some(),
        };
        if let Some(column) =
            ungrouped_column(query, &bindings, &filter_to_expr(&having), &is_column)
        {
            return Err(host.query_error(format!(
                "column `{column}` in HAVING must appear in GROUP BY or be used in an aggregate"
            )));
        }
    }

    Ok(())
}

/// A name in `GROUP BY` is a column of the table first, and only then a name of
/// the `SELECT` list, as in PostgreSQL.
fn resolve_group_by_names(
    query: &TableQuery,
    projections: &[Projection],
    group_by: &[Expr],
    is_column: &dyn Fn(&str) -> bool,
) -> Vec<Expr> {
    let relation = relation_names(query);
    let is_the_column = |projection: &Projection, name: &str| {
        projection_to_expr(projection).is_some_and(|(expression, _)| {
            matches!(&expression, Expr::Column { field, .. }
                if own_column(&relation, field)
                    .is_some_and(|column| column.eq_ignore_ascii_case(name)))
        })
    };
    let has_name = |projection: &Projection, name: &str| {
        projection_name(projection).eq_ignore_ascii_case(name)
    };
    group_by
        .iter()
        .map(|expr| {
            let Some(column) = bare_name(expr) else {
                return expr.clone();
            };
            let selected = if names_column(query, projections, is_column, column) {
                // The `SELECT` list can write the same column as `t.name`.
                let mut same = projections
                    .iter()
                    .filter(|projection| is_the_column(projection, column));
                same.clone()
                    .find(|projection| has_name(projection, column))
                    .or_else(|| same.next())
            } else {
                // Rows can't be grouped by an aggregate.
                projections
                    .iter()
                    .filter(|item| !has_aggregate_projections(std::slice::from_ref(item)))
                    .find(|projection| has_name(projection, column))
            };
            selected
                .and_then(|projection| projection_to_expr(projection).map(|(expr, _)| expr))
                .unwrap_or_else(|| expr.clone())
        })
        .collect()
}

fn group_output_label(projections: &[Projection], group_expr: &Expr) -> String {
    projections
        .iter()
        .find_map(|projection| {
            let key = projection_group_key(projection)?;
            if group_expr_key(group_expr)
                .is_some_and(|group_key| key.eq_ignore_ascii_case(&group_key))
            {
                Some(projection_name(projection))
            } else {
                None
            }
        })
        .unwrap_or_else(|| group_expr_key(group_expr).unwrap_or_else(|| "group".to_string()))
}

fn projection_group_key(projection: &Projection) -> Option<String> {
    match projection {
        Projection::Column(column) => Some(column.clone()),
        Projection::Field(FieldRef::TableColumn { table, column }, _) if table.is_empty() => {
            Some(column.clone())
        }
        Projection::Field(field, _) => Some(field_ref_name(field)),
        Projection::Function(name, args) if base_function_name(name) == "TIME_BUCKET" => {
            render_time_bucket_group_expr(args)
        }
        Projection::Function(_, _) => render_projection_signature(projection),
        _ => None,
    }
}

fn render_time_bucket_group_expr(args: &[Projection]) -> Option<String> {
    let rendered = args
        .iter()
        .map(render_group_by_argument)
        .collect::<Option<Vec<_>>>()?;
    Some(format!("TIME_BUCKET({})", rendered.join(",")))
}

fn render_group_by_argument(arg: &Projection) -> Option<String> {
    match arg {
        Projection::Column(column) => Some(
            literal_text(column)
                .map(str::to_string)
                .unwrap_or_else(|| column.clone()),
        ),
        Projection::All => Some("*".to_string()),
        _ => None,
    }
}

fn group_expr_key(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column { field, .. } => Some(field_ref_name(field)),
        _ => render_expr_signature(expr),
    }
}
