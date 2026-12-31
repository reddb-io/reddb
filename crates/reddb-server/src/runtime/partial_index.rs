//! Partial index (`CREATE INDEX ... WHERE <predicate>`) compilation, evaluation,
//! and sound query-predicate implication checking.
//!
//! Data-plane cost sketch:
//! - Predicate evaluation during write/backfill touches O(AST nodes, typically 1-5)
//!   in-memory value comparisons (~50-200 ns/row), negligible vs page/B-tree updates.
//! - Planner implication runs once per query plan with hard depth (64) and conjunct (64) caps.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;

use reddb_engine::query::evaluator::evaluate;
use reddb_engine::query::runtime::values::{runtime_exact_numeric_cmp, runtime_values_equal};
use reddb_rql::ast::{BinOp, CompareOp, Expr, FieldRef, Filter, UnaryOp};
use reddb_rql::lexer::Token;
use reddb_rql::limits::{PARTIAL_INDEX_MAX_CONJUNCTS, PARTIAL_INDEX_PREDICATE_MAX_DEPTH};
use reddb_rql::parser::{Parser, ParserLimits};
use reddb_rql::schema_expression::is_schema_expression_pure_scalar;
use reddb_rql::sql_lowering::{boolean_column_test, expr_to_filter};
use reddb_types::{DataType, Value};

use crate::physical::CollectionContract;
use crate::storage::query::planner::index_only::is_reserved_envelope_column;
use crate::storage::{EntityData, EntityId, EntityKind, UnifiedEntity};
use crate::{RedDBError, RedDBResult};

const PREDICATE_MAX_AST_NODES: usize = 1_024;
const PREDICATE_MAX_IN_LIST_ITEMS: usize = 256;
const PREDICATE_MAX_SQL_BYTES: usize = 65_536;

/// Compiled, validated partial-index `WHERE` predicate.
#[derive(Debug, Clone)]
pub struct CompiledIndexPredicate {
    /// Original trimmed SQL text persisted to `red.index.registry`, DDL dumps, and replication.
    pub sql: Arc<str>,
    /// Table-qualifier-normalized expression evaluated with SQL 3-valued logic.
    pub expr: Arc<Expr>,
    /// Lowered, optionally type-bound `Filter` used for planner implication checks.
    pub filter: Arc<Filter>,
    /// Sorted, deduplicated column names referenced by the predicate.
    pub columns: Arc<[String]>,
    /// Deterministic canonical string hashed into `SecondaryIndexIdentity.definition`.
    pub canonical_identity: Arc<str>,
}

impl CompiledIndexPredicate {
    /// Parse, validate, and compile a partial index predicate from SQL source text.
    pub fn compile_from_sql(
        sql: &str,
        table_name: &str,
        contract: Option<&CollectionContract>,
    ) -> RedDBResult<Self> {
        let trimmed = sql.trim();
        crate::bail_if!(
            trimmed.is_empty(),
            Query,
            "partial index WHERE predicate cannot be empty"
        );
        let limits = ParserLimits {
            max_tokens: 1_024,
            max_input_bytes: PREDICATE_MAX_SQL_BYTES,
            ..ParserLimits::default()
        };
        let mut parser = Parser::with_limits(trimmed, limits)
            .map_err(|err| RedDBError::Query(format!("invalid partial index predicate: {err}")))?;
        let expr = parser
            .parse_expr()
            .map_err(|err| RedDBError::Query(format!("invalid partial index predicate: {err}")))?;
        crate::bail_if!(
            !matches!(parser.peek(), Token::Eof),
            Query,
            "invalid partial index predicate: unexpected trailing input"
        );
        Self::compile_from_expr(&expr, trimmed, table_name, contract)
    }

    /// Validate and compile a parsed AST `Expr` as a partial index predicate.
    pub fn compile_from_expr(
        expr: &Expr,
        raw_sql: &str,
        table_name: &str,
        contract: Option<&CollectionContract>,
    ) -> RedDBResult<Self> {
        let trimmed = raw_sql.trim();
        crate::bail_if!(
            trimmed.is_empty(),
            Query,
            "partial index WHERE predicate cannot be empty"
        );
        crate::bail_if!(
            trimmed.len() > PREDICATE_MAX_SQL_BYTES,
            Query,
            "partial index WHERE predicate exceeds maximum length of {PREDICATE_MAX_SQL_BYTES} bytes"
        );
        let mut columns_set = BTreeSet::new();
        let mut node_count = 0usize;
        let normalized_expr =
            validate_and_normalize_expr(expr, table_name, 1, &mut node_count, &mut columns_set)?;
        let mut filter = expr_to_filter(&normalized_expr);
        // Ensure top-level conjunct count is bounded.
        let mut conjunct_count = 0usize;
        count_conjuncts(&filter, 1, &mut conjunct_count)?;
        crate::bail_if!(
            conjunct_count > PARTIAL_INDEX_MAX_CONJUNCTS,
            Query,
            "partial index WHERE predicate exceeds maximum conjunct count ({PARTIAL_INDEX_MAX_CONJUNCTS})"
        );
        let mut canonical_identity = String::with_capacity(trimmed.len() + 32);
        write_canonical_expr(&normalized_expr, 1, &mut canonical_identity)?;
        if let Some(contract) = contract {
            bind_filter_with_contract(contract, &mut filter);
        }
        let columns: Vec<String> = columns_set.into_iter().collect();
        Ok(Self {
            sql: Arc::from(trimmed),
            expr: Arc::new(normalized_expr),
            filter: Arc::new(filter),
            columns: columns.into(),
            canonical_identity: Arc::from(canonical_identity),
        })
    }

    /// Re-bind the compiled filter's literals against a collection contract (e.g. on rehydration).
    pub fn with_contract(&self, contract: &CollectionContract) -> Self {
        let mut filter = (*self.filter).clone();
        bind_filter_with_contract(contract, &mut filter);
        Self {
            sql: Arc::clone(&self.sql),
            expr: Arc::clone(&self.expr),
            filter: Arc::new(filter),
            columns: Arc::clone(&self.columns),
            canonical_identity: Arc::clone(&self.canonical_identity),
        }
    }

    /// Estimated heap memory bytes for memory-budget accounting.
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.sql.len())
            .saturating_add(self.canonical_identity.len())
            .saturating_add(
                self.columns
                    .iter()
                    .map(|c| c.len().saturating_add(24))
                    .fold(0usize, usize::saturating_add),
            )
            .saturating_add(128)
    }

    /// Evaluate the partial predicate against a slice of `(column, value)` pairs using SQL 3VL.
    ///
    /// Returns `true` ONLY when evaluation succeeds and yields `Value::Boolean(true)`.
    /// `Value::Boolean(false)`, `Value::Null`, and evaluation errors return `false`.
    pub fn matches_fields(
        &self,
        fields: &[(String, Value)],
        is_document: bool,
        entity_id: EntityId,
    ) -> bool {
        let lookup = |field: &FieldRef| -> Option<Value> {
            let FieldRef::TableColumn { column, .. } = field else {
                return Some(Value::Null);
            };
            if let Some(val) = super::index_store::index_field_value_for_entity(
                fields,
                column,
                is_document,
                entity_id,
            ) {
                return Some(val.into_owned());
            }
            // Fall back to direct reverse lookup (handles NULL stored explicitly, since
            // `index_field_value_for_entity` may filter or unwrap).
            if let Some((_, val)) = fields.iter().rev().find(|(name, _)| name == column) {
                return Some(val.clone());
            }
            Some(Value::Null)
        };
        matches!(evaluate(&self.expr, &lookup), Ok(Value::Boolean(true)))
    }

    /// Evaluate the partial predicate against a `UnifiedEntity` using SQL 3VL.
    pub fn matches_entity(
        &self,
        entity: &UnifiedEntity,
        schema: Option<&[String]>,
        is_document: bool,
    ) -> bool {
        let logical_id = entity.logical_id();
        match (&entity.kind, &entity.data) {
            (EntityKind::TableRow { .. }, EntityData::Row(row)) => {
                let effective_schema = row.schema.as_deref().map(Vec::as_slice).or(schema);
                let lookup = |field: &FieldRef| -> Option<Value> {
                    let FieldRef::TableColumn { column, .. } = field else {
                        return Some(Value::Null);
                    };
                    if let Some(named) = &row.named {
                        if let Some(val) = named.get(column) {
                            return Some(val.clone());
                        }
                        if let Some(val) = super::index_store::index_field_value_from_entity(
                            column,
                            is_document,
                            logical_id,
                            |name| named.get(name),
                        ) {
                            return Some(val.into_owned());
                        }
                        return Some(Value::Null);
                    }
                    if let Some(cols) = effective_schema {
                        if let Some(pos) = cols.iter().position(|name| name == column) {
                            return Some(row.columns.get(pos).cloned().unwrap_or(Value::Null));
                        }
                        if let Some(val) = super::index_store::index_field_value_from_entity(
                            column,
                            is_document,
                            logical_id,
                            |name| {
                                cols.iter()
                                    .position(|candidate| candidate == name)
                                    .and_then(|pos| row.columns.get(pos))
                            },
                        ) {
                            return Some(val.into_owned());
                        }
                    }
                    Some(Value::Null)
                };
                matches!(evaluate(&self.expr, &lookup), Ok(Value::Boolean(true)))
            }
            (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(ts)) => {
                let lookup = |field: &FieldRef| -> Option<Value> {
                    let FieldRef::TableColumn { column, .. } = field else {
                        return Some(Value::Null);
                    };
                    let val = super::index_store::index_field_value_of_point(ts, column)
                        .map(|v| v.into_owned())
                        .unwrap_or(Value::Null);
                    Some(val)
                };
                matches!(evaluate(&self.expr, &lookup), Ok(Value::Boolean(true)))
            }
            _ => false,
        }
    }
}

/// Best-effort bounded extraction of table column names referenced in a raw `Expr`
/// (for early authorization / masking checks prior to full DDL validation).
pub(crate) fn extract_predicate_column_names(expr: &Expr, table_name: &str) -> Vec<String> {
    let mut columns = BTreeSet::new();
    let mut stack = vec![(expr, 1usize)];
    while let Some((node, depth)) = stack.pop() {
        if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
            break;
        }
        let next = depth + 1;
        match node {
            Expr::Column {
                field: FieldRef::TableColumn { table, column },
                ..
            } if (table.is_empty() || table.eq_ignore_ascii_case(table_name)) && column != "*" => {
                columns.insert(column.clone());
            }
            Expr::BinaryOp { lhs, rhs, .. } => {
                stack.push((lhs, next));
                stack.push((rhs, next));
            }
            Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
                stack.push((operand, next));
            }
            Expr::Cast { inner, .. } => stack.push((inner, next)),
            Expr::FunctionCall { args, .. } => {
                for arg in args {
                    stack.push((arg, next));
                }
            }
            Expr::Case {
                branches, else_, ..
            } => {
                for (c, v) in branches {
                    stack.push((c, next));
                    stack.push((v, next));
                }
                if let Some(other) = else_ {
                    stack.push((other, next));
                }
            }
            Expr::InList { target, values, .. } => {
                stack.push((target, next));
                for val in values {
                    stack.push((val, next));
                }
            }
            Expr::Between {
                target, low, high, ..
            } => {
                stack.push((target, next));
                stack.push((low, next));
                stack.push((high, next));
            }
            _ => {}
        }
    }
    columns.into_iter().collect()
}

fn is_partial_index_pure_function(name: &str) -> bool {
    if is_schema_expression_pure_scalar(name) {
        return true;
    }
    matches!(
        name.to_ascii_uppercase().as_str(),
        "LIKE"
            | "ILIKE"
            | "ENDS_WITH"
            | "NULLIF"
            | "SUBSTR"
            | "SUBSTRING"
            | "LEFT"
            | "RIGHT"
            | "REPLACE"
            | "BTRIM"
            | "MOD"
            | "GREATEST"
            | "LEAST"
    )
}

fn is_forbidden_system_column(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    is_reserved_envelope_column(&lower)
        || matches!(
            lower.as_str(),
            "_rid" | "_id" | "_xmin" | "_xmax" | "_tenant" | "_rtenant" | "_version"
        )
}

fn validate_and_normalize_expr(
    expr: &Expr,
    table_name: &str,
    depth: usize,
    node_count: &mut usize,
    columns: &mut BTreeSet<String>,
) -> RedDBResult<Expr> {
    crate::bail_if!(
        depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH,
        Query,
        "partial index WHERE predicate exceeds maximum nesting depth ({PARTIAL_INDEX_PREDICATE_MAX_DEPTH})"
    );
    *node_count = node_count.saturating_add(1);
    crate::bail_if!(
        *node_count > PREDICATE_MAX_AST_NODES,
        Query,
        "partial index WHERE predicate exceeds maximum expression size ({PREDICATE_MAX_AST_NODES} nodes)"
    );
    let next_depth = depth + 1;
    match expr {
        Expr::Literal { value, span } => Ok(Expr::Literal {
            value: value.clone(),
            span: *span,
        }),
        Expr::Column { field, span } => match field {
            FieldRef::TableColumn { table, column } => {
                crate::bail_if!(
                    !table.is_empty() && !table.eq_ignore_ascii_case(table_name),
                    Query,
                    "partial index WHERE predicate cannot reference external table '{table}'"
                );
                crate::bail_if!(
                    column == "*",
                    Query,
                    "partial index WHERE predicate cannot reference '*'"
                );
                crate::bail_if!(
                    is_forbidden_system_column(column),
                    Query,
                    "partial index WHERE predicate cannot reference system envelope column '{column}'"
                );
                columns.insert(column.clone());
                Ok(Expr::Column {
                    field: FieldRef::column("", column),
                    span: *span,
                })
            }
            other => Err(RedDBError::Query(format!(
                "partial index WHERE predicate requires local table columns, got {other:?}"
            ))),
        },
        Expr::Parameter { .. } => Err(RedDBError::Query(
            "partial index WHERE predicate cannot contain query parameters".to_string(),
        )),
        Expr::Subquery { .. } => Err(RedDBError::Query(
            "partial index WHERE predicate cannot contain subqueries".to_string(),
        )),
        Expr::WindowFunctionCall { name, .. } => Err(RedDBError::Query(format!(
            "partial index WHERE predicate cannot contain window function '{name}'"
        ))),
        Expr::BinaryOp { op, lhs, rhs, span } => {
            let lhs =
                validate_and_normalize_expr(lhs, table_name, next_depth, node_count, columns)?;
            let rhs =
                validate_and_normalize_expr(rhs, table_name, next_depth, node_count, columns)?;
            Ok(Expr::BinaryOp {
                op: *op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
                span: *span,
            })
        }
        Expr::UnaryOp { op, operand, span } => {
            let operand =
                validate_and_normalize_expr(operand, table_name, next_depth, node_count, columns)?;
            Ok(Expr::UnaryOp {
                op: *op,
                operand: Box::new(operand),
                span: *span,
            })
        }
        Expr::Cast {
            inner,
            target,
            span,
        } => {
            let inner =
                validate_and_normalize_expr(inner, table_name, next_depth, node_count, columns)?;
            Ok(Expr::Cast {
                inner: Box::new(inner),
                target: *target,
                span: *span,
            })
        }
        Expr::IsNull {
            operand,
            negated,
            span,
        } => {
            let operand =
                validate_and_normalize_expr(operand, table_name, next_depth, node_count, columns)?;
            Ok(Expr::IsNull {
                operand: Box::new(operand),
                negated: *negated,
                span: *span,
            })
        }
        Expr::InList {
            target,
            values,
            negated,
            span,
        } => {
            crate::bail_if!(
                values.len() > PREDICATE_MAX_IN_LIST_ITEMS,
                Query,
                "partial index WHERE predicate IN list exceeds {PREDICATE_MAX_IN_LIST_ITEMS} items"
            );
            let target =
                validate_and_normalize_expr(target, table_name, next_depth, node_count, columns)?;
            let mut normalized_values = Vec::with_capacity(values.len());
            for val in values {
                normalized_values.push(validate_and_normalize_expr(
                    val, table_name, next_depth, node_count, columns,
                )?);
            }
            Ok(Expr::InList {
                target: Box::new(target),
                values: normalized_values,
                negated: *negated,
                span: *span,
            })
        }
        Expr::Between {
            target,
            low,
            high,
            negated,
            span,
        } => {
            let target =
                validate_and_normalize_expr(target, table_name, next_depth, node_count, columns)?;
            let low =
                validate_and_normalize_expr(low, table_name, next_depth, node_count, columns)?;
            let high =
                validate_and_normalize_expr(high, table_name, next_depth, node_count, columns)?;
            Ok(Expr::Between {
                target: Box::new(target),
                low: Box::new(low),
                high: Box::new(high),
                negated: *negated,
                span: *span,
            })
        }
        Expr::Case {
            branches,
            else_,
            span,
        } => {
            let mut normalized_branches = Vec::with_capacity(branches.len());
            for (cond, val) in branches {
                let c =
                    validate_and_normalize_expr(cond, table_name, next_depth, node_count, columns)?;
                let v =
                    validate_and_normalize_expr(val, table_name, next_depth, node_count, columns)?;
                normalized_branches.push((c, v));
            }
            let normalized_else = match else_ {
                Some(other) => Some(Box::new(validate_and_normalize_expr(
                    other, table_name, next_depth, node_count, columns,
                )?)),
                None => None,
            };
            Ok(Expr::Case {
                branches: normalized_branches,
                else_: normalized_else,
                span: *span,
            })
        }
        Expr::FunctionCall { name, args, span } => {
            crate::bail_if!(
                !is_partial_index_pure_function(name),
                Query,
                "partial index WHERE predicate requires deterministic, immutable functions; '{name}' is not allowed"
            );
            let mut normalized_args = Vec::with_capacity(args.len());
            for arg in args {
                normalized_args.push(validate_and_normalize_expr(
                    arg, table_name, next_depth, node_count, columns,
                )?);
            }
            Ok(Expr::FunctionCall {
                name: name.to_ascii_uppercase(),
                args: normalized_args,
                span: *span,
            })
        }
    }
}

fn count_conjuncts(filter: &Filter, depth: usize, count: &mut usize) -> RedDBResult<()> {
    crate::bail_if!(
        depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH,
        Query,
        "partial index WHERE predicate exceeds maximum nesting depth ({PARTIAL_INDEX_PREDICATE_MAX_DEPTH})"
    );
    match filter {
        Filter::And(left, right) => {
            count_conjuncts(left, depth + 1, count)?;
            count_conjuncts(right, depth + 1, count)?;
        }
        _ => {
            *count = count.saturating_add(1);
        }
    }
    Ok(())
}

fn write_canonical_expr(expr: &Expr, depth: usize, out: &mut String) -> RedDBResult<()> {
    crate::bail_if!(
        depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH,
        Query,
        "partial index WHERE predicate exceeds maximum nesting depth ({PARTIAL_INDEX_PREDICATE_MAX_DEPTH})"
    );
    let next = depth + 1;
    match expr {
        Expr::Literal { value, .. } => {
            let _ = write!(out, "L({value:?})");
        }
        Expr::Column { field, .. } => match field {
            FieldRef::TableColumn { column, .. } => {
                let _ = write!(out, "C({})", column);
            }
            other => {
                let _ = write!(out, "F({other:?})");
            }
        },
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let _ = write!(out, "B({op:?},");
            write_canonical_expr(lhs, next, out)?;
            out.push(',');
            write_canonical_expr(rhs, next, out)?;
            out.push(')');
        }
        Expr::UnaryOp { op, operand, .. } => {
            let _ = write!(out, "U({op:?},");
            write_canonical_expr(operand, next, out)?;
            out.push(')');
        }
        Expr::Cast { inner, target, .. } => {
            let _ = write!(out, "CAST({target:?},");
            write_canonical_expr(inner, next, out)?;
            out.push(')');
        }
        Expr::IsNull {
            operand, negated, ..
        } => {
            let _ = write!(out, "NULL({},", u8::from(*negated));
            write_canonical_expr(operand, next, out)?;
            out.push(')');
        }
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => {
            let _ = write!(out, "IN({},", u8::from(*negated));
            write_canonical_expr(target, next, out)?;
            out.push('[');
            for (idx, val) in values.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_expr(val, next, out)?;
            }
            out.push_str("])");
        }
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => {
            let _ = write!(out, "BTW({},", u8::from(*negated));
            write_canonical_expr(target, next, out)?;
            out.push(',');
            write_canonical_expr(low, next, out)?;
            out.push(',');
            write_canonical_expr(high, next, out)?;
            out.push(')');
        }
        Expr::Case {
            branches, else_, ..
        } => {
            out.push_str("CASE(");
            for (cond, val) in branches {
                write_canonical_expr(cond, next, out)?;
                out.push(':');
                write_canonical_expr(val, next, out)?;
                out.push(';');
            }
            if let Some(other) = else_ {
                out.push_str("E:");
                write_canonical_expr(other, next, out)?;
            }
            out.push(')');
        }
        Expr::FunctionCall { name, args, .. } => {
            let _ = write!(out, "FN({}(", name.to_ascii_uppercase());
            for (idx, arg) in args.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_expr(arg, next, out)?;
            }
            out.push_str("))");
        }
        Expr::Parameter { .. } | Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
            return Err(RedDBError::Query(
                "unsupported node in canonical partial index predicate".to_string(),
            ));
        }
    }
    Ok(())
}

/// Render a validated partial index predicate AST back into SQL when raw source text is absent.
pub(crate) fn render_predicate_expr_sql(expr: &Expr) -> RedDBResult<String> {
    let mut out = String::new();
    write_predicate_expr_sql(expr, 1, &mut out)?;
    Ok(out)
}

fn write_predicate_expr_sql(expr: &Expr, depth: usize, out: &mut String) -> RedDBResult<()> {
    crate::bail_if!(
        depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH,
        Query,
        "partial index WHERE predicate exceeds maximum nesting depth ({PARTIAL_INDEX_PREDICATE_MAX_DEPTH})"
    );
    let next = depth + 1;
    match expr {
        Expr::Literal { value, .. } => match value {
            Value::BigInt(n) => {
                let _ = write!(out, "{n}");
            }
            other => out.push_str(&reddb_rql::renderer::render_value_sql(other)),
        },
        Expr::Column { field, .. } => match field {
            FieldRef::TableColumn { table, column } if table.is_empty() => {
                out.push_str(&reddb_rql::renderer::render_identifier(column));
            }
            FieldRef::TableColumn { table, column } => {
                let _ = write!(
                    out,
                    "{}.{}",
                    reddb_rql::renderer::render_identifier(table),
                    reddb_rql::renderer::render_identifier(column)
                );
            }
            other => {
                return Err(RedDBError::Query(format!(
                    "unsupported column reference in partial index predicate: {other:?}"
                )));
            }
        },
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let op_sql = match op {
                BinOp::Add => "+",
                BinOp::Sub => "-",
                BinOp::Mul => "*",
                BinOp::Div => "/",
                BinOp::Mod => "%",
                BinOp::Eq => "=",
                BinOp::Ne => "!=",
                BinOp::Lt => "<",
                BinOp::Le => "<=",
                BinOp::Gt => ">",
                BinOp::Ge => ">=",
                BinOp::IsDistinctFrom => "IS DISTINCT FROM",
                BinOp::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
                BinOp::And => "AND",
                BinOp::Or => "OR",
                other => {
                    return Err(RedDBError::Query(format!(
                        "unsupported operator in partial index predicate: {other:?}"
                    )));
                }
            };
            out.push('(');
            write_predicate_expr_sql(lhs, next, out)?;
            let _ = write!(out, " {op_sql} ");
            write_predicate_expr_sql(rhs, next, out)?;
            out.push(')');
        }
        Expr::UnaryOp { op, operand, .. } => {
            match op {
                UnaryOp::Neg => out.push_str("(-"),
                UnaryOp::Not => out.push_str("(NOT "),
            }
            write_predicate_expr_sql(operand, next, out)?;
            out.push(')');
        }
        Expr::Cast { inner, target, .. } => {
            out.push_str("CAST(");
            write_predicate_expr_sql(inner, next, out)?;
            let _ = write!(out, " AS {target})");
        }
        Expr::IsNull {
            operand, negated, ..
        } => {
            out.push('(');
            write_predicate_expr_sql(operand, next, out)?;
            if *negated {
                out.push_str(" IS NOT NULL)");
            } else {
                out.push_str(" IS NULL)");
            }
        }
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => {
            out.push('(');
            write_predicate_expr_sql(target, next, out)?;
            if *negated {
                out.push_str(" NOT IN (");
            } else {
                out.push_str(" IN (");
            }
            for (idx, val) in values.iter().enumerate() {
                if idx > 0 {
                    out.push_str(", ");
                }
                write_predicate_expr_sql(val, next, out)?;
            }
            out.push_str("))");
        }
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => {
            out.push('(');
            write_predicate_expr_sql(target, next, out)?;
            if *negated {
                out.push_str(" NOT BETWEEN ");
            } else {
                out.push_str(" BETWEEN ");
            }
            write_predicate_expr_sql(low, next, out)?;
            out.push_str(" AND ");
            write_predicate_expr_sql(high, next, out)?;
            out.push(')');
        }
        Expr::Case {
            branches, else_, ..
        } => {
            out.push_str("(CASE");
            for (cond, val) in branches {
                out.push_str(" WHEN ");
                write_predicate_expr_sql(cond, next, out)?;
                out.push_str(" THEN ");
                write_predicate_expr_sql(val, next, out)?;
            }
            if let Some(other) = else_ {
                out.push_str(" ELSE ");
                write_predicate_expr_sql(other, next, out)?;
            }
            out.push_str(" END)");
        }
        Expr::FunctionCall { name, args, .. } => {
            let _ = write!(out, "{name}(");
            for (idx, arg) in args.iter().enumerate() {
                if idx > 0 {
                    out.push_str(", ");
                }
                write_predicate_expr_sql(arg, next, out)?;
            }
            out.push(')');
        }
        Expr::Parameter { .. } | Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
            return Err(RedDBError::Query(
                "unsupported node in partial index predicate".to_string(),
            ));
        }
    }
    Ok(())
}

/// Bind typed literals in `filter` against `contract` column types (matching `bound_table_filter`).
pub(crate) fn bind_filter_with_contract(contract: &CollectionContract, filter: &mut Filter) {
    fn coerce_for_column(contract: &CollectionContract, field: &FieldRef, value: &mut Value) {
        let FieldRef::TableColumn { column, .. } = field else {
            return;
        };
        let Some(declared) = contract
            .declared_columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(column))
        else {
            return;
        };
        let Some(target) = DataType::from_sql_name(&declared.data_type)
            .or_else(|| reddb_types::knowledge::resolve_type_name(&declared.data_type))
        else {
            return;
        };
        match (&*value, target) {
            (Value::Integer(n), DataType::BigInt) => *value = Value::BigInt(*n),
            (Value::Integer(n), DataType::UnsignedInteger) if *n >= 0 => {
                *value = Value::UnsignedInteger(*n as u64);
            }
            (
                Value::Text(text),
                DataType::Uuid
                | DataType::Timestamp
                | DataType::TimestampMs
                | DataType::Date
                | DataType::Decimal,
            ) => {
                if let Ok(coerced) = reddb_types::coerce::coerce(text.as_ref(), target, None) {
                    *value = coerced;
                }
            }
            _ => {}
        }
    }

    fn visit(contract: &CollectionContract, filter: &mut Filter, depth: usize) {
        if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
            return;
        }
        match filter {
            Filter::Compare { field, value, .. } => coerce_for_column(contract, field, value),
            Filter::Between { field, low, high } => {
                coerce_for_column(contract, field, low);
                coerce_for_column(contract, field, high);
            }
            Filter::In { field, values } => {
                for value in values {
                    coerce_for_column(contract, field, value);
                }
            }
            Filter::And(left, right) | Filter::Or(left, right) => {
                visit(contract, left, depth + 1);
                visit(contract, right, depth + 1);
            }
            Filter::Not(inner) => visit(contract, inner, depth + 1),
            _ => {}
        }
    }

    visit(contract, filter, 1);
}

// ============================================================================
// Sound Query-Predicate Implication Checker
// ============================================================================

/// Returns `true` ONLY if every row satisfying `query` is guaranteed (under SQL 3-valued logic)
/// to also satisfy `index_pred`.
///
/// Fail-closed: returns `false` if `query` is `None`, if AST depth or conjunct count exceeds
/// `PARTIAL_INDEX_PREDICATE_MAX_DEPTH` / `PARTIAL_INDEX_MAX_CONJUNCTS`, or whenever implication
/// cannot be soundly proven.
pub(crate) fn query_implies_index_predicate(query: Option<&Filter>, index_pred: &Filter) -> bool {
    let Some(query) = query else {
        return false;
    };
    implies_filter(query, index_pred, 0)
}

/// Given `query` where `query => index_pred` already holds, strip any top-level `AND` conjunct
/// `Q_k` from `query` that is proven by `index_pred` (i.e. `index_pred => Q_k`).
///
/// Soundness invariant: for every row `r` stored in the partial index (`index_pred(r) == true`),
/// `strip_implied_conjuncts(Some(Q), P)(r)` evaluates identically to `Q(r)`.
pub(crate) fn strip_implied_conjuncts(
    query: Option<&Filter>,
    index_pred: &Filter,
) -> Option<Filter> {
    let query = query?;
    let mut leaves = Vec::new();
    if !flatten_and_refs(query, 0, &mut leaves) {
        return Some(query.clone());
    }
    let mut remaining: Vec<Filter> = Vec::with_capacity(leaves.len());
    for leaf in leaves {
        if !implies_filter(index_pred, leaf, 0) {
            remaining.push(leaf.clone());
        }
    }
    remaining
        .into_iter()
        .reduce(|left, right| Filter::And(Box::new(left), Box::new(right)))
}

fn flatten_and_refs<'a>(filter: &'a Filter, depth: usize, out: &mut Vec<&'a Filter>) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH || out.len() >= PARTIAL_INDEX_MAX_CONJUNCTS {
        return false;
    }
    match filter {
        Filter::And(left, right) => {
            flatten_and_refs(left, depth + 1, out) && flatten_and_refs(right, depth + 1, out)
        }
        _ => {
            out.push(filter);
            out.len() <= PARTIAL_INDEX_MAX_CONJUNCTS
        }
    }
}

/// Unwrap double negations, boolean shorthand (`NOT col = false` => `col = true`),
/// `NOT (IS NULL)` / `NOT (IS NOT NULL)`, and De Morgan `NOT (A OR B)` => `(NOT A) AND (NOT B)`.
#[derive(Debug, Clone)]
enum NormalizedFilter<'a> {
    Ref(&'a Filter),
    Owned(Box<Filter>),
}

impl<'a> NormalizedFilter<'a> {
    fn as_filter(&self) -> &Filter {
        match self {
            Self::Ref(f) => f,
            Self::Owned(f) => f.as_ref(),
        }
    }
}

fn normalize_step<'a>(filter: &'a Filter, depth: usize) -> Option<NormalizedFilter<'a>> {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return None;
    }
    if let Some((Expr::Column { field, .. }, expected)) = boolean_column_test(filter) {
        return Some(NormalizedFilter::Owned(Box::new(Filter::Compare {
            field: field.clone(),
            op: CompareOp::Eq,
            value: Value::Boolean(expected),
        })));
    }
    match filter {
        Filter::Not(inner) => match inner.as_ref() {
            Filter::Not(double_inner) => normalize_step(double_inner, depth + 1),
            Filter::IsNull(field) => Some(NormalizedFilter::Owned(Box::new(Filter::IsNotNull(
                field.clone(),
            )))),
            Filter::IsNotNull(field) => Some(NormalizedFilter::Owned(Box::new(Filter::IsNull(
                field.clone(),
            )))),
            Filter::Or(left, right) => Some(NormalizedFilter::Owned(Box::new(Filter::And(
                Box::new(Filter::Not(left.clone())),
                Box::new(Filter::Not(right.clone())),
            )))),
            other => {
                if let Some((Expr::Column { field, .. }, expected)) = boolean_column_test(other) {
                    return Some(NormalizedFilter::Owned(Box::new(Filter::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: Value::Boolean(!expected),
                    })));
                }
                if let Filter::Compare {
                    field,
                    op: CompareOp::Eq,
                    value: Value::Boolean(expected),
                } = other
                {
                    return Some(NormalizedFilter::Owned(Box::new(Filter::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: Value::Boolean(!expected),
                    })));
                }
                Some(NormalizedFilter::Ref(filter))
            }
        },
        _ => Some(NormalizedFilter::Ref(filter)),
    }
}

fn collect_normalized_conjuncts(filter: &Filter, depth: usize, out: &mut Vec<Filter>) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH || out.len() >= PARTIAL_INDEX_MAX_CONJUNCTS {
        return false;
    }
    let Some(norm) = normalize_step(filter, depth) else {
        return false;
    };
    match norm.as_filter() {
        Filter::And(left, right) => {
            collect_normalized_conjuncts(left, depth + 1, out)
                && collect_normalized_conjuncts(right, depth + 1, out)
        }
        other => {
            out.push(other.clone());
            out.len() <= PARTIAL_INDEX_MAX_CONJUNCTS
        }
    }
}

fn implies_filter(query: &Filter, target: &Filter, depth: usize) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return false;
    }
    let mut target_conjuncts = Vec::new();
    if !collect_normalized_conjuncts(target, depth, &mut target_conjuncts) {
        return false;
    }
    let mut query_conjuncts = Vec::new();
    if !collect_normalized_conjuncts(query, depth, &mut query_conjuncts) {
        return false;
    }
    target_conjuncts
        .iter()
        .all(|t| conjuncts_imply_atom(&query_conjuncts, t, depth + 1))
}

fn conjuncts_imply_atom(q_conjuncts: &[Filter], target: &Filter, depth: usize) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return false;
    }
    // Direct exact match against any query conjunct (handles OR == OR, Not == Not, etc.).
    if q_conjuncts
        .iter()
        .any(|q| filters_canonically_equal(q, target, depth + 1))
    {
        return true;
    }
    // Right-hand OR: Q => (P_a OR P_b) if Q => P_a or Q => P_b.
    if let Filter::Or(p_left, p_right) = target {
        if conjuncts_imply_filter_with_conjuncts(q_conjuncts, p_left, depth + 1)
            || conjuncts_imply_filter_with_conjuncts(q_conjuncts, p_right, depth + 1)
        {
            return true;
        }
    }
    // Target BETWEEN lo AND hi is equivalent to (col >= lo) AND (col <= hi).
    if let Filter::Between { field, low, high } = target {
        if !low.is_null() && !high.is_null() {
            let ge = Filter::Compare {
                field: field.clone(),
                op: CompareOp::Ge,
                value: low.clone(),
            };
            let le = Filter::Compare {
                field: field.clone(),
                op: CompareOp::Le,
                value: high.clone(),
            };
            if conjuncts_imply_atom(q_conjuncts, &ge, depth + 1)
                && conjuncts_imply_atom(q_conjuncts, &le, depth + 1)
            {
                return true;
            }
        }
    }
    // Single query conjunct implies target.
    for (idx, q) in q_conjuncts.iter().enumerate() {
        if atom_implies_atom(q, target, depth + 1) {
            return true;
        }
        // Left-hand OR: (A OR B) AND rest => target iff (A AND rest => target) AND (B AND rest => target).
        if let Filter::Or(q_left, q_right) = q {
            if depth + 2 <= PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
                let mut left_branch = Vec::with_capacity(q_conjuncts.len() + 1);
                let mut right_branch = Vec::with_capacity(q_conjuncts.len() + 1);
                let mut ok = true;
                for (other_idx, other) in q_conjuncts.iter().enumerate() {
                    if other_idx != idx {
                        left_branch.push(other.clone());
                        right_branch.push(other.clone());
                    }
                }
                ok &= collect_normalized_conjuncts(q_left, depth + 1, &mut left_branch);
                ok &= collect_normalized_conjuncts(q_right, depth + 1, &mut right_branch);
                if ok
                    && conjuncts_imply_atom(&left_branch, target, depth + 2)
                    && conjuncts_imply_atom(&right_branch, target, depth + 2)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn conjuncts_imply_filter_with_conjuncts(
    q_conjuncts: &[Filter],
    target: &Filter,
    depth: usize,
) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return false;
    }
    let mut target_conjuncts = Vec::new();
    if !collect_normalized_conjuncts(target, depth, &mut target_conjuncts) {
        return false;
    }
    target_conjuncts
        .iter()
        .all(|t| conjuncts_imply_atom(q_conjuncts, t, depth + 1))
}

fn column_name(field: &FieldRef) -> Option<&str> {
    match field {
        FieldRef::TableColumn { column, .. } => Some(column.as_str()),
        _ => None,
    }
}

fn same_column(left: &FieldRef, right: &FieldRef) -> bool {
    match (column_name(left), column_name(right)) {
        (Some(l), Some(r)) => l == r,
        _ => false,
    }
}

fn flip_compare_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}

/// Exact, sound value ordering for implication proofs.
///
/// Only compares values within exact compatible type families (exact numbers, identical-type
/// strings/timestamps/dates/UUIDs/booleans). Returns `None` for NULL, NaN, or cross-family pairs.
fn compare_values_exact(left: &Value, right: &Value) -> Option<Ordering> {
    if left.is_null() || right.is_null() {
        return None;
    }
    if let Some(ord) = runtime_exact_numeric_cmp(left, right) {
        return Some(ord);
    }
    match (left, right) {
        (Value::Text(a), Value::Text(b)) => Some(a.as_ref().cmp(b.as_ref())),
        (Value::Boolean(a), Value::Boolean(b)) => Some(a.cmp(b)),
        (Value::Timestamp(a), Value::Timestamp(b)) => Some(a.cmp(b)),
        (Value::TimestampMs(a), Value::TimestampMs(b)) => Some(a.cmp(b)),
        (Value::Date(a), Value::Date(b)) => Some(a.cmp(b)),
        (Value::Uuid(a), Value::Uuid(b)) => Some(a.cmp(b)),
        (Value::Float(a), Value::Float(b)) if !a.is_nan() && !b.is_nan() => a.partial_cmp(b),
        (Value::Decimal(a), Value::Decimal(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn values_exact_equal(left: &Value, right: &Value) -> bool {
    if left.is_null() || right.is_null() {
        return false;
    }
    if let Some(ord) = compare_values_exact(left, right) {
        return ord.is_eq();
    }
    runtime_values_equal(left, right)
}

fn atom_implies_atom(q: &Filter, p: &Filter, depth: usize) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return false;
    }
    if filters_canonically_equal(q, p, depth + 1) {
        return true;
    }
    // Any strict predicate on `col` implies `col IS NOT NULL`.
    if let Filter::IsNotNull(p_field) = p {
        if filter_implies_not_null(q, p_field) {
            return true;
        }
    }
    // `q` is `col BETWEEN lo AND hi` (non-null): treat as `(col >= lo) AND (col <= hi)`.
    if let Filter::Between { field, low, high } = q {
        if !low.is_null() && !high.is_null() {
            let ge = Filter::Compare {
                field: field.clone(),
                op: CompareOp::Ge,
                value: low.clone(),
            };
            let le = Filter::Compare {
                field: field.clone(),
                op: CompareOp::Le,
                value: high.clone(),
            };
            if atom_implies_atom(&ge, p, depth + 1) || atom_implies_atom(&le, p, depth + 1) {
                return true;
            }
        }
    }
    // `q` is `col IN (v_1, ..., v_m)`: every non-null `v_i` implies `p`.
    if let Filter::In { field, values } = q {
        if values.len() <= PREDICATE_MAX_IN_LIST_ITEMS {
            let non_null: Vec<&Value> = values.iter().filter(|v| !v.is_null()).collect();
            if !non_null.is_empty()
                && non_null.iter().all(|v| {
                    let eq = Filter::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: (*v).clone(),
                    };
                    atom_implies_atom(&eq, p, depth + 1)
                })
            {
                return true;
            }
        }
    }
    // Ordered comparison & equality subsumption on the same column.
    if let Filter::Compare {
        field: q_field,
        op: q_op,
        value: q_val,
    } = q
    {
        if q_val.is_null() {
            return false;
        }
        match p {
            Filter::Compare {
                field: p_field,
                op: p_op,
                value: p_val,
            } if same_column(q_field, p_field) && !p_val.is_null() => {
                return compare_implies(*q_op, q_val, *p_op, p_val);
            }
            Filter::In {
                field: p_field,
                values: p_vals,
            } if *q_op == CompareOp::Eq
                && same_column(q_field, p_field)
                && p_vals.len() <= PREDICATE_MAX_IN_LIST_ITEMS =>
            {
                return p_vals.iter().any(|pv| values_exact_equal(q_val, pv));
            }
            Filter::Between {
                field: p_field,
                low: p_lo,
                high: p_hi,
            } if *q_op == CompareOp::Eq
                && same_column(q_field, p_field)
                && !p_lo.is_null()
                && !p_hi.is_null() =>
            {
                return compare_implies(CompareOp::Eq, q_val, CompareOp::Ge, p_lo)
                    && compare_implies(CompareOp::Eq, q_val, CompareOp::Le, p_hi);
            }
            _ => {}
        }
    }
    false
}

fn filter_implies_not_null(q: &Filter, target_field: &FieldRef) -> bool {
    match q {
        Filter::IsNotNull(field) => same_column(field, target_field),
        Filter::Compare { field, value, .. } => {
            same_column(field, target_field) && !value.is_null()
        }
        Filter::Between { field, low, high } => {
            same_column(field, target_field) && !low.is_null() && !high.is_null()
        }
        Filter::In { field, values } => {
            same_column(field, target_field) && values.iter().any(|v| !v.is_null())
        }
        Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => same_column(field, target_field),
        Filter::CompareFields { left, right, .. } => {
            same_column(left, target_field) || same_column(right, target_field)
        }
        _ => false,
    }
}

fn compare_implies(q_op: CompareOp, q_val: &Value, p_op: CompareOp, p_val: &Value) -> bool {
    let Some(ord) = compare_values_exact(q_val, p_val) else {
        return false;
    };
    match (q_op, p_op) {
        (CompareOp::Eq, CompareOp::Eq) => ord.is_eq(),
        (CompareOp::Eq, CompareOp::Ne) => !ord.is_eq(),
        (CompareOp::Eq, CompareOp::Gt) => ord.is_gt(),
        (CompareOp::Eq, CompareOp::Ge) => !ord.is_lt(),
        (CompareOp::Eq, CompareOp::Lt) => ord.is_lt(),
        (CompareOp::Eq, CompareOp::Le) => !ord.is_gt(),

        (CompareOp::Gt, CompareOp::Gt) | (CompareOp::Gt, CompareOp::Ge) => !ord.is_lt(),
        (CompareOp::Gt, CompareOp::Ne) => !ord.is_lt(),

        (CompareOp::Ge, CompareOp::Gt) => ord.is_gt(),
        (CompareOp::Ge, CompareOp::Ge) => !ord.is_lt(),
        (CompareOp::Ge, CompareOp::Ne) => ord.is_gt(),

        (CompareOp::Lt, CompareOp::Lt) | (CompareOp::Lt, CompareOp::Le) => !ord.is_gt(),
        (CompareOp::Lt, CompareOp::Ne) => !ord.is_gt(),

        (CompareOp::Le, CompareOp::Lt) => ord.is_lt(),
        (CompareOp::Le, CompareOp::Le) => !ord.is_gt(),
        (CompareOp::Le, CompareOp::Ne) => ord.is_lt(),

        (CompareOp::Ne, CompareOp::Ne) => ord.is_eq(),
        _ => false,
    }
}

fn filters_canonically_equal(left: &Filter, right: &Filter, depth: usize) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return false;
    }
    match (left, right) {
        (
            Filter::Compare {
                field: lf,
                op: lo,
                value: lv,
            },
            Filter::Compare {
                field: rf,
                op: ro,
                value: rv,
            },
        ) => same_column(lf, rf) && lo == ro && values_exact_equal(lv, rv),
        (Filter::IsNull(lf), Filter::IsNull(rf))
        | (Filter::IsNotNull(lf), Filter::IsNotNull(rf)) => same_column(lf, rf),
        (
            Filter::Between {
                field: lf,
                low: ll,
                high: lh,
            },
            Filter::Between {
                field: rf,
                low: rl,
                high: rh,
            },
        ) => same_column(lf, rf) && values_exact_equal(ll, rl) && values_exact_equal(lh, rh),
        (
            Filter::In {
                field: lf,
                values: lv,
            },
            Filter::In {
                field: rf,
                values: rv,
            },
        ) => {
            same_column(lf, rf)
                && lv.len() == rv.len()
                && lv.len() <= PREDICATE_MAX_IN_LIST_ITEMS
                && lv
                    .iter()
                    .all(|a| rv.iter().any(|b| values_exact_equal(a, b)))
                && rv
                    .iter()
                    .all(|b| lv.iter().any(|a| values_exact_equal(a, b)))
        }
        (
            Filter::Like {
                field: lf,
                pattern: lp,
            },
            Filter::Like {
                field: rf,
                pattern: rp,
            },
        ) => same_column(lf, rf) && lp == rp,
        (
            Filter::StartsWith {
                field: lf,
                prefix: lp,
            },
            Filter::StartsWith {
                field: rf,
                prefix: rp,
            },
        ) => same_column(lf, rf) && lp == rp,
        (
            Filter::EndsWith {
                field: lf,
                suffix: ls,
            },
            Filter::EndsWith {
                field: rf,
                suffix: rs,
            },
        ) => same_column(lf, rf) && ls == rs,
        (
            Filter::Contains {
                field: lf,
                substring: ls,
            },
            Filter::Contains {
                field: rf,
                substring: rs,
            },
        ) => same_column(lf, rf) && ls == rs,
        (
            Filter::CompareFields {
                left: ll,
                op: lo,
                right: lr,
            },
            Filter::CompareFields {
                left: rl,
                op: ro,
                right: rr,
            },
        ) => {
            (same_column(ll, rl) && same_column(lr, rr) && lo == ro)
                || (same_column(ll, rr) && same_column(lr, rl) && *lo == flip_compare_op(*ro))
        }
        (
            Filter::CompareExpr {
                lhs: ll,
                op: lo,
                rhs: lr,
            },
            Filter::CompareExpr {
                lhs: rl,
                op: ro,
                rhs: rr,
            },
        ) => {
            lo == ro
                && exprs_canonically_equal(ll, rl, depth + 1)
                && exprs_canonically_equal(lr, rr, depth + 1)
        }
        (Filter::And(la, lb), Filter::And(ra, rb)) | (Filter::Or(la, lb), Filter::Or(ra, rb)) => {
            (filters_canonically_equal(la, ra, depth + 1)
                && filters_canonically_equal(lb, rb, depth + 1))
                || (filters_canonically_equal(la, rb, depth + 1)
                    && filters_canonically_equal(lb, ra, depth + 1))
        }
        (Filter::Not(l), Filter::Not(r)) => filters_canonically_equal(l, r, depth + 1),
        _ => false,
    }
}

fn exprs_canonically_equal(left: &Expr, right: &Expr, depth: usize) -> bool {
    if depth > PARTIAL_INDEX_PREDICATE_MAX_DEPTH {
        return false;
    }
    let next = depth + 1;
    match (left, right) {
        (Expr::Literal { value: lv, .. }, Expr::Literal { value: rv, .. }) => {
            (lv.is_null() && rv.is_null()) || values_exact_equal(lv, rv)
        }
        (Expr::Column { field: lf, .. }, Expr::Column { field: rf, .. }) => same_column(lf, rf),
        (
            Expr::BinaryOp {
                op: lo,
                lhs: ll,
                rhs: lr,
                ..
            },
            Expr::BinaryOp {
                op: ro,
                lhs: rl,
                rhs: rr,
                ..
            },
        ) => {
            lo == ro
                && exprs_canonically_equal(ll, rl, next)
                && exprs_canonically_equal(lr, rr, next)
        }
        (
            Expr::UnaryOp {
                op: lo, operand: l, ..
            },
            Expr::UnaryOp {
                op: ro, operand: r, ..
            },
        ) => lo == ro && exprs_canonically_equal(l, r, next),
        (
            Expr::Cast {
                inner: li,
                target: lt,
                ..
            },
            Expr::Cast {
                inner: ri,
                target: rt,
                ..
            },
        ) => lt == rt && exprs_canonically_equal(li, ri, next),
        (
            Expr::IsNull {
                operand: l,
                negated: ln,
                ..
            },
            Expr::IsNull {
                operand: r,
                negated: rn,
                ..
            },
        ) => ln == rn && exprs_canonically_equal(l, r, next),
        (
            Expr::InList {
                target: lt,
                values: lv,
                negated: ln,
                ..
            },
            Expr::InList {
                target: rt,
                values: rv,
                negated: rn,
                ..
            },
        ) => {
            ln == rn
                && lv.len() == rv.len()
                && exprs_canonically_equal(lt, rt, next)
                && lv
                    .iter()
                    .zip(rv.iter())
                    .all(|(a, b)| exprs_canonically_equal(a, b, next))
        }
        (
            Expr::Between {
                target: lt,
                low: ll,
                high: lh,
                negated: ln,
                ..
            },
            Expr::Between {
                target: rt,
                low: rl,
                high: rh,
                negated: rn,
                ..
            },
        ) => {
            ln == rn
                && exprs_canonically_equal(lt, rt, next)
                && exprs_canonically_equal(ll, rl, next)
                && exprs_canonically_equal(lh, rh, next)
        }
        (
            Expr::FunctionCall {
                name: ln, args: la, ..
            },
            Expr::FunctionCall {
                name: rn, args: ra, ..
            },
        ) => {
            ln.eq_ignore_ascii_case(rn)
                && la.len() == ra.len()
                && la
                    .iter()
                    .zip(ra.iter())
                    .all(|(a, b)| exprs_canonically_equal(a, b, next))
        }
        (
            Expr::Case {
                branches: lb,
                else_: le,
                ..
            },
            Expr::Case {
                branches: rb,
                else_: re,
                ..
            },
        ) => {
            lb.len() == rb.len()
                && lb.iter().zip(rb.iter()).all(|((lc, lv), (rc, rv))| {
                    exprs_canonically_equal(lc, rc, next) && exprs_canonically_equal(lv, rv, next)
                })
                && match (le, re) {
                    (Some(l), Some(r)) => exprs_canonically_equal(l, r, next),
                    (None, None) => true,
                    _ => false,
                }
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_filter(sql: &str) -> Filter {
        let compiled = CompiledIndexPredicate::compile_from_sql(sql, "t", None)
            .unwrap_or_else(|err| panic!("failed to compile {sql:?}: {err}"));
        (*compiled.filter).clone()
    }

    fn parse_query_filter(sql: &str) -> Filter {
        let mut parser = Parser::new(sql).expect("valid query filter sql");
        let expr = parser.parse_expr().expect("valid expr");
        expr_to_filter(&expr)
    }

    #[test]
    fn validation_rejects_volatile_subquery_param_window_and_system_columns() {
        for bad in [
            "created_at > NOW()",
            "created_at > CURRENT_TIMESTAMP()",
            "score > RANDOM()",
            "id = UUID_V4()",
            "id = $1",
            "id IN (SELECT id FROM other)",
            "COUNT(id) > 1",
            "SUM(amount) > 0",
            "ROW_NUMBER() OVER (ORDER BY id) = 1",
            "rid > 10",
            "rtenant = 'a'",
            "other_table.status = 'active'",
        ] {
            let err = CompiledIndexPredicate::compile_from_sql(bad, "t", None)
                .expect_err(&format!("expected predicate {bad:?} to be rejected"));
            assert!(!err.to_string().is_empty());
        }
    }

    #[test]
    fn validation_accepts_deterministic_expressions_and_normalizes_columns() {
        let pred = CompiledIndexPredicate::compile_from_sql(
            "t.deleted_at IS NULL AND LOWER(status) = 'active'",
            "t",
            None,
        )
        .expect("valid predicate");
        assert_eq!(pred.columns.as_ref(), &["deleted_at", "status"]);
        assert!(pred.matches_fields(
            &[
                ("deleted_at".into(), Value::Null),
                ("status".into(), Value::text("ACTIVE")),
            ],
            false,
            EntityId::new(1),
        ));
        assert!(!pred.matches_fields(
            &[
                ("deleted_at".into(), Value::Integer(100)),
                ("status".into(), Value::text("ACTIVE")),
            ],
            false,
            EntityId::new(2),
        ));
        // Missing `deleted_at` resolves as NULL => matches `deleted_at IS NULL`.
        assert!(pred.matches_fields(
            &[("status".into(), Value::text("active"))],
            false,
            EntityId::new(3),
        ));
        // Missing `status` resolves as NULL => `LOWER(NULL) = 'active'` is NULL => false!
        assert!(!pred.matches_fields(
            &[("deleted_at".into(), Value::Null)],
            false,
            EntityId::new(4),
        ));
    }

    #[test]
    fn implication_checks_exact_null_range_set_and_disjunction() {
        let p_soft = parse_filter("deleted_at IS NULL AND archived_at IS NULL");
        assert!(!query_implies_index_predicate(None, &p_soft));
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter(
                "deleted_at IS NULL AND archived_at IS NULL"
            )),
            &p_soft
        ));
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter(
                "t.archived_at IS NULL AND t.deleted_at IS NULL AND id > 10"
            )),
            &p_soft
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("deleted_at IS NULL")),
            &p_soft
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("deleted_at IS NOT NULL")),
            &p_soft
        ));

        // Strict ops imply IS NOT NULL.
        let p_not_null = parse_filter("email IS NOT NULL");
        for q in [
            "email = 'a@b.com'",
            "email <> 'a@b.com'",
            "email > 'a'",
            "email BETWEEN 'a' AND 'z'",
            "email IN ('a', 'b')",
            "email LIKE 'a%'",
        ] {
            assert!(
                query_implies_index_predicate(Some(&parse_query_filter(q)), &p_not_null),
                "expected `{q}` to imply `email IS NOT NULL`"
            );
        }
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("email IS NULL")),
            &p_not_null
        ));

        // Ordered range subsumption.
        let p_gt5 = parse_filter("x > 5");
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("x > 10")),
            &p_gt5
        ));
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("x = 10")),
            &p_gt5
        ));
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("x >= 6")),
            &p_gt5
        ));
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("x BETWEEN 6 AND 8")),
            &p_gt5
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("x >= 5")),
            &p_gt5
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("x > 3")),
            &p_gt5
        ));

        // Set membership subsumption.
        let p_in = parse_filter("status IN ('a', 'b', 'c')");
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("status = 'a'")),
            &p_in
        ));
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("status IN ('a', 'b')")),
            &p_in
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("status IN ('a', 'z')")),
            &p_in
        ));

        // Disjunction handling.
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("x > 10 OR x > 7")),
            &p_gt5
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("x > 10 OR x > 3")),
            &p_gt5
        ));
        let p_or = parse_filter("status = 'open' OR status = 'pending'");
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("status = 'open'")),
            &p_or
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("status = 'closed'")),
            &p_or
        ));

        // Boolean shorthand normalization (`flag` <=> `flag = true`).
        let p_flag = parse_filter("is_active = true");
        assert!(query_implies_index_predicate(
            Some(&parse_query_filter("is_active")),
            &p_flag
        ));
        assert!(!query_implies_index_predicate(
            Some(&parse_query_filter("NOT is_active")),
            &p_flag
        ));
    }

    #[test]
    fn strip_implied_conjuncts_preserves_stronger_query_constraints() {
        let p_soft = parse_filter("deleted_at IS NULL AND archived_at IS NULL");
        let q_exact = parse_query_filter("deleted_at IS NULL AND archived_at IS NULL");
        assert!(strip_implied_conjuncts(Some(&q_exact), &p_soft).is_none());

        let q_extra =
            parse_query_filter("deleted_at IS NULL AND archived_at IS NULL AND tenant_id = 7");
        let residual =
            strip_implied_conjuncts(Some(&q_extra), &p_soft).expect("tenant_id = 7 must remain");
        assert!(filters_canonically_equal(
            &residual,
            &parse_query_filter("tenant_id = 7"),
            0
        ));

        // Stronger query range `x > 10` against `WHERE x > 5`: `x > 10` MUST NOT be stripped!
        let p_gt5 = parse_filter("x > 5");
        let q_gt10 = parse_query_filter("x > 10");
        let residual = strip_implied_conjuncts(Some(&q_gt10), &p_gt5)
            .expect("x > 10 is stronger than x > 5 and must stay in residual filter");
        assert!(filters_canonically_equal(&residual, &q_gt10, 0));
    }
}
