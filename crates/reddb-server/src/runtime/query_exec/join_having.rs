//! Bind HAVING to group keys and aggregate slots, then evaluate it before projection.

use super::{join_aggregate_argument, JoinAggregateGroup, JoinAggregateInput, JoinGroupColumn};
use crate::storage::query::evaluator::EvalError;
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{BinOp, Expr, FieldRef, Projection, UnaryOp};
use reddb_rql::sql_lowering::expr_to_projection;
use reddb_types::Value;
use std::cell::Cell;

enum HavingValue<'a> {
    Group(JoinGroupColumn<'a>),
    Aggregate { index: usize, as_float: bool },
}

pub(super) struct JoinHaving<'a> {
    predicate: Expr,
    references: Vec<HavingValue<'a>>,
    sensitive_literal: bool,
    pub(super) aggregates: Vec<Projection>,
    pub(super) arguments: Vec<JoinAggregateInput>,
}

impl<'a> JoinHaving<'a> {
    pub(super) fn compile(
        predicate: &'a Expr,
        group_column: &impl Fn(&'a FieldRef) -> RedDBResult<JoinGroupColumn<'a>>,
        visible_count: usize,
    ) -> RedDBResult<Self> {
        if matches!(predicate, Expr::Literal { value, .. } if !matches!(value, Value::Boolean(_) | Value::Null | Value::Secret(_)))
        {
            return Err(RedDBError::Query(
                "HAVING requires a boolean expression".into(),
            ));
        }
        let mut plan = Self {
            predicate: Expr::lit(Value::Null),
            references: Vec::new(),
            sensitive_literal: false,
            aggregates: Vec::new(),
            arguments: Vec::new(),
        };
        plan.predicate = plan.bind(predicate, group_column, visible_count, false)?;
        visit_expr(&plan.predicate, &mut |expr| {
            plan.sensitive_literal |= matches!(
                expr,
                Expr::Literal {
                    value: Value::Secret(_),
                    ..
                }
            );
        });
        Ok(plan)
    }

    fn bind(
        &mut self,
        expr: &'a Expr,
        group_column: &impl Fn(&'a FieldRef) -> RedDBResult<JoinGroupColumn<'a>>,
        visible_count: usize,
        arithmetic: bool,
    ) -> RedDBResult<Expr> {
        let reference = match expr {
            Expr::Column { field, .. } => HavingValue::Group(group_column(field)?),
            Expr::FunctionCall { name, args, .. } => {
                let projection = expr_to_projection(expr).ok_or_else(|| {
                    RedDBError::Query("unsupported HAVING aggregate on joins".into())
                })?;
                let argument = join_aggregate_argument(&projection, args.first())?;
                let position = visible_count + self.aggregates.len();
                self.aggregates.push(projection);
                self.arguments.push(argument);
                // Arithmetic on AVG retains its existing floating behavior.
                // Comparisons consume the exact decimal result.
                HavingValue::Aggregate {
                    index: position,
                    as_float: arithmetic && name.eq_ignore_ascii_case("AVG"),
                }
            }
            Expr::Literal { .. } => return Ok(expr.clone()),
            Expr::BinaryOp { op, lhs, rhs, .. } => {
                let arithmetic = matches!(
                    op,
                    BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod
                );
                return Ok(Expr::binop(
                    *op,
                    self.bind(lhs, group_column, visible_count, arithmetic)?,
                    self.bind(rhs, group_column, visible_count, arithmetic)?,
                ));
            }
            Expr::UnaryOp { op, operand, span } => {
                return Ok(Expr::UnaryOp {
                    op: *op,
                    operand: Box::new(self.bind(
                        operand,
                        group_column,
                        visible_count,
                        *op == UnaryOp::Neg,
                    )?),
                    span: *span,
                });
            }
            Expr::IsNull {
                operand,
                negated,
                span,
            } => {
                return Ok(Expr::IsNull {
                    operand: Box::new(self.bind(operand, group_column, visible_count, false)?),
                    negated: *negated,
                    span: *span,
                });
            }
            Expr::Between {
                target,
                low,
                high,
                negated,
                span,
            } => {
                return Ok(Expr::Between {
                    target: Box::new(self.bind(target, group_column, visible_count, false)?),
                    low: Box::new(self.bind(low, group_column, visible_count, false)?),
                    high: Box::new(self.bind(high, group_column, visible_count, false)?),
                    negated: *negated,
                    span: *span,
                });
            }
            Expr::InList {
                target,
                values,
                negated,
                span,
            } => {
                return Ok(Expr::InList {
                    target: Box::new(self.bind(target, group_column, visible_count, false)?),
                    values: values
                        .iter()
                        .map(|value| self.bind(value, group_column, visible_count, false))
                        .collect::<RedDBResult<_>>()?,
                    negated: *negated,
                    span: *span,
                });
            }
            _ => {
                return Err(RedDBError::Query(
                    "unsupported HAVING expression on joins".into(),
                ))
            }
        };

        // Every original column or aggregate reference is bound above. The
        // rewritten expression addresses only these slots, never SELECT aliases.
        let slot = self.references.len().to_string();
        self.references.push(reference);
        Ok(Expr::col(FieldRef::column("", &slot)))
    }

    pub(super) fn group_columns(&self) -> impl Iterator<Item = &JoinGroupColumn<'a>> {
        self.references
            .iter()
            .filter_map(|reference| match reference {
                HavingValue::Group(column) => Some(column),
                HavingValue::Aggregate { .. } => None,
            })
    }

    pub(super) fn matches(
        &self,
        group: &JoinAggregateGroup,
        values: &[(Value, bool)],
    ) -> RedDBResult<bool> {
        let sensitive = Cell::new(self.sensitive_literal);
        let row = |field: &FieldRef| {
            let FieldRef::TableColumn { column, .. } = field else {
                return None;
            };
            let reference = self.references.get(column.parse::<usize>().ok()?)?;
            let (value, is_sensitive) = match reference {
                HavingValue::Group(key) => {
                    (&group.values[key.index], group.sensitive_keys[key.index])
                }
                HavingValue::Aggregate { index, as_float } => {
                    let (value, is_sensitive) = &values[*index];
                    if *as_float {
                        if let Value::DecimalText(decimal) = value {
                            sensitive.set(sensitive.get() || *is_sensitive);
                            return decimal.parse::<f64>().ok().map(Value::Float);
                        }
                    }
                    (value, *is_sensitive)
                }
            };
            sensitive.set(sensitive.get() || is_sensitive);
            Some(value.clone())
        };

        match crate::runtime::expr_eval::evaluate_typed_expr_with_secret_literals(
            &self.predicate,
            &row,
        ) {
            Ok(Value::Boolean(value)) => Ok(value),
            Ok(Value::Null) => Ok(false),
            Ok(_) => Err(RedDBError::Query(
                "HAVING requires a boolean expression".into(),
            )),
            Err(error) => Err(RedDBError::Query(
                if sensitive.get() && !matches!(error, EvalError::ReadLimitExceeded { .. }) {
                    "secret expression evaluation failed".into()
                } else {
                    error.to_string()
                },
            )),
        }
    }
}
