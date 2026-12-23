//! Give a literal the type of the column it is compared with (B-402).
//!
//! Dates and exact decimals arrive as text or as another kind of number. Read
//! once per statement, they compare by value, match the keys of an index and
//! can be looked up in a long `IN` list. Text that the type cannot read has no
//! place in the order of its values, and `NOT` would match every row.

use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::{RedDB, RedDBError};
use reddb_rql::ast::{
    BinOp, Expr, FieldRef, Filter, OnConflictAction, QueryExpr, TableQuery, UnaryOp,
};
use reddb_rql::sql_lowering::filter_to_expr;
use reddb_types::value_compare::{is_unreadable_text, text_as_type};
use reddb_types::{DataType, Value};
use std::cell::OnceCell;
use std::sync::Arc;

/// The types of the columns of one table, read from its contract at most once.
pub(super) struct ColumnTypes<'a> {
    db: &'a RedDB,
    table: &'a str,
    alias: &'a str,
    contract: OnceCell<Option<Arc<CollectionContract>>>,
}

impl<'a> ColumnTypes<'a> {
    pub(super) fn new(db: &'a RedDB, table: &'a str, alias: &'a str) -> Self {
        Self {
            db,
            table,
            alias,
            contract: OnceCell::new(),
        }
    }

    pub(super) fn get(&self, field: &FieldRef) -> Option<DataType> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if !table.is_empty() && table != self.table && table != self.alias {
            return None;
        }
        let contract = self
            .contract
            .get_or_init(|| self.db.collection_contract_arc(self.table))
            .as_ref()?;
        match contract.declared_columns.iter().find(|c| c.name == *column) {
            Some(declared) => DataType::from_sql_name(&declared.data_type)
                .or_else(|| reddb_types::knowledge::resolve_type_name(&declared.data_type)),
            None => self
                .is_time_column(&contract.declared_model, column)
                .then_some(DataType::TimestampMs),
        }
    }

    /// Columns that hold a moment as a plain number, without a declared type.
    fn is_time_column(&self, model: &CollectionModel, column: &str) -> bool {
        let built_in = matches!(
            column,
            "created_at" | "updated_at" | "rcreated_at" | "rupdated_at"
        );
        match model {
            CollectionModel::Graph(_) => built_in,
            CollectionModel::TimeSeries(_) => {
                built_in || matches!(column, "timestamp" | "timestamp_ns" | "time")
            }
            CollectionModel::Table(_) => {
                built_in
                    || self
                        .db
                        .hypertables()
                        .get(self.table)
                        .is_some_and(|spec| spec.time_column == column)
            }
            // A document has its own fields under these names.
            _ => false,
        }
    }
}

/// The literal as a value of the column's type, if that says the same.
pub(super) fn literal_as(value: &Value, target: DataType) -> Option<Value> {
    let exact = |number: String| reddb_types::coerce::coerce(&number, target, None).ok();
    match (target, value) {
        (DataType::Uuid, Value::Text(text)) => reddb_types::coerce::coerce(text, target, None).ok(),
        (_, Value::Text(text)) => text_as_type(text, target),
        (DataType::BigInt, Value::Integer(number)) => Some(Value::BigInt(*number)),
        (DataType::BigInt, Value::UnsignedInteger(number)) => {
            i64::try_from(*number).ok().map(Value::BigInt)
        }
        (DataType::Decimal, Value::Integer(number) | Value::BigInt(number)) => {
            exact(number.to_string())
        }
        (DataType::Decimal, Value::UnsignedInteger(number)) => exact(number.to_string()),
        (DataType::Decimal, Value::Float(number)) => exact(number.to_string()),
        _ => None,
    }
}

/// The refusal of a write whose own condition compares a column with text that
/// is no value of its type. The row policies of the table are not read here.
pub(super) fn refuse_write(db: &RedDB, statement: &QueryExpr) -> Option<RedDBError> {
    let (table, condition, filter) = match statement {
        // With another table in the statement, the expression evaluator tests
        // the rows. It refuses such a comparison itself.
        QueryExpr::Update(update) if update.source.is_none() => (
            &update.table,
            update.where_expr.as_ref(),
            update.filter.as_ref(),
        ),
        QueryExpr::Delete(delete) if delete.source.is_none() => (
            &delete.table,
            delete.where_expr.as_ref(),
            delete.filter.as_ref(),
        ),
        QueryExpr::Insert(insert) => match insert.on_conflict.as_ref().map(|clause| &clause.action)
        {
            Some(OnConflictAction::DoUpdate { predicate, .. }) => {
                (&insert.table, predicate.as_ref(), None)
            }
            _ => return None,
        },
        _ => return None,
    };
    let columns = ColumnTypes::new(db, table, table);
    unreadable(&columns, condition, filter, false)
}

/// The same for a read. `=` and `<>` keep their answer: no value equals the text.
pub(super) fn refuse_read(db: &RedDB, query: &TableQuery) -> Option<RedDBError> {
    if query.source.is_some() {
        return None;
    }
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let columns = ColumnTypes::new(db, &query.table, alias);
    unreadable(
        &columns,
        query.where_expr.as_ref(),
        query.filter.as_ref(),
        true,
    )
}

fn unreadable(
    columns: &ColumnTypes<'_>,
    condition: Option<&Expr>,
    filter: Option<&Filter>,
    only_order: bool,
) -> Option<RedDBError> {
    match (condition, filter) {
        (Some(condition), _) => find(columns, condition, only_order),
        (None, Some(filter)) => find(columns, &filter_to_expr(filter), only_order),
        (None, None) => None,
    }
}

fn find(columns: &ColumnTypes<'_>, expr: &Expr, only_order: bool) -> Option<RedDBError> {
    let next = |expr: &Expr| find(columns, expr, only_order);
    let pair = |column: &Expr, text: &Expr| refusal(columns, column, text);
    match expr {
        Expr::BinaryOp { op, lhs, rhs, .. } => match op {
            BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                pair(lhs, rhs).or_else(|| pair(rhs, lhs))
            }
            BinOp::Eq | BinOp::Ne if !only_order => pair(lhs, rhs).or_else(|| pair(rhs, lhs)),
            BinOp::And | BinOp::Or => next(lhs).or_else(|| next(rhs)),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOp::Not,
            operand,
            ..
        } => next(operand),
        Expr::Between {
            target, low, high, ..
        } => pair(target, low).or_else(|| pair(target, high)),
        Expr::InList { target, values, .. } if !only_order => {
            values.iter().find_map(|value| pair(target, value))
        }
        _ => None,
    }
}

fn refusal(columns: &ColumnTypes<'_>, column: &Expr, text: &Expr) -> Option<RedDBError> {
    let (
        Expr::Column { field, .. },
        Expr::Literal {
            value: Value::Text(text),
            ..
        },
    ) = (column, text)
    else {
        return None;
    };
    let target = columns.get(field)?;
    let FieldRef::TableColumn { column, .. } = field else {
        return None;
    };
    is_unreadable_text(text, target).then(|| {
        let shown: String = text.chars().take(64).collect();
        RedDBError::Query(format!(
            "column '{column}' cannot be compared with '{shown}', which is not a value of type \
             {target}"
        ))
    })
}
