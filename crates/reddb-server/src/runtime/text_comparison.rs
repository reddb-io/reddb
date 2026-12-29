//! Give a literal the type of the column it is compared with (B-402).
//!
//! Dates and exact decimals arrive as text or as another kind of number. Read
//! once per statement, they compare by value, match the keys of an index and
//! can be looked up in a long `IN` list. Text that the type cannot read has no
//! place in the order of its values, and `NOT` would match every row.

use crate::catalog::CollectionModel;
use crate::physical::{CollectionContract, DeclaredColumnContract};
use crate::{RedDB, RedDBError, RedDBResult};
use reddb_rql::ast::{
    BinOp, CreatePolicyQuery, Expr, FieldRef, Filter, JoinQuery, OnConflictAction, QueryExpr,
    SelectItem, TableQuery, TableSource, UnaryOp,
};
use reddb_rql::sql_lowering::filter_to_expr;
use reddb_types::function_catalog;
use reddb_types::value_compare::{
    is_unreadable, list_as_type, number_as_moment, number_as_type, text_as_type,
};
use reddb_types::{CronSchedule, DataType, SqlTypeName, Value};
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
        let column = self.name_of(field)?;
        match self.declared(column) {
            Some(declared) => DataType::from_sql_name(&declared.data_type)
                .or_else(|| reddb_types::knowledge::resolve_type_name(&declared.data_type)),
            None => self
                .is_time_column(&self.contract()?.declared_model, column)
                .then_some(DataType::TimestampMs),
        }
    }

    /// The column, if the field belongs to this table.
    fn name_of<'f>(&self, field: &'f FieldRef) -> Option<&'f str> {
        match field {
            FieldRef::TableColumn { table, column }
                if table.is_empty() || table == self.table || table == self.alias =>
            {
                Some(column)
            }
            _ => None,
        }
    }

    fn declared(&self, column: &str) -> Option<&DeclaredColumnContract> {
        let columns = &self.contract()?.declared_columns;
        columns.iter().find(|declared| declared.name == column)
    }

    /// The literal as a value of the column's type, if that says the same. An
    /// index has only keys of that type.
    pub(super) fn literal(&self, field: &FieldRef, value: &Value) -> Option<Value> {
        let target = self.get(field)?;
        if target == DataType::Enum {
            return self.variant(field, value);
        }
        let typed = match value {
            Value::Text(text) if target == DataType::Cron => self.schedule(field, text),
            Value::Text(text) => text_as_type(text, target),
            Value::Array(_) | Value::Json(_) => list_as_type(value, target),
            number => number_as_type(number, target),
        };
        let number = match typed.as_ref().unwrap_or(value) {
            Value::Integer(number) | Value::BigInt(number) => *number,
            Value::UnsignedInteger(number) => i64::try_from(*number).ok()?,
            _ => return typed,
        };
        let is_moment = matches!(
            target,
            DataType::Date | DataType::Timestamp | DataType::TimestampMs
        );
        if is_moment && self.stores_moments(field) {
            return number_as_moment(number, target).or(typed);
        }
        typed
    }

    /// A CRON rule in the time zone that the column declares.
    fn schedule(&self, field: &FieldRef, text: &str) -> Option<Value> {
        let declared = self.declared(self.name_of(field)?)?;
        let sql_type = SqlTypeName::parse_declared(&declared.data_type);
        let timezone = reddb_types::cron::column_timezone(&sql_type).ok()?;
        let rule = CronSchedule::parse(text.trim(), timezone).ok()?;
        Some(Value::Cron(Arc::new(rule)))
    }

    /// The name of a variant as its place in the list, which is what a row holds.
    fn variant(&self, field: &FieldRef, value: &Value) -> Option<Value> {
        let name = match value {
            Value::Null | Value::EnumValue(_) => return None,
            Value::Text(name) => name.to_string(),
            other => other.display_string(),
        };
        let variants = &self.declared(self.name_of(field)?)?.enum_variants;
        reddb_types::coerce::coerce(&name, DataType::Enum, Some(variants.as_slice())).ok()
    }

    fn contract(&self) -> Option<&CollectionContract> {
        self.contract
            .get_or_init(|| self.db.collection_contract_arc(self.table))
            .as_deref()
    }

    /// Whether the rows hold values of the declared type. The pruning of
    /// hypertable chunks needs the plain number.
    fn stores_moments(&self, field: &FieldRef) -> bool {
        self.name_of(field)
            .is_some_and(|column| self.declared(column).is_some() && !self.is_time_axis(column))
    }

    fn is_time_axis(&self, column: &str) -> bool {
        self.db
            .hypertables()
            .get(self.table)
            .is_some_and(|spec| spec.time_column == column)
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
            CollectionModel::Table(_) => built_in || self.is_time_axis(column),
            // A document has its own fields under these names.
            _ => false,
        }
    }
}

/// Which comparisons with a literal that is no value of the type are refused.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refuse {
    /// `<`, `>` and `BETWEEN`. `=` and `<>` have an answer: no value equals it.
    Order,
    /// Also `=`, `<>` and `IN` with a plain column.
    OfColumns,
    /// Also those with a computed value such as `COALESCE(n, 0)`.
    All,
}

/// The refusal of a write whose own condition compares a column with a literal
/// that is no value of its type.
pub(super) fn refuse_write(db: &RedDB, statement: &QueryExpr) -> Option<RedDBError> {
    let (table, condition, filter) = match statement {
        // With another table in the statement, see `refuse_joined_write`.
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
    unreadable(&columns, condition, filter, Refuse::All)
}

/// The same for a write with a second table. Call it after both tables were
/// read with the rights of the caller: the refusal tells the type of a column.
pub(super) fn refuse_joined_write(
    db: &RedDB,
    condition: Option<&Expr>,
    tables: [(&str, &str); 2],
) -> Option<RedDBError> {
    let condition = condition?;
    tables.into_iter().find_map(|(table, name)| {
        let columns = ColumnTypes::new(db, table, name);
        find(&columns, condition, Refuse::All)
    })
}

/// The same for a read. `=` and `<>` keep their answer: no value equals the text.
/// An ENUM refuses them too, because its rows hold no text to compare with.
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
        Refuse::Order,
    )
}

/// The same for the condition of a write after its subqueries ran. A row that
/// meets such a value fails, and that would tell of rows that a policy hides.
pub(super) fn refuse_filled(db: &RedDB, table: &str, condition: &Expr) -> Option<RedDBError> {
    let columns = ColumnTypes::new(db, table, table);
    unreadable(&columns, Some(condition), None, Refuse::Order)
}

/// The same for the condition of a row policy, also inside `NOT (...)`. A new
/// policy follows the rules of a write.
pub(super) fn refuse_policy(
    db: &RedDB,
    policy: &CreatePolicyQuery,
    is_new: bool,
) -> Option<RedDBError> {
    let columns = ColumnTypes::new(db, &policy.table, &policy.table);
    let refuse = if is_new {
        Refuse::OfColumns
    } else {
        Refuse::Order
    };
    unreadable(&columns, None, Some(&*policy.using), refuse)
}

/// The condition of a join, with its literals as values of the columns' types.
pub(super) fn bind_join_filter(db: &RedDB, query: &JoinQuery) -> RedDBResult<Option<Filter>> {
    fn bind(db: &RedDB, side: &QueryExpr, filter: &mut Filter) -> RedDBResult<()> {
        match side {
            QueryExpr::Table(table)
                if matches!(table.source, None | Some(TableSource::Name(_)))
                    && table.select_items.iter().all(keeps_its_name) =>
            {
                let alias = table.alias.as_deref().unwrap_or(&table.table);
                super::query_exec::bind_typed_filter(db, &table.table, alias, filter);
                let columns = ColumnTypes::new(db, &table.table, alias);
                unreadable(&columns, None, Some(&*filter), Refuse::Order).map_or(Ok(()), Err)
            }
            QueryExpr::Join(join) => {
                bind(db, &join.left, filter)?;
                bind(db, &join.right, filter)
            }
            _ => Ok(()),
        }
    }
    // A view and a WITH arrive as their table with a list of their own, where
    // `CAST(n AS TEXT) AS status` is not the column `status`.
    fn keeps_its_name(item: &SelectItem) -> bool {
        match item {
            SelectItem::Wildcard => true,
            SelectItem::Expr { expr, alias } => match (expr, alias) {
                (Expr::Column { .. }, None) => true,
                (
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    },
                    Some(alias),
                ) => alias == column,
                _ => false,
            },
        }
    }
    let Some(mut filter) = query.filter.clone() else {
        return Ok(None);
    };
    bind(db, &query.left, &mut filter)?;
    bind(db, &query.right, &mut filter)?;
    Ok(Some(filter))
}

fn unreadable(
    columns: &ColumnTypes<'_>,
    condition: Option<&Expr>,
    filter: Option<&Filter>,
    refuse: Refuse,
) -> Option<RedDBError> {
    match (condition, filter) {
        (Some(condition), _) => find(columns, condition, refuse),
        (None, Some(filter)) => find(columns, &filter_to_expr(filter), refuse),
        (None, None) => None,
    }
}

fn find(columns: &ColumnTypes<'_>, expr: &Expr, refuse: Refuse) -> Option<RedDBError> {
    let only_order = refuse == Refuse::Order;
    let next = |expr: &Expr| find(columns, expr, refuse);
    let computed = |expr: &Expr, literal: &Expr| {
        (refuse == Refuse::All)
            .then(|| computed_refusal(columns, expr, literal))
            .flatten()
    };
    let pair = |column: &Expr, literal: &Expr| {
        refusal(columns, column, literal, false)
            .or_else(|| expression_refusal(columns, column, literal).filter(|_| !only_order))
            .or_else(|| computed(column, literal))
    };
    let equal = |column: &Expr, literal: &Expr| {
        refusal(columns, column, literal, only_order).or_else(|| computed(column, literal))
    };
    match expr {
        Expr::BinaryOp { op, lhs, rhs, .. } => match op {
            BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                pair(lhs, rhs).or_else(|| pair(rhs, lhs))
            }
            // `NOT ILIKE` and other conditions of one expression end in `= TRUE`.
            BinOp::Eq | BinOp::Ne => equal(lhs, rhs)
                .or_else(|| equal(rhs, lhs))
                .or_else(|| next(lhs)),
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
        Expr::InList { target, values, .. } => values.iter().find_map(|value| equal(target, value)),
        Expr::FunctionCall { name, args, .. } => match (name.as_str(), args.as_slice()) {
            (
                "LIKE" | "ILIKE" | "STARTS_WITH" | "ENDS_WITH" | "CONTAINS",
                [Expr::Column { field, .. }, _],
            ) if columns.get(field) == Some(DataType::Enum) => Some(RedDBError::Query(format!(
                "{name} cannot search an ENUM column. Compare it with its values"
            ))),
            _ => None,
        },
        _ => None,
    }
}

fn refusal(
    columns: &ColumnTypes<'_>,
    column: &Expr,
    literal: &Expr,
    only_enum: bool,
) -> Option<RedDBError> {
    let literal = match literal {
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => operand,
        literal => literal,
    };
    let (Expr::Column { field, .. }, Expr::Literal { value: literal, .. }) = (column, literal)
    else {
        return None;
    };
    let target = columns.get(field)?;
    let column = columns.name_of(field)?;
    let is_refused = if target == DataType::Enum {
        !matches!(literal, Value::Null | Value::EnumValue(_))
            && columns.variant(field, literal).is_none()
    } else {
        !only_enum && is_unreadable(literal, target)
    };
    is_refused.then(|| {
        let shown = shown(literal);
        RedDBError::Query(format!(
            "column '{column}' cannot be compared with {shown}, which is not a value of type \
             {target}"
        ))
    })
}

/// `NOT (n + 1 > 'abc')` in a write would match every row, as it does without
/// the `+ 1`.
fn expression_refusal(
    columns: &ColumnTypes<'_>,
    expr: &Expr,
    literal: &Expr,
) -> Option<RedDBError> {
    let (Expr::BinaryOp { .. } | Expr::FunctionCall { .. }, Expr::Literal { value: literal, .. }) =
        (expr, literal)
    else {
        return None;
    };
    let target = type_of(columns, expr)?;
    (target != DataType::Enum && is_unreadable(literal, target))
        .then(|| not_comparable(target, literal))
}

fn not_comparable(target: DataType, literal: &Value) -> RedDBError {
    let shown = shown(literal);
    RedDBError::Query(format!(
        "an expression of type {target} cannot be compared with {shown}"
    ))
}

/// The refusal of `COALESCE(n, 0) <> 'abc'`, if the literal is no value of any
/// type that the expression can give (B-958).
fn computed_refusal(columns: &ColumnTypes<'_>, expr: &Expr, literal: &Expr) -> Option<RedDBError> {
    let Expr::Literal { value: literal, .. } = literal else {
        return None;
    };
    if matches!(expr, Expr::Column { .. }) {
        return None;
    }
    let types = types_of(columns, expr)?;
    let first = *types.first()?;
    types
        .iter()
        .all(|target| is_unreadable(literal, *target))
        .then(|| not_comparable(first, literal))
}

/// The types that the values of `expr` can have. `None` if one is not known.
fn types_of(columns: &ColumnTypes<'_>, expr: &Expr) -> Option<Vec<DataType>> {
    match expr {
        Expr::Literal { value, .. } => match value {
            Value::Null => Some(Vec::new()),
            Value::Text(_) => None,
            value => Some(vec![value.data_type()]),
        },
        Expr::Column { .. } | Expr::BinaryOp { .. } => type_of(columns, expr)
            .filter(|target| *target != DataType::Enum)
            .map(|target| vec![target]),
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => types_of(columns, operand),
        Expr::Cast { target, .. } => Some(vec![*target]),
        Expr::Case {
            branches, else_, ..
        } => {
            let values = branches.iter().map(|(_, value)| value);
            types_of_any(columns, values.chain(else_.as_deref()))
        }
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("COALESCE") => {
            types_of_any(columns, args)
        }
        Expr::FunctionCall { name, .. } => {
            let types: Vec<_> = function_catalog::lookup(name)
                .iter()
                .map(|entry| entry.return_type)
                .collect();
            // Only a number can't be written as any text.
            (!types.is_empty() && types.iter().all(|target| is_number(*target))).then_some(types)
        }
        _ => None,
    }
}

/// The types of an expression that gives one of `values`. In
/// `COALESCE(day, '2020-01-01')`, the text stands for a date, but in
/// `COALESCE(n, 'none')` it is a value of its own.
fn types_of_any<'e>(
    columns: &ColumnTypes<'_>,
    values: impl IntoIterator<Item = &'e Expr>,
) -> Option<Vec<DataType>> {
    let (mut types, mut texts) = (Vec::new(), Vec::new());
    for value in values {
        match value {
            Expr::Literal {
                value: text @ Value::Text(_),
                ..
            } => texts.push(text),
            value => types.extend(types_of(columns, value)?),
        }
    }
    let all_stand_for_values = texts.is_empty()
        || !types.is_empty()
            && texts
                .iter()
                .all(|text| types.iter().all(|target| !is_unreadable(text, *target)));
    all_stand_for_values.then_some(types)
}

fn is_number(data_type: DataType) -> bool {
    matches!(
        data_type,
        DataType::Integer
            | DataType::UnsignedInteger
            | DataType::BigInt
            | DataType::Float
            | DataType::Decimal
    )
}

/// The type of `n + 1` and of `COALESCE(n, 0)`, if the columns say it.
fn type_of(columns: &ColumnTypes<'_>, expr: &Expr) -> Option<DataType> {
    let gives_number = |expr: &Expr| {
        let data_type = match expr {
            Expr::Literal { value, .. } => Some(value.data_type()),
            expr => type_of(columns, expr),
        };
        data_type.is_some_and(is_number)
    };
    match expr {
        Expr::Column { field, .. } => columns.get(field),
        Expr::BinaryOp {
            op: BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod,
            lhs,
            rhs,
            ..
        } => (gives_number(lhs) && gives_number(rhs)).then_some(DataType::Float),
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("COALESCE") => {
            type_of(columns, args.first()?)
        }
        _ => None,
    }
}

fn shown(literal: &Value) -> String {
    match literal {
        Value::Text(text) => format!("'{}'", text.chars().take(64).collect::<String>()),
        number => number.to_string(),
    }
}
