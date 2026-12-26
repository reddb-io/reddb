//! PostgreSQL 18-style `GENERATED ALWAYS AS (...) VIRTUAL` column expansion.
//!
//! Virtual generated columns occupy zero bytes in row storage and WAL.
//! On read, `expand_virtual_generated_columns` rewrites column references in
//! `SELECT`, `SELECT *`, `WHERE`, `GROUP BY`, `HAVING`, and `ORDER BY` into
//! their validated deterministic `SchemaExpression` ASTs (in topological order
//! so nested virtual-on-virtual references expand cleanly to stored columns).
//! An `UPDATE` or `DELETE` goes through the same rewrite as a `SELECT` of what it
//! reads, see [`expand_virtual_columns_in_update`]. So both choose the same rows.

use std::collections::HashMap;

use reddb_rql::ast::{
    DeleteQuery, Expr, FieldRef, Filter, OrderByClause, ReturningItem, SelectItem, Span,
    TableQuery, UpdateQuery,
};
use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};

use super::*;
use reddb_engine::catalog::enforcement::VirtualColumns;

pub(crate) fn contract_has_virtual_generated_columns(
    contract: &crate::physical::CollectionContract,
) -> bool {
    contract.declared_columns.iter().any(|column| {
        column
            .generated
            .as_ref()
            .is_some_and(|expression| expression.is_virtual())
    })
}

pub(crate) fn expand_virtual_generated_columns(
    runtime: &RedDBRuntime,
    table: &mut TableQuery,
) -> RedDBResult<()> {
    let Some(contract) = runtime.db().collection_contract_arc(&table.table) else {
        return Ok(());
    };
    if !contract_has_virtual_generated_columns(&contract) {
        return Ok(());
    }

    let ordered = reddb_engine::catalog::schema::generated_order(&contract)
        .map_err(|err| RedDBError::Query(err.message))?;
    let mut virtual_exprs: HashMap<String, Expr> = HashMap::new();
    for column in ordered {
        let Some(schema_expr) = &column.generated else {
            continue;
        };
        if !schema_expr.is_virtual() {
            continue;
        }
        let mut expanded = schema_expr.expression().clone();
        rewrite_expr(
            &mut expanded,
            &table.table,
            table.alias.as_deref(),
            &virtual_exprs,
        );
        virtual_exprs.insert(column.name.clone(), expanded);
    }
    if virtual_exprs.is_empty() {
        return Ok(());
    }

    let table_name = table.table.clone();
    let table_alias = table.alias.clone();
    let mut touched = false;

    // 1. Expand `SELECT *` and rewrite virtual column references in `select_items`.
    if table.select_items.is_empty() && table.columns.is_empty() {
        // Bare `TableQuery` with implicit SELECT *
        table.select_items = expand_wildcard_items(&contract, &virtual_exprs);
        touched = true;
    } else if !table.select_items.is_empty() {
        let mut new_items = Vec::with_capacity(table.select_items.len() + virtual_exprs.len());
        for item in std::mem::take(&mut table.select_items) {
            match item {
                SelectItem::Wildcard => {
                    new_items.extend(expand_wildcard_items(&contract, &virtual_exprs));
                    touched = true;
                }
                SelectItem::Expr {
                    mut expr,
                    mut alias,
                } => {
                    // Preserve column header when user writes bare `SELECT total`.
                    if alias.is_none() {
                        if let Some(col_name) = matching_virtual_column_name(
                            &expr,
                            &table_name,
                            table_alias.as_deref(),
                            &virtual_exprs,
                        ) {
                            alias = Some(col_name.to_string());
                        }
                    }
                    if rewrite_expr(
                        &mut expr,
                        &table_name,
                        table_alias.as_deref(),
                        &virtual_exprs,
                    ) {
                        touched = true;
                    }
                    new_items.push(SelectItem::Expr { expr, alias });
                }
            }
        }
        table.select_items = new_items;
    } else if table.columns.iter().any(|p| matches!(p, Projection::All)) {
        table.select_items = expand_wildcard_items(&contract, &virtual_exprs);
        touched = true;
    }

    // 2. Rewrite `WHERE` expression.
    if let Some(where_expr) = table.where_expr.as_mut() {
        if rewrite_expr(
            where_expr,
            &table_name,
            table_alias.as_deref(),
            &virtual_exprs,
        ) {
            table.filter = None;
            touched = true;
        }
    }

    // 3. Rewrite `GROUP BY` expressions.
    for expr in &mut table.group_by_exprs {
        if rewrite_expr(expr, &table_name, table_alias.as_deref(), &virtual_exprs) {
            touched = true;
        }
    }

    // 4. Rewrite `HAVING` expression.
    if let Some(having_expr) = table.having_expr.as_mut() {
        if rewrite_expr(
            having_expr,
            &table_name,
            table_alias.as_deref(),
            &virtual_exprs,
        ) {
            table.having = None;
            touched = true;
        }
    }

    // 5. Rewrite `ORDER BY` clauses.
    for clause in &mut table.order_by {
        if let Some(expr) = clause.expr.as_mut() {
            if rewrite_expr(expr, &table_name, table_alias.as_deref(), &virtual_exprs) {
                touched = true;
            }
        } else if let Some(replacement) = matching_virtual_field(
            &clause.field,
            &table_name,
            table_alias.as_deref(),
            &virtual_exprs,
        ) {
            clause.expr = Some(replacement.clone());
            touched = true;
        }
    }

    // Clear pre-lowered projections whenever select_items were expanded so
    // `effective_table_projections` re-lowers from the expanded expressions.
    if touched && !table.select_items.is_empty() {
        table.columns.clear();
    }
    Ok(())
}

fn has_virtual_columns(runtime: &RedDBRuntime, table: &str) -> bool {
    runtime
        .db()
        .collection_contract_arc(table)
        .is_some_and(|contract| contract_has_virtual_generated_columns(&contract))
}

/// The SELECT of what a write reads from its own table, expanded. `values` are
/// its select items.
fn expanded_read(
    runtime: &RedDBRuntime,
    table: &str,
    filter: &Option<Filter>,
    where_expr: &Option<Expr>,
    values: impl Iterator<Item = Expr>,
    order_by: &[OrderByClause],
) -> RedDBResult<TableQuery> {
    let mut read = TableQuery::new(table);
    // The filter decides which rows a write changes, if it has both.
    read.where_expr = filter
        .as_ref()
        .map(filter_to_expr)
        .or_else(|| where_expr.clone());
    // Without an item it would be `SELECT *`.
    read.select_items = std::iter::once(Expr::lit(Value::Null))
        .chain(values)
        .map(|expr| SelectItem::Expr { expr, alias: None })
        .collect();
    read.order_by = order_by.to_vec();
    expand_virtual_generated_columns(runtime, &mut read)?;
    Ok(read)
}

/// `None` if the table has no virtual column.
pub(super) fn expand_virtual_columns_in_update(
    runtime: &RedDBRuntime,
    query: &UpdateQuery,
) -> RedDBResult<Option<UpdateQuery>> {
    if !has_virtual_columns(runtime, &query.table) {
        return Ok(None);
    }
    let values = query.assignment_exprs.iter().map(|(_, expr)| expr.clone());
    let read = expanded_read(
        runtime,
        &query.table,
        &query.filter,
        &query.where_expr,
        values,
        &query.order_by,
    )?;
    let mut expanded = query.clone();
    expanded.filter = read.where_expr.as_ref().map(expr_to_filter);
    expanded.where_expr = read.where_expr;
    expanded.order_by = read.order_by;
    let targets = expanded.assignment_exprs.iter_mut();
    for ((_, target), item) in targets.zip(read.select_items.into_iter().skip(1)) {
        if let SelectItem::Expr { expr, .. } = item {
            *target = expr;
        }
    }
    Ok(Some(expanded))
}

/// `None` if the table has no virtual column.
pub(super) fn expand_virtual_columns_in_delete(
    runtime: &RedDBRuntime,
    query: &DeleteQuery,
) -> RedDBResult<Option<DeleteQuery>> {
    if !has_virtual_columns(runtime, &query.table) {
        return Ok(None);
    }
    let read = expanded_read(
        runtime,
        &query.table,
        &query.filter,
        &query.where_expr,
        std::iter::empty(),
        &[],
    )?;
    let mut expanded = query.clone();
    expanded.filter = read.where_expr.as_ref().map(expr_to_filter);
    expanded.where_expr = read.where_expr;
    Ok(Some(expanded))
}

/// Read `query`, a plain list of `names`, with the values of virtual columns.
pub(super) fn expand_named_columns<'n>(
    runtime: &RedDBRuntime,
    query: &mut TableQuery,
    names: impl Iterator<Item = &'n str>,
) -> RedDBResult<()> {
    if !has_virtual_columns(runtime, &query.table) {
        return Ok(());
    }
    query.select_items = names
        .map(|name| SelectItem::Expr {
            expr: Expr::Column {
                field: FieldRef::column("", name),
                span: Span::synthetic(),
            },
            alias: Some(name.to_string()),
        })
        .collect();
    query.columns.clear();
    expand_virtual_generated_columns(runtime, query)
}

fn is_returned(items: &[ReturningItem], name: &str) -> bool {
    items.iter().any(|item| match item {
        ReturningItem::All => true,
        ReturningItem::Column(column) => column == name,
    })
}

/// Add the virtual columns that `items` name to the rows that a write returns.
/// `failed` decides about a value that cannot be computed: a statement that has
/// changed rows already must not end with an error.
pub(super) fn add_virtual_values(
    runtime: &RedDBRuntime,
    table: &str,
    items: &[ReturningItem],
    rows: &mut [Vec<(String, Value)>],
    failed: impl Fn(RedDBError) -> RedDBResult<Value>,
) -> RedDBResult<()> {
    let Some(contract) = runtime.db().collection_contract_arc(table) else {
        return Ok(());
    };
    let Some(columns) = VirtualColumns::of(&contract)? else {
        return Ok(());
    };
    let or_null = super::masking::active_table_has_masking(table);
    for name in columns.names().filter(|name| is_returned(items, name)) {
        for row in &mut *rows {
            let value = match columns.value(name, &|name| field_of(row, name)) {
                Ok(value) => value,
                Err(_) if or_null => Value::Null,
                Err(error) => failed(error.into())?,
            };
            row.retain(|(field, _)| field != name);
            row.push((name.to_string(), value));
        }
    }
    Ok(())
}

/// For [`add_virtual_values`] after the change.
pub(super) fn null_if_failed(_: RedDBError) -> RedDBResult<Value> {
    Ok(Value::Null)
}

fn field_of(row: &[(String, Value)], name: &str) -> Option<Value> {
    let mut fields = row.iter();
    let field = fields.find(|(field, _)| field == name);
    field.map(|(_, value)| value.clone())
}

/// Compute what `DELETE ... RETURNING items` shows of the rows `ids` before the
/// first of them is gone. A column that was added later can fail for an old row.
/// Every newer version of a row has passed this when it was written.
pub(super) fn check_rows_to_return(
    runtime: &RedDBRuntime,
    table: &str,
    items: &[ReturningItem],
    ids: &[EntityId],
) -> RedDBResult<()> {
    if super::masking::active_table_has_masking(table) {
        return Ok(());
    }
    let db = runtime.db();
    let Some(contract) = db.collection_contract_arc(table) else {
        return Ok(());
    };
    let Some(columns) = VirtualColumns::of(&contract)? else {
        return Ok(());
    };
    let names: Vec<_> = columns
        .names()
        .filter(|name| is_returned(items, name))
        .collect();
    if names.is_empty() {
        return Ok(());
    }
    for &id in ids {
        super::query_budget::charge(1)?;
        let Some(entity) = db.store().try_get(table, id, usize::MAX)? else {
            continue;
        };
        let row = crate::application::ports::entity_row_fields_snapshot(&entity);
        for name in &names {
            columns.value(name, &|name| field_of(&row, name))?;
        }
    }
    Ok(())
}

fn expand_wildcard_items(
    contract: &crate::physical::CollectionContract,
    virtual_exprs: &HashMap<String, Expr>,
) -> Vec<SelectItem> {
    if !matches!(contract.schema_mode, crate::catalog::SchemaMode::Strict) {
        // Preserve dynamic / custom fields alongside declared columns on
        // `FLEXIBLE` (`SemiStructured`) and `Dynamic` tables: `Wildcard`
        // projects every stored field on each row, and the trailing virtual
        // expressions evaluate and attach every `VIRTUAL` generated column.
        let mut items = Vec::with_capacity(1 + virtual_exprs.len());
        items.push(SelectItem::Wildcard);
        for column in &contract.declared_columns {
            if let Some(expr) = virtual_exprs.get(&column.name) {
                items.push(SelectItem::Expr {
                    expr: expr.clone(),
                    alias: Some(column.name.clone()),
                });
            }
        }
        return items;
    }
    let mut items = Vec::with_capacity(contract.declared_columns.len());
    for column in &contract.declared_columns {
        if let Some(expr) = virtual_exprs.get(&column.name) {
            items.push(SelectItem::Expr {
                expr: expr.clone(),
                alias: Some(column.name.clone()),
            });
        } else {
            items.push(SelectItem::Expr {
                expr: Expr::Column {
                    field: FieldRef::TableColumn {
                        table: String::new(),
                        column: column.name.clone(),
                    },
                    span: Span::synthetic(),
                },
                alias: None,
            });
        }
    }
    items
}

fn matches_target_table(qualifier: &str, table_name: &str, table_alias: Option<&str>) -> bool {
    qualifier.is_empty()
        || qualifier.eq_ignore_ascii_case(table_name)
        || table_alias.is_some_and(|alias| qualifier.eq_ignore_ascii_case(alias))
}

fn matching_virtual_field<'a>(
    field: &FieldRef,
    table_name: &str,
    table_alias: Option<&str>,
    virtual_exprs: &'a HashMap<String, Expr>,
) -> Option<&'a Expr> {
    match field {
        FieldRef::TableColumn { table, column }
            if matches_target_table(table, table_name, table_alias) =>
        {
            virtual_exprs.get(column)
        }
        _ => None,
    }
}

fn matching_virtual_column_name<'a>(
    expr: &'a Expr,
    table_name: &str,
    table_alias: Option<&str>,
    virtual_exprs: &HashMap<String, Expr>,
) -> Option<&'a str> {
    match expr {
        Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } if matches_target_table(table, table_name, table_alias)
            && virtual_exprs.contains_key(column) =>
        {
            Some(column.as_str())
        }
        _ => None,
    }
}

fn rewrite_expr(
    expr: &mut Expr,
    table_name: &str,
    table_alias: Option<&str>,
    virtual_exprs: &HashMap<String, Expr>,
) -> bool {
    match expr {
        Expr::Column { field, .. } => {
            if let Some(replacement) =
                matching_virtual_field(field, table_name, table_alias, virtual_exprs)
            {
                *expr = replacement.clone();
                return true;
            }
            false
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            let a = rewrite_expr(lhs, table_name, table_alias, virtual_exprs);
            let b = rewrite_expr(rhs, table_name, table_alias, virtual_exprs);
            a || b
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            rewrite_expr(operand, table_name, table_alias, virtual_exprs)
        }
        Expr::Cast { inner, .. } => rewrite_expr(inner, table_name, table_alias, virtual_exprs),
        Expr::Between {
            target, low, high, ..
        } => {
            let a = rewrite_expr(target, table_name, table_alias, virtual_exprs);
            let b = rewrite_expr(low, table_name, table_alias, virtual_exprs);
            let c = rewrite_expr(high, table_name, table_alias, virtual_exprs);
            a || b || c
        }
        Expr::InList { target, values, .. } => {
            let mut changed = rewrite_expr(target, table_name, table_alias, virtual_exprs);
            for value in values {
                changed |= rewrite_expr(value, table_name, table_alias, virtual_exprs);
            }
            changed
        }
        Expr::Case {
            branches, else_, ..
        } => {
            let mut changed = false;
            for (cond, val) in branches {
                changed |= rewrite_expr(cond, table_name, table_alias, virtual_exprs);
                changed |= rewrite_expr(val, table_name, table_alias, virtual_exprs);
            }
            if let Some(e) = else_ {
                changed |= rewrite_expr(e, table_name, table_alias, virtual_exprs);
            }
            changed
        }
        Expr::FunctionCall { args, .. } => {
            let mut changed = false;
            for arg in args {
                changed |= rewrite_expr(arg, table_name, table_alias, virtual_exprs);
            }
            changed
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave_4b_virtual_generated_columns_pure_functions_and_alter_add() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE v_orders (\
                id UUID DEFAULT uuidv7() PRIMARY KEY, \
                email TEXT NOT NULL, \
                price INTEGER NOT NULL, \
                qty INTEGER NOT NULL, \
                total INTEGER GENERATED ALWAYS AS (price * qty) VIRTUAL CHECK (total > 0), \
                email_domain TEXT GENERATED ALWAYS AS (LOWER(SPLIT_PART(email, '@', 2))) VIRTUAL\
            )",
        )
        .expect("create table with virtual generated columns and uuidv7 default");

        // Virtual column cannot be indexed directly; use STORED instead.
        assert!(rt
            .execute_query("CREATE INDEX idx_v_total ON v_orders (total)")
            .is_err());

        // CHECK constraint referencing VIRTUAL column rejects invalid rows.
        assert!(rt
            .execute_query("INSERT INTO v_orders (email, price, qty) VALUES ('a@RedDB.IO', 10, 0)")
            .is_err());

        rt.execute_query(
            "INSERT INTO v_orders (email, price, qty) VALUES ('Alice@RedDB.IO', 25, 4)",
        )
        .expect("insert valid row 1");
        rt.execute_query(
            "INSERT INTO v_orders (email, price, qty) VALUES ('Bob@Stone.COM', 15, 2)",
        )
        .expect("insert valid row 2");

        // Verify ZERO bytes stored for VIRTUAL columns on raw storage entities!
        let mgr = rt
            .db()
            .store()
            .get_collection("v_orders")
            .expect("collection");
        let entities = mgr.query_all(|_| true);
        assert_eq!(entities.len(), 2);
        for entity in &entities {
            let fields = crate::application::ports::entity_row_fields_snapshot(entity);
            assert!(
                !fields
                    .iter()
                    .any(|(name, _)| name == "total" || name == "email_domain"),
                "VIRTUAL generated columns must NOT be stored on disk/WAL: {fields:?}"
            );
        }

        // SELECT *, SELECT virtual col, WHERE on virtual col, ORDER BY on virtual col.
        let all = rt
            .execute_query("SELECT * FROM v_orders ORDER BY total DESC")
            .expect("select * order by virtual");
        assert_eq!(all.result.records.len(), 2);
        assert_eq!(
            all.result.records[0].get("total"),
            Some(&Value::Integer(100))
        );
        assert_eq!(
            all.result.records[0].get("email_domain"),
            Some(&Value::text("reddb.io"))
        );
        assert_eq!(
            all.result.records[1].get("total"),
            Some(&Value::Integer(30))
        );
        assert_eq!(
            all.result.records[1].get("email_domain"),
            Some(&Value::text("stone.com"))
        );

        // Verify auto-generated UUIDv7 primary keys are monotonic and version 7.
        let id0 = match all.result.records[0].get("id") {
            Some(Value::Uuid(b)) => *b,
            other => panic!("expected Value::Uuid, got {other:?}"),
        };
        let id1 = match all.result.records[1].get("id") {
            Some(Value::Uuid(b)) => *b,
            other => panic!("expected Value::Uuid, got {other:?}"),
        };
        assert_eq!(id0[6] >> 4, 7);
        assert_eq!(id1[6] >> 4, 7);
        assert!(
            id1 > id0,
            "second row's UUIDv7 must sort after first row's UUIDv7"
        );

        // WHERE filter on VIRTUAL column works natively.
        let filtered = rt
            .execute_query("SELECT email_domain, total FROM v_orders WHERE total >= 50")
            .expect("where virtual");
        assert_eq!(filtered.result.records.len(), 1);
        assert_eq!(
            filtered.result.records[0].get("email_domain"),
            Some(&Value::text("reddb.io"))
        );

        // Instant O(1) metadata-only ALTER TABLE ADD COLUMN ... VIRTUAL!
        rt.execute_query(
            "ALTER TABLE v_orders ADD COLUMN taxed_total INTEGER GENERATED ALWAYS AS (total + 5) VIRTUAL",
        )
        .expect("instant ALTER ADD VIRTUAL column");
        let after_alter = rt
            .execute_query("SELECT taxed_total FROM v_orders ORDER BY taxed_total DESC")
            .expect("select newly added nested virtual column");
        assert_eq!(after_alter.result.records.len(), 2);
        assert_eq!(
            after_alter.result.records[0].get("taxed_total"),
            Some(&Value::Integer(105))
        );
        assert_eq!(
            after_alter.result.records[1].get("taxed_total"),
            Some(&Value::Integer(35))
        );

        // INSERT ... RETURNING virtual generated columns + auto-default UUIDv7!
        let ret = rt
            .execute_query(
                "INSERT INTO v_orders (email, price, qty) VALUES ('Carol@Dev.ORG', 40, 3) RETURNING id, total, email_domain",
            )
            .expect("insert returning virtual columns");
        assert_eq!(ret.result.records.len(), 1);
        assert!(matches!(
            ret.result.records[0].get("id"),
            Some(Value::Uuid(_))
        ));
        assert_eq!(
            ret.result.records[0].get("total"),
            Some(&Value::Integer(120))
        );
        assert_eq!(
            ret.result.records[0].get("email_domain"),
            Some(&Value::text("dev.org"))
        );

        // Standalone SQL SELECT UUIDV7() returns fresh monotonic v7 UUIDs (never cached).
        let u1 = rt
            .execute_query("SELECT uuidv7() AS id")
            .expect("select uuidv7 1");
        let u2 = rt
            .execute_query("SELECT uuidv7() AS id")
            .expect("select uuidv7 2");
        let b1 = match u1.result.records[0].get("id") {
            Some(Value::Uuid(b)) => *b,
            other => panic!("expected Value::Uuid, got {other:?}"),
        };
        let b2 = match u2.result.records[0].get("id") {
            Some(Value::Uuid(b)) => *b,
            other => panic!("expected Value::Uuid, got {other:?}"),
        };
        assert_eq!(b1[6] >> 4, 7);
        assert!(
            b2 > b1,
            "repeated SELECT uuidv7() must never be result-cached and must stay monotonic"
        );

        // Full EXPLAIN ANALYZE SELECT works on ordinary non-COUNT SELECTs!
        let analyzed = rt
            .execute_query(
                "EXPLAIN ANALYZE SELECT email_domain, total FROM v_orders WHERE total >= 50",
            )
            .expect("explain analyze general select");
        assert!(!analyzed.result.records.is_empty());
        assert_eq!(
            analyzed.result.records[0].get("actual_rows"),
            Some(&Value::UnsignedInteger(2))
        );
        assert!(analyzed
            .result
            .columns
            .contains(&"logical_page_reads".to_string()));
        assert!(analyzed
            .result
            .columns
            .contains(&"page_cache_hits".to_string()));
    }
}
