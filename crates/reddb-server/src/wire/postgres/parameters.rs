use super::server::pg_cast_type_oid;
use super::PgOid;
use crate::runtime::RedDBRuntime;
use reddb_rql::ast::{BinOp, Expr, FieldRef, QueryExpr, TableSource};

pub(super) fn declared_type_oid(name: &str) -> Option<u32> {
    match name.to_ascii_lowercase().as_str() {
        "smallserial" | "serial2" => Some(PgOid::Int2.as_u32()),
        "serial" | "serial4" => Some(PgOid::Int4.as_u32()),
        "bigserial" | "serial8" => Some(PgOid::Int8.as_u32()),
        _ => pg_cast_type_oid(name),
    }
}

/// Describe untyped placeholders only where the parsed statement determines a
/// type. Client-supplied OIDs and explicit casts take precedence.
pub(super) fn infer_param_oids(runtime: &RedDBRuntime, shape: &QueryExpr, oids: &mut [u32]) {
    if let QueryExpr::Join(join) = shape {
        for index in [join.limit_param, join.offset_param].into_iter().flatten() {
            if let Some(slot) = oids.get_mut(index) {
                if *slot == 0 || *slot == PgOid::Unknown.as_u32() {
                    *slot = PgOid::Int8.as_u32();
                }
            }
        }
        return;
    }
    // CAST($1 AS type) still has its SQL type after parsing, including in
    // VALUES relations underneath INSERT SELECT.
    reddb_engine::query::parameters::visit_query_expr(shape, &mut |expr| {
        if let Expr::Cast { inner, target, .. } = expr {
            if let Expr::Parameter { index, .. } = inner.as_ref() {
                if let Some(slot) = oids.get_mut(*index) {
                    if *slot == 0 || *slot == PgOid::Unknown.as_u32() {
                        if let Some(oid) = declared_type_oid(&target.to_string()) {
                            *slot = oid;
                        }
                    }
                }
            }
        }
    });
    let (table, alias, predicate, source) = match shape {
        QueryExpr::Insert(q) => (q.table.as_str(), None, None, None),
        QueryExpr::Update(q) => (
            q.table.as_str(),
            q.source
                .as_ref()
                .and_then(|source| source.target_alias.as_deref()),
            q.where_expr.as_ref(),
            q.source.as_ref(),
        ),
        QueryExpr::Delete(q) => (
            q.table.as_str(),
            q.source
                .as_ref()
                .and_then(|source| source.target_alias.as_deref()),
            q.where_expr.as_ref(),
            q.source.as_ref(),
        ),
        QueryExpr::Table(q) if matches!(q.source, None | Some(TableSource::Name(_))) => (
            q.table.as_str(),
            q.alias.as_deref(),
            q.where_expr.as_ref(),
            None,
        ),
        _ => return,
    };
    // Metadata is obtained under the same identity as statement execution.
    if runtime.check_query_privilege(shape).is_err() {
        return;
    }
    // The prepared registry sized the slots from this same AST.
    reddb_engine::query::parameters::visit_query_expr(shape, &mut |expr| {
        if let Expr::Subquery { query, .. } = expr {
            infer_param_oids(runtime, &query.query, oids);
        }
    });
    let mut hints = vec![0; oids.len()];
    reddb_engine::query::parameters::visit_query_expr(shape, &mut |expr| {
        if let Expr::FunctionCall { name, args, .. } = expr {
            match (name.as_str(), args.as_slice()) {
                ("MAKE_INTERVAL_SECS", [Expr::Parameter { index, .. }]) => {
                    hints[*index] = PgOid::Float8.as_u32();
                }
                ("LIKE", [_, Expr::Parameter { index, .. }]) => {
                    hints[*index] = PgOid::Text.as_u32();
                }
                _ => {}
            }
        }
    });
    if let QueryExpr::Table(q) = shape {
        for index in [q.limit_param, q.offset_param].into_iter().flatten() {
            hints[index] = PgOid::Int8.as_u32();
        }
    }
    if let Some(contract) = runtime.db().collection_contract_arc(table) {
        let mut infer = |expr: &Expr, name: &str, array: bool| {
            let Expr::Parameter { index, .. } = expr else {
                return;
            };
            let Some(mut oid) = contract
                .declared_columns
                .iter()
                .find(|column| column.name == name)
                .and_then(|column| declared_type_oid(&column.data_type))
            else {
                return;
            };
            if array {
                // PostgreSQL resolves varchar equality through its text operator.
                if oid == PgOid::Varchar.as_u32() {
                    oid = PgOid::Text.as_u32();
                }
                let Some(array_oid) = super::types::pg_array_oid(oid) else {
                    return;
                };
                oid = array_oid;
            }
            set_hint(&mut hints[*index], oid);
        };
        match shape {
            QueryExpr::Table(q) => {
                for item in &q.select_items {
                    if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                        reddb_engine::query::parameters::visit_expr(expr, &mut |expr| {
                            if let Expr::Case { branches, .. } = expr {
                                for (condition, _) in branches {
                                    infer_comparisons(
                                        condition,
                                        table,
                                        alias,
                                        &mut |param, name| {
                                            infer(param, name, false);
                                        },
                                    );
                                }
                            }
                        });
                    }
                }
            }
            QueryExpr::Insert(q) => {
                for row in &q.value_exprs {
                    for (value, name) in row.iter().zip(&q.columns) {
                        infer(value, name, false);
                    }
                }
            }
            QueryExpr::Update(q) => {
                for (name, value) in &q.assignment_exprs {
                    infer(value, name, false);
                }
                if let Some(insert) = source.and_then(|source| source.merge_insert.as_ref()) {
                    for (name, value) in insert.columns.iter().zip(&insert.values) {
                        infer(value, name, false);
                    }
                }
            }
            _ => {}
        }
        if let Some(predicate) = predicate {
            infer_comparisons(predicate, table, alias, &mut |expr, name| {
                infer(expr, name, false)
            });
            reddb_engine::query::parameters::visit_expr(predicate, &mut |expr| {
                let Expr::InList { target, values, .. } = expr else {
                    return;
                };
                if let Expr::Column {
                    field:
                        FieldRef::TableColumn {
                            table: qualifier,
                            column,
                        },
                    ..
                } = target.as_ref()
                {
                    if qualifier.is_empty()
                        || qualifier == table
                        || Some(qualifier.as_str()) == alias
                    {
                        for value in values {
                            infer(value, column, false);
                        }
                    }
                }
            });
        }
        reddb_engine::query::parameters::visit_query_expr(shape, &mut |expr| {
            let Expr::BinaryOp {
                op: BinOp::Eq,
                lhs,
                rhs,
                ..
            } = expr
            else {
                return;
            };
            let Some(array) = rhs.any_array_operand() else {
                return;
            };
            if let Expr::Column {
                field:
                    FieldRef::TableColumn {
                        table: qualifier,
                        column,
                    },
                ..
            } = lhs.as_ref()
            {
                if qualifier.is_empty() || qualifier == table || Some(qualifier.as_str()) == alias {
                    infer(array, column, true);
                }
            }
        });
    }
    if let (Some(predicate), Some(source)) = (predicate, source) {
        if let Some(contract) = runtime.db().collection_contract_arc(&source.table) {
            infer_comparisons(
                predicate,
                &source.table,
                source.alias.as_deref(),
                &mut |expr, name| {
                    let Expr::Parameter { index, .. } = expr else {
                        return;
                    };
                    if let Some(oid) = contract
                        .declared_columns
                        .iter()
                        .find(|column| column.name == name)
                        .and_then(|column| declared_type_oid(&column.data_type))
                    {
                        set_hint(&mut hints[*index], oid);
                    }
                },
            );
        }
    }
    for (slot, hint) in oids.iter_mut().zip(hints) {
        if (*slot == 0 || *slot == PgOid::Unknown.as_u32()) && hint != 0 {
            *slot = hint;
        }
    }
}

fn set_hint(hint: &mut u32, oid: u32) {
    if *hint == 0 {
        *hint = oid;
    } else if *hint != oid {
        *hint = PgOid::Unknown.as_u32();
    }
}

fn infer_comparisons(
    expr: &Expr,
    table: &str,
    alias: Option<&str>,
    infer: &mut impl FnMut(&Expr, &str),
) {
    let Expr::BinaryOp { op, lhs, rhs, .. } = expr else {
        return;
    };
    match op {
        BinOp::And | BinOp::Or => {
            infer_comparisons(lhs, table, alias, infer);
            infer_comparisons(rhs, table, alias, infer);
        }
        BinOp::Eq
        | BinOp::Ne
        | BinOp::Lt
        | BinOp::Le
        | BinOp::Gt
        | BinOp::Ge
        | BinOp::IsDistinctFrom
        | BinOp::IsNotDistinctFrom => {
            for (column, param) in [(lhs, rhs), (rhs, lhs)] {
                if let Expr::Column {
                    field:
                        FieldRef::TableColumn {
                            table: qualifier,
                            column,
                        },
                    ..
                } = column.as_ref()
                {
                    if qualifier.is_empty()
                        || qualifier == table
                        || Some(qualifier.as_str()) == alias
                    {
                        infer(param, column);
                    }
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use reddb_rql::modes::parse_multi;

    #[test]
    fn describe_single_table_parameters_preserves_declared_types() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        runtime
            .execute_query("CREATE TABLE p (id INT, label TEXT)")
            .unwrap();
        let shape = parse_multi("UPDATE p SET label = $1 WHERE id = $2").unwrap();
        let mut oids = [0, 0];
        infer_param_oids(&runtime, &shape, &mut oids);
        assert_eq!(oids, [25, 23]);
        let shape = parse_multi("SELECT label FROM p WHERE id = $1 LIMIT $2 OFFSET $3").unwrap();
        let mut oids = [20, 0, 0];
        infer_param_oids(&runtime, &shape, &mut oids);
        assert_eq!(oids, [20, 20, 20]);
        let shape = parse_multi("SELECT label FROM p WHERE id = $1 OR label = $1").unwrap();
        let mut oids = [705];
        infer_param_oids(&runtime, &shape, &mut oids);
        assert_eq!(oids, [705]);
    }
}
