use super::*;
use std::borrow::Cow;

pub(in crate::runtime) fn with_absent_fields<'a>(
    db: Option<&RedDB>,
    record: &'a UnifiedRecord,
    table: Option<&str>,
    alias: Option<&str>,
    visit: impl FnOnce(&mut dyn FnMut(&FieldRef)),
) -> Cow<'a, UnifiedRecord> {
    add_absent_fields(db, record, table, alias, &|_, _| true, false, visit)
}

pub(in crate::runtime) fn with_absent_shown_fields<'a>(
    db: Option<&RedDB>,
    record: &'a UnifiedRecord,
    table: Option<&str>,
    alias: Option<&str>,
    visit: impl FnOnce(&mut dyn FnMut(&FieldRef)),
) -> Cow<'a, UnifiedRecord> {
    use crate::catalog::CollectionModel;
    let holds = |contract: &crate::physical::CollectionContract, object: &str| match contract
        .declared_model
    {
        CollectionModel::Document => true,
        CollectionModel::TABLE => {
            let mut declared = contract.declared_columns.iter();
            declared.any(|column| column.name == object)
        }
        _ => false,
    };
    add_absent_fields(db, record, table, alias, &holds, true, visit)
}

fn add_absent_fields<'a>(
    db: Option<&RedDB>,
    record: &'a UnifiedRecord,
    table: Option<&str>,
    alias: Option<&str>,
    holds: &dyn Fn(&crate::physical::CollectionContract, &str) -> bool,
    shown: bool,
    visit: impl FnOnce(&mut dyn FnMut(&FieldRef)),
) -> Cow<'a, UnifiedRecord> {
    let mut seen = Cow::Borrowed(record);
    let (Some(db), Some(table)) = (db, table) else {
        return seen;
    };
    let alias = alias.unwrap_or(table);
    visit(&mut |field| {
        let FieldRef::TableColumn {
            table: before_dot,
            column,
        } = field
        else {
            return;
        };
        let own = before_dot.is_empty()
            || runtime_table_context_matches(before_dot, Some(table), Some(alias));
        let path = match own {
            true if !column.contains('.') => return,
            true => Cow::Borrowed(column.as_str()),
            false => Cow::Owned(format!("{before_dot}.{column}")),
        };
        if seen.get(&path).is_some() {
            return;
        }
        let segments = parse_runtime_document_path(&path);
        let Some((object, inside)) = segments.split_first() else {
            return;
        };
        if inside.is_empty() {
            return;
        }
        let present = seen.get(object).is_some();
        if present && !(shown && seen.get(&inside.join(".")).is_some()) {
            return;
        }
        let value = resolve_runtime_document_path(&seen, &path);
        if !present && value.is_none() {
            return;
        }
        let kind = seen.get("rkind").and_then(Value::as_text);
        if object == "properties" && matches!(kind, Some("node" | "edge")) {
            return;
        }
        let field = FieldRef::column(object, &inside.join("."));
        if db
            .collection_contract_arc(table)
            .is_some_and(|contract| holds(&contract, object))
            && crate::runtime::query_exec::names_nested_field(db, table, alias, &field)
        {
            let value = value.filter(|_| present).unwrap_or(Value::Null);
            seen.to_mut().set(&path, value);
        }
    });
    seen
}

pub(in crate::runtime) fn visit_filter_fields(filter: &Filter, visit: &mut dyn FnMut(&FieldRef)) {
    match filter {
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => visit(field),
        Filter::CompareFields { left, right, .. } => {
            visit(left);
            visit(right);
        }
        Filter::CompareExpr { lhs, rhs, .. } => {
            visit_expr_fields(lhs, visit);
            visit_expr_fields(rhs, visit);
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            visit_filter_fields(left, visit);
            visit_filter_fields(right, visit);
        }
        Filter::Not(inner) => visit_filter_fields(inner, visit),
    }
}

pub(in crate::runtime) fn visit_projection_fields(
    projection: &Projection,
    visit: &mut dyn FnMut(&FieldRef),
) {
    match projection {
        Projection::Field(field, _) => visit(field),
        Projection::Column(column) | Projection::Alias(column, _) => {
            if column.contains('.') && !column.starts_with("LIT:") {
                visit(&FieldRef::column("", column));
            }
        }
        Projection::Function(_, args) => {
            for arg in args {
                visit_projection_fields(arg, visit);
            }
        }
        Projection::Expression(filter, _) => visit_filter_fields(filter, visit),
        Projection::All | Projection::Window { .. } => {}
    }
}

pub(in crate::runtime) fn visit_expr_fields(
    expr: &reddb_rql::ast::Expr,
    visit: &mut dyn FnMut(&FieldRef),
) {
    reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
        if let reddb_rql::ast::Expr::Column { field, .. } = part {
            visit(field);
        }
    });
}
