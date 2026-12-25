//! A row policy and the objects of the nested fields that it reads.
//!
//! A row of a table can lack the object `deep`. Then `deep.n` is NULL, and
//! `deep.n NOT IN (10)` accepted the row where one row was tested alone, but not
//! in a plain SELECT. So a condition that can accept NULL also needs the object,
//! for every action. `body` is such an object too, unless a row has a field of
//! that name.

use std::collections::BTreeSet;

use reddb_engine::query::parameters::visit_expr;
use reddb_engine::query::runtime::field_resolution::runtime_table_context_matches;
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter, QueryExpr, Span};
use reddb_rql::sql_lowering::filter_to_expr;
use reddb_types::Value;

use super::impl_core_outer_scope::{relation_scopes_for_query, selects_in_from, SelectReads};
use crate::catalog::SchemaMode;
use crate::physical::CollectionContract;
use crate::RedDB;

/// Let each condition of a policy of `table` need the objects of its fields.
/// Collections of documents and points have their own rule for a missing field.
pub(super) fn with_its_objects(db: &RedDB, table: &str, policy: Filter) -> Filter {
    let contract = db.collection_contract_arc(table).filter(|contract| {
        contract.declared_model.is_table() && contract.schema_mode != SchemaMode::Dynamic
    });
    match contract {
        Some(contract) => needing_objects(&contract, table, policy),
        None => policy,
    }
}

fn needing_objects(contract: &CollectionContract, table: &str, policy: Filter) -> Filter {
    let inside = |part: Box<Filter>| Box::new(needing_objects(contract, table, *part));
    match policy {
        Filter::And(left, right) => Filter::And(inside(left), inside(right)),
        Filter::Or(left, right) => Filter::Or(inside(left), inside(right)),
        condition if refuses_null(&condition) => condition,
        condition => {
            let mut names = BTreeSet::new();
            visit_expr(&filter_to_expr(&condition), &mut |part| match part {
                Expr::Column { field, .. } => names.extend(own_name(field, table)),
                Expr::Subquery { query, .. } => names_from_outside(&query.query, table, &mut names),
                _ => {}
            });
            let is_column = |name: &str| {
                let mut columns = contract.declared_columns.iter();
                columns.any(|column| column.name == name)
            };
            let nested = names.iter().filter(|name| !is_column(name));
            nested
                .filter_map(|name| has_object(table, name))
                .fold(condition, |condition, object| {
                    Filter::And(Box::new(condition), Box::new(object))
                })
        }
    }
}

/// The name of `field` in a row of `table`, without the name of the table.
fn own_name(field: &FieldRef, table: &str) -> Option<String> {
    let FieldRef::TableColumn {
        table: before,
        column,
    } = field
    else {
        return None;
    };
    if before.is_empty() || runtime_table_context_matches(before, Some(table), None) {
        return Some(column.clone());
    }
    let name = format!("{before}.{column}");
    // The name of a table can have a dot too.
    Some(match name.strip_prefix(table) {
        Some(rest) if rest.starts_with('.') => rest[1..].to_string(),
        _ => name,
    })
}

/// The names that `select`, a subquery of the policy, takes from the row with
/// the name of its table in front.
fn names_from_outside(select: &QueryExpr, table: &str, names: &mut BTreeSet<String>) {
    let scopes = relation_scopes_for_query(select);
    if scopes.iter().any(|name| name == table) {
        return;
    }
    let reads = SelectReads::of(select);
    for field in reads.fields.iter().chain(&reads.fields_after_grouping) {
        let FieldRef::TableColumn {
            table: before,
            column,
        } = field
        else {
            continue;
        };
        let name = format!("{before}.{column}");
        let rest = name.strip_prefix(table);
        if rest.is_some_and(|rest| rest.starts_with('.')) {
            names.extend(own_name(field, table));
        }
    }
    for inner in reads.subqueries.iter().chain(selects_in_from(select)) {
        names_from_outside(inner, table, names);
    }
}

/// The condition that a row has the object of the field `name`. A row can also
/// have a field that is called `deep.n`.
fn has_object(table: &str, name: &str) -> Option<Filter> {
    let object = object_of(name)?;
    let field = |name: &str| FieldRef::column(table, name);
    Some(Filter::Or(
        Box::new(Filter::IsNotNull(field(name))),
        Box::new(is_object(field(object))),
    ))
}

/// The object that holds the field `name`: `deep.a` for `deep.a.n`. If a row has
/// it, it has the objects around it too. A name in brackets can have a dot.
fn object_of(name: &str) -> Option<&str> {
    let mut end = 0;
    let mut in_brackets = false;
    for (at, letter) in name.char_indices() {
        match letter {
            '[' => (end, in_brackets) = (at, true),
            ']' => in_brackets = false,
            '.' if !in_brackets => end = at,
            _ => {}
        }
    }
    Some(&name[..end]).filter(|object| !object.is_empty())
}

/// The condition that `field` holds an object. `JSON_TYPEOF(field)` alone would
/// also accept text that reads as one.
fn is_object(field: FieldRef) -> Filter {
    let call = |name: &str, args| Expr::FunctionCall {
        name: name.to_string(),
        args,
        span: Span::synthetic(),
    };
    let text = |text: &str| Expr::lit(Value::text(text));
    let inside = call("JSON_OBJECT", vec![text("v"), Expr::col(field)]);
    let value = call("JSON_EXTRACT", vec![inside, text("$.v")]);
    Filter::CompareExpr {
        lhs: call("JSON_TYPEOF", vec![value]),
        op: CompareOp::Eq,
        rhs: text("object"),
    }
}

/// Whether a condition is never true for a column without a value.
fn refuses_null(condition: &Filter) -> bool {
    match condition {
        Filter::Compare { op, value, .. } => *op != CompareOp::Ne && !value.is_null(),
        Filter::In { values, .. } => !values.iter().any(Value::is_null),
        Filter::IsNotNull(_)
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => true,
        _ => false,
    }
}

#[test]
fn the_object_of_a_name() {
    for (name, object) in [
        ("n", None),
        ("deep.n", Some("deep")),
        ("deep.a.n", Some("deep.a")),
        ("body.deep.n", Some("body.deep")),
        ("tags[0]", Some("tags")),
        ("tags[0].n", Some("tags[0]")),
        ("[b.n]", None),
        ("[b.n].x", Some("[b.n]")),
    ] {
        assert_eq!(object_of(name), object, "{name}");
    }
}
