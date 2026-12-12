//! Proptest strategies for subquery-shaped SQL strings (issue #106).

use proptest::prelude::*;

use super::one_of_static;
pub use super::sql_grammar::{ident, literal};

pub fn inner_select() -> impl Strategy<Value = String> {
    (ident(), ident(), proptest::option::of((ident(), literal()))).prop_map(|(col, table, wh)| {
        let mut s = format!("SELECT {col} FROM {table}");
        if let Some((wcol, wval)) = wh {
            s.push_str(&format!(" WHERE {wcol} = {wval}"));
        }
        s
    })
}

pub fn where_in_subquery_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), any::<bool>(), inner_select()).prop_map(|(outer, col, neg, inner)| {
        let kw = if neg { "NOT IN" } else { "IN" };
        format!("SELECT * FROM {outer} WHERE {col} {kw} ({inner})")
    })
}

pub fn where_exists_subquery_stmt() -> impl Strategy<Value = String> {
    (ident(), any::<bool>(), inner_select()).prop_map(|(outer, neg, inner)| {
        let kw = if neg { "NOT EXISTS" } else { "EXISTS" };
        format!("SELECT * FROM {outer} WHERE {kw} ({inner})")
    })
}

pub fn scalar_subquery_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        ident(),
        one_of_static(&["=", "!=", "<", ">", "<=", ">="]),
        inner_select(),
    )
        .prop_map(|(outer, col, o, inner)| {
            format!("SELECT * FROM {outer} WHERE {col} {o} ({inner})")
        })
}

pub fn from_aliased_subquery_stmt() -> impl Strategy<Value = String> {
    (inner_select(), ident()).prop_map(|(inner, alias)| format!("FROM ({inner}) AS {alias}"))
}

pub fn correlated_subquery_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), ident(), ident()).prop_map(|(outer, inner, col, jcol)| {
        format!(
            "SELECT * FROM {outer} o WHERE o.{col} = (SELECT {col} FROM {inner} i WHERE i.{jcol} = o.{jcol})"
        )
    })
}

pub fn any_subquery_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        where_in_subquery_stmt(),
        where_exists_subquery_stmt(),
        scalar_subquery_stmt(),
        from_aliased_subquery_stmt(),
        correlated_subquery_stmt(),
    ]
}

pub fn nested_scalar_subquery(depth: usize) -> String {
    format!(
        "SELECT * FROM outer_t WHERE x = ({}SELECT x FROM t{})",
        "SELECT x FROM t WHERE x = (".repeat(depth),
        ")".repeat(depth)
    )
}

pub fn nested_in_subquery(depth: usize) -> String {
    format!(
        "{}SELECT x FROM t{}",
        "SELECT x FROM t WHERE x IN (".repeat(depth),
        ")".repeat(depth)
    )
}
