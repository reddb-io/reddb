//! Proptest strategies for valid SQL statements.

use proptest::prelude::*;

pub use super::ident;
use super::{one_of_static, one_of_str, push_opt};

pub fn int_lit() -> impl Strategy<Value = String> {
    (0u64..1000u64).prop_map(|n| n.to_string())
}

pub fn str_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ]{0,12}".prop_map(|s| format!("'{s}'"))
}

pub fn literal() -> impl Strategy<Value = String> {
    prop_oneof![int_lit(), str_lit(), one_of_str(&["TRUE", "FALSE", "NULL"])]
}

pub fn predicate() -> impl Strategy<Value = String> {
    (
        ident(),
        one_of_static(&["=", "!=", "<", ">", "<=", ">="]),
        literal(),
    )
        .prop_map(|(c, o, v)| format!("{c} {o} {v}"))
}

pub fn where_clause() -> impl Strategy<Value = String> {
    proptest::collection::vec(predicate(), 1..4).prop_map(|preds| preds.join(" AND "))
}

pub fn projection() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("*".to_string()),
        proptest::collection::vec(ident(), 1..4).prop_map(|cols| cols.join(", ")),
    ]
}

pub fn select_stmt() -> impl Strategy<Value = String> {
    (
        projection(),
        ident(),
        proptest::option::of(where_clause()),
        proptest::option::of(ident()),
        proptest::option::of(0u32..1000),
    )
        .prop_map(|(proj, table, wh, order, limit)| {
            let mut s = format!("SELECT {proj} FROM {table}");
            push_opt(&mut s, "WHERE", wh);
            push_opt(&mut s, "ORDER BY", order);
            push_opt(&mut s, "LIMIT", limit);
            s
        })
}

pub fn insert_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        1usize..=3,
        proptest::collection::vec(proptest::collection::vec(literal(), 3), 1..3),
    )
        .prop_map(|(table, n_cols, rows)| {
            let cols: Vec<String> = (0..n_cols).map(|i| format!("col_{i}")).collect();
            let rows_s = rows
                .into_iter()
                .map(|r| {
                    format!(
                        "({})",
                        r.into_iter().take(n_cols).collect::<Vec<_>>().join(", ")
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("INSERT INTO {table} ({}) VALUES {rows_s}", cols.join(", "))
        })
}

pub fn update_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        1usize..=3,
        proptest::collection::vec(literal(), 3),
        proptest::option::of(where_clause()),
    )
        .prop_map(|(table, n_sets, vals, wh)| {
            let sets: Vec<String> = (0..n_sets)
                .map(|i| format!("col_{i} = {}", vals[i]))
                .collect();
            let mut s = format!("UPDATE {table} SET {}", sets.join(", "));
            push_opt(&mut s, "WHERE", wh);
            s
        })
}

pub fn delete_stmt() -> impl Strategy<Value = String> {
    (ident(), proptest::option::of(where_clause())).prop_map(|(table, wh)| {
        let mut s = format!("DELETE FROM {table}");
        push_opt(&mut s, "WHERE", wh);
        s
    })
}

pub fn any_stmt() -> impl Strategy<Value = String> {
    prop_oneof![select_stmt(), insert_stmt(), update_stmt(), delete_stmt()]
}
