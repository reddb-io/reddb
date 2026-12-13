//! Proptest strategies for valid migration DSL statements (issue #88).

use std::fmt::Write as _;

use proptest::prelude::*;

pub use super::ident;
use super::{one_of_str, push_opt};

pub fn col_type() -> impl Strategy<Value = String> {
    one_of_str(&["INTEGER", "BIGINT", "TEXT", "BOOLEAN", "FLOAT"])
}

pub fn col_def() -> impl Strategy<Value = String> {
    (ident(), col_type()).prop_map(|(c, t)| format!("{c} {t}"))
}

pub fn create_table_stmt() -> impl Strategy<Value = String> {
    (ident(), proptest::collection::vec(col_def(), 1..4))
        .prop_map(|(table, cols)| format!("CREATE TABLE {table} ({})", cols.join(", ")))
}

pub fn alter_table_add_stmt() -> impl Strategy<Value = String> {
    (ident(), col_def()).prop_map(|(table, def)| format!("ALTER TABLE {table} ADD COLUMN {def}"))
}

pub fn alter_table_drop_stmt() -> impl Strategy<Value = String> {
    (ident(), ident()).prop_map(|(table, col)| format!("ALTER TABLE {table} DROP COLUMN {col}"))
}

pub fn create_index_stmt() -> impl Strategy<Value = String> {
    (
        any::<bool>(),
        ident(),
        ident(),
        proptest::collection::vec(ident(), 1..3),
    )
        .prop_map(|(unique, idx, table, cols)| {
            let kw = if unique {
                "CREATE UNIQUE INDEX"
            } else {
                "CREATE INDEX"
            };
            format!("{kw} {idx} ON {table} ({})", cols.join(", "))
        })
}

pub fn drop_index_stmt() -> impl Strategy<Value = String> {
    ident().prop_map(|name| format!("DROP INDEX {name}"))
}

pub fn migration_body_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        create_table_stmt(),
        alter_table_add_stmt(),
        alter_table_drop_stmt(),
        create_index_stmt(),
        drop_index_stmt(),
    ]
}

pub fn create_migration_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        proptest::option::of(proptest::collection::vec(ident(), 1..3)),
        proptest::option::of(1u64..1000),
        any::<bool>(),
        migration_body_stmt(),
    )
        .prop_map(|(name, deps, batch, no_rb, body)| {
            let mut s = format!("CREATE MIGRATION {name}");
            push_opt(&mut s, "DEPENDS ON", deps.map(|d| d.join(", ")));
            if let Some(b) = batch {
                let _ = write!(s, " BATCH {b} ROWS");
            }
            if no_rb {
                s.push_str(" NO ROLLBACK");
            }
            let _ = write!(s, " AS {body}");
            s
        })
}

pub fn apply_migration_stmt() -> impl Strategy<Value = String> {
    (
        prop_oneof![ident(), Just("*".to_string())],
        proptest::option::of(ident()),
    )
        .prop_map(|(target, tenant)| {
            let mut s = format!("APPLY MIGRATION {target}");
            push_opt(&mut s, "FOR TENANT", tenant);
            s
        })
}

pub fn rollback_migration_stmt() -> impl Strategy<Value = String> {
    ident().prop_map(|name| format!("ROLLBACK MIGRATION {name}"))
}

pub fn explain_migration_stmt() -> impl Strategy<Value = String> {
    ident().prop_map(|name| format!("EXPLAIN MIGRATION {name}"))
}

pub fn any_migration_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        create_migration_stmt(),
        apply_migration_stmt(),
        rollback_migration_stmt(),
        explain_migration_stmt(),
    ]
}
