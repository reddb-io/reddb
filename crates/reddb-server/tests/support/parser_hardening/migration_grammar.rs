use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn col_type() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("INTEGER".to_string()),
        Just("BIGINT".to_string()),
        Just("TEXT".to_string()),
        Just("BOOLEAN".to_string()),
        Just("FLOAT".to_string()),
    ]
}

pub fn col_def() -> impl Strategy<Value = String> {
    (ident(), col_type()).prop_map(|(c, t)| format!("{} {}", c, t))
}

pub fn create_table_stmt() -> impl Strategy<Value = String> {
    (ident(), proptest::collection::vec(col_def(), 1..4)).prop_map(|(table, cols)| {
        let cols_s = cols.join(", ");
        format!("CREATE TABLE {} ({})", table, cols_s)
    })
}

pub fn alter_table_add_stmt() -> impl Strategy<Value = String> {
    (ident(), col_def())
        .prop_map(|(table, def)| format!("ALTER TABLE {} ADD COLUMN {}", table, def))
}

pub fn alter_table_drop_stmt() -> impl Strategy<Value = String> {
    (ident(), ident()).prop_map(|(table, col)| format!("ALTER TABLE {} DROP COLUMN {}", table, col))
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
            format!("{} {} ON {} ({})", kw, idx, table, cols.join(", "))
        })
}

pub fn drop_index_stmt() -> impl Strategy<Value = String> {
    ident().prop_map(|name| format!("DROP INDEX {}", name))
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
            let mut s = format!("CREATE MIGRATION {}", name);
            if let Some(d) = deps {
                s.push_str(&format!(" DEPENDS ON {}", d.join(", ")));
            }
            if let Some(b) = batch {
                s.push_str(&format!(" BATCH {} ROWS", b));
            }
            if no_rb {
                s.push_str(" NO ROLLBACK");
            }
            s.push_str(" AS ");
            s.push_str(&body);
            s
        })
}

pub fn apply_migration_stmt() -> impl Strategy<Value = String> {
    (
        prop_oneof![ident(), Just("*".to_string())],
        proptest::option::of(ident()),
    )
        .prop_map(|(target, tenant)| {
            let mut s = format!("APPLY MIGRATION {}", target);
            if let Some(t) = tenant {
                s.push_str(&format!(" FOR TENANT {}", t));
            }
            s
        })
}

pub fn rollback_migration_stmt() -> impl Strategy<Value = String> {
    ident().prop_map(|name| format!("ROLLBACK MIGRATION {}", name))
}

pub fn explain_migration_stmt() -> impl Strategy<Value = String> {
    ident().prop_map(|name| format!("EXPLAIN MIGRATION {}", name))
}

pub fn any_migration_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        create_migration_stmt(),
        apply_migration_stmt(),
        rollback_migration_stmt(),
        explain_migration_stmt(),
    ]
}
