use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn int_lit() -> impl Strategy<Value = String> {
    (0u64..1000u64).prop_map(|n| n.to_string())
}

pub fn str_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ]{0,12}".prop_map(|s| format!("'{}'", s))
}

pub fn literal() -> impl Strategy<Value = String> {
    prop_oneof![
        int_lit(),
        str_lit(),
        Just("TRUE".to_string()),
        Just("FALSE".to_string()),
        Just("NULL".to_string()),
    ]
}

pub fn predicate() -> impl Strategy<Value = String> {
    let op = prop_oneof![
        Just("="),
        Just("!="),
        Just("<"),
        Just(">"),
        Just("<="),
        Just(">=")
    ];
    (ident(), op, literal()).prop_map(|(c, o, v)| format!("{} {} {}", c, o, v))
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
            let mut s = format!("SELECT {} FROM {}", proj, table);
            if let Some(w) = wh {
                s.push_str(" WHERE ");
                s.push_str(&w);
            }
            if let Some(o) = order {
                s.push_str(" ORDER BY ");
                s.push_str(&o);
            }
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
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
            let cols: Vec<String> = (0..n_cols).map(|i| format!("col_{}", i)).collect();
            let cols_s = cols.join(", ");
            let rows_s = rows
                .into_iter()
                .map(|r| {
                    let truncated: Vec<String> = r.into_iter().take(n_cols).collect();
                    format!("({})", truncated.join(", "))
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("INSERT INTO {} ({}) VALUES {}", table, cols_s, rows_s)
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
            let sets_s = (0..n_sets)
                .map(|i| format!("col_{} = {}", i, vals[i]))
                .collect::<Vec<_>>()
                .join(", ");
            let mut s = format!("UPDATE {} SET {}", table, sets_s);
            if let Some(w) = wh {
                s.push_str(" WHERE ");
                s.push_str(&w);
            }
            s
        })
}

pub fn delete_stmt() -> impl Strategy<Value = String> {
    (ident(), proptest::option::of(where_clause())).prop_map(|(table, wh)| {
        let mut s = format!("DELETE FROM {}", table);
        if let Some(w) = wh {
            s.push_str(" WHERE ");
            s.push_str(&w);
        }
        s
    })
}

pub fn any_stmt() -> impl Strategy<Value = String> {
    prop_oneof![select_stmt(), insert_stmt(), update_stmt(), delete_stmt(),]
}
