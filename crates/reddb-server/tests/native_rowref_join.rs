use reddb_server::storage::{EntityId, UnifiedEntity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

#[test]
fn indexed_rowref_join_preserves_duplicates_and_mixed_operands() {
    check_reference_join(
        "ROWREF",
        Value::RowRef,
        Value::VectorRef("tenant:items".into(), u64::MAX),
    );
}

#[test]
fn indexed_vectorref_join_preserves_duplicates_and_mixed_operands() {
    check_reference_join(
        "VECTORREF",
        Value::VectorRef,
        Value::NodeRef(format!("tenant:items:{}", u64::MAX)),
    );
}

#[test]
fn indexed_docref_join_preserves_duplicates_and_mixed_operands() {
    check_reference_join(
        "DOCREF",
        Value::DocRef,
        Value::text(format!("tenant:items#{}", u64::MAX)),
    );
}

fn check_reference_join(
    kind: &str,
    reference: fn(std::sync::Arc<str>, u64) -> Value,
    equivalent: Value,
) {
    let max = u64::MAX;
    for mixed_side in [None, Some("lhs"), Some("rhs")] {
        let db = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        for table in ["lhs", "rhs"] {
            db.execute_query(&format!(
                "CREATE TABLE {table} (v {kind}, {table}_marker INTEGER)"
            ))
            .unwrap();
            let manager = db.db().store().get_collection(table).unwrap();
            let mut keys = vec![
                reference("tenant:items".into(), max),
                reference("tenant:items".into(), max),
                reference("tenant:items".into(), max - 1),
                reference(table.into(), max),
            ];
            // Same name and ID across the colon and document namespaces must never match.
            if table == "lhs" {
                keys[3] = if kind == "DOCREF" {
                    Value::VectorRef("tenant:items".into(), max)
                } else {
                    Value::DocRef("tenant:items".into(), max)
                };
            }
            // Mixed persisted rows exercise the transition after a native bucket already exists.
            if mixed_side == Some(table) {
                keys[1] = equivalent.clone();
            }
            for (i, key) in keys.into_iter().enumerate() {
                let id = i as u64 + 1;
                manager
                    .insert(UnifiedEntity::table_row(
                        EntityId::new(1000 + id),
                        table,
                        id,
                        vec![key, Value::Integer(id as i64)],
                    ))
                    .unwrap();
            }
        }
        let mut matched = vec![(1, 1), (1, 2), (2, 1), (2, 2), (3, 3)];
        for join in ["INNER", "FULL OUTER"] {
            let sql = format!("SELECT l.lhs_marker AS lm, r.rhs_marker AS rm FROM lhs AS l {join} JOIN rhs AS r ON l.v = r.v");
            let mut pairs: Vec<_> = db
                .execute_query(&sql)
                .unwrap()
                .result
                .records
                .iter()
                .map(|row| {
                    let marker = |name| match row.get(name) {
                        Some(Value::Integer(v)) => *v,
                        None | Some(Value::Null) => 0,
                        other => panic!("unexpected marker {other:?}"),
                    };
                    (marker("lm"), marker("rm"))
                })
                .collect();
            pairs.sort_unstable();
            if join == "FULL OUTER" {
                matched.extend([(0, 4), (4, 0)]);
                matched.sort_unstable();
            }
            assert_eq!(pairs, matched, "{join}, mixed side {mixed_side:?}");
        }
    }
}
