use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime_with_rows() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE compat_l (row_no INT, join_code INT)",
        "INSERT INTO compat_l (row_no, join_code) VALUES (2,8),(1,7),(3,NULL),(4,7)",
        "CREATE TABLE compat_r (r_no INT, join_code INT)",
        "INSERT INTO compat_r (r_no, join_code) VALUES (10,7),(20,7),(30,9),(40,NULL)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

#[test]
fn correlated_scalar_respects_row_policies_on_both_tables_and_refreshes_inner_writes() {
    let runtime = runtime_with_rows();
    for sql in [
        "SET CONFIG runtime.result_cache.enabled = true",
        "CREATE POLICY outer_visible ON compat_l FOR SELECT USING (row_no <= 2)",
        "ALTER TABLE compat_l ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY inner_visible ON compat_r FOR SELECT USING (r_no = 10)",
        "ALTER TABLE compat_r ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let query = "SELECT l.row_no, (SELECT COUNT(*) FROM compat_r AS r
                                  WHERE r.join_code = l.join_code) AS visible_count
                 FROM compat_l AS l ORDER BY l.row_no";
    let counts = || {
        runtime
            .execute_query(query)
            .unwrap()
            .result
            .records
            .iter()
            .map(|row| {
                (
                    row.get("row_no").cloned(),
                    row.get("visible_count").cloned(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        counts(),
        [(1, 1), (2, 0)]
            .map(|(id, count)| { (Some(Value::Integer(id)), Some(Value::Integer(count))) })
    );
    runtime
        .execute_query("INSERT INTO compat_r (r_no, join_code) VALUES (10,8)")
        .unwrap();
    assert_eq!(
        counts(),
        [(1, 1), (2, 1)]
            .map(|(id, count)| { (Some(Value::Integer(id)), Some(Value::Integer(count))) })
    );
    runtime
        .execute_query("DROP POLICY inner_visible ON compat_r")
        .unwrap();
    assert_eq!(
        counts(),
        [(1, 0), (2, 0)]
            .map(|(id, count)| { (Some(Value::Integer(id)), Some(Value::Integer(count))) })
    );
}

#[test]
fn sql_identity_and_added_defaults_survive_reopen() {
    let directory = tempfile::tempdir().expect("database directory");
    let path = directory.path().join("schema_defaults.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
    let matching_ids = |runtime: &RedDBRuntime| {
        let mut ids: Vec<_> = runtime
            .execute_query("SELECT id FROM schema_defaults WHERE score = 7")
            .expect("read rows filtered on the added default")
            .result
            .records
            .iter()
            .map(|row| match row.get("id") {
                Some(Value::Integer(id)) => *id,
                other => panic!("expected integer id, found {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    };
    let runtime = open();
    for sql in [
        "CREATE TABLE schema_defaults (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, label TEXT)",
        "INSERT INTO schema_defaults (label) VALUES ('first')",
        "BEGIN",
        "INSERT INTO schema_defaults (label) VALUES ('discarded')",
        "ROLLBACK",
        "ALTER TABLE schema_defaults ADD COLUMN score INT DEFAULT 7",
        "INSERT INTO schema_defaults (label, score) VALUES ('null', NULL)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    assert_eq!(matching_ids(&runtime), vec![1]);
    runtime
        .execute_query("CREATE INDEX schema_defaults_score_idx ON schema_defaults (score)")
        .expect("create index on the backfilled column");
    assert_eq!(matching_ids(&runtime), vec![1]);
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);

    let runtime = open();
    let inserted = runtime
        .execute_query("INSERT INTO schema_defaults (label) VALUES ('later') RETURNING id")
        .expect("allocation after reopen");
    assert_eq!(
        inserted.result.records[0].get("id"),
        Some(&Value::Integer(4))
    );
    assert_eq!(matching_ids(&runtime), vec![1, 4]);
    let rows = runtime
        .execute_query("SELECT id, score FROM schema_defaults ORDER BY id")
        .expect("read persisted rows")
        .result
        .records;
    assert_eq!(rows.len(), 3);
    let expected = [
        (1, Value::Integer(7)),
        (3, Value::Null),
        (4, Value::Integer(7)),
    ];
    for (row, (id, score)) in rows.iter().zip(expected) {
        assert_eq!(row.get("id"), Some(&Value::Integer(id)));
        assert_eq!(row.get("score"), Some(&score));
    }
}

#[test]
fn signed_integer_assignment_and_cast_accept_padded_text() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE signed_values (n INT4, wide INT8)",
        "INSERT INTO signed_values (n, wide) VALUES ('   -123456 ', ' +4567890123456789 ')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    assert!(runtime
        .execute_query("INSERT INTO signed_values (n, wide) VALUES ('5', '6'), (' 4 2 ', '7')")
        .is_err());
    let result = runtime
        .execute_query("SELECT n, wide, CAST('  +42 ' AS INT) AS parsed FROM signed_values")
        .expect("read assignment and cast results");
    let [record] = result.result.records.as_slice() else {
        panic!("expected only the valid statement to insert a row");
    };
    assert_eq!(record.get("n"), Some(&Value::Integer(-123456)));
    assert_eq!(record.get("wide"), Some(&Value::BigInt(4567890123456789)));
    assert_eq!(record.get("parsed"), Some(&Value::Integer(42)));
}

#[test]
fn native_temporary_ddl_does_not_create_a_persistent_relation() {
    let runtime = runtime_with_rows();
    let error = runtime
        .execute_query("CREATE TEMP TABLE transient_rows (id INT)")
        .expect_err("session-less temporary DDL")
        .to_string();
    assert!(error.contains("temporary tables require a PostgreSQL session"));
    assert!(runtime
        .db()
        .collection_contract_arc("transient_rows")
        .is_none());
}

#[test]
fn is_distinct_from_returns_a_boolean_for_nulls_and_values() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query(
            "SELECT NULL IS DISTINCT FROM NULL AS both_null,
                    2 IS DISTINCT FROM NULL AS right_null,
                    NULL IS DISTINCT FROM 2 AS left_null,
                    2 IS DISTINCT FROM 2.0 AS equal,
                    9007199254740992::bigint IS DISTINCT FROM 9007199254740993::bigint AS unequal,
                    2 = 2 IS DISTINCT FROM TRUE AS left_comparison,
                    FALSE IS DISTINCT FROM 2 = 2 AS right_comparison",
        )
        .expect("scalar distinctness comparisons");
    let [record] = result.result.records.as_slice() else {
        panic!("expected one scalar row");
    };
    for name in ["right_null", "left_null", "unequal", "right_comparison"] {
        assert_eq!(record.get(name), Some(&Value::Boolean(true)), "{name}");
    }
    for name in ["both_null", "equal", "left_comparison"] {
        assert_eq!(record.get(name), Some(&Value::Boolean(false)), "{name}");
    }
}

#[test]
fn is_distinct_from_filters_nulls_in_prepared_and_grouped_queries() {
    let runtime = runtime_with_rows();
    let prepared = runtime
        .execute_query_with_params(
            "SELECT row_no FROM compat_l WHERE (join_code IS DISTINCT FROM $1) ORDER BY row_no",
            &[Value::Null],
        )
        .expect("parameterized distinctness comparison");
    let row_numbers: Vec<_> = prepared
        .result
        .records
        .iter()
        .map(|row| row.get("row_no").cloned())
        .collect();
    assert_eq!(
        row_numbers,
        [1, 2, 4].map(|row_no| Some(Value::Integer(row_no)))
    );

    let aggregated = runtime
        .execute_query(
            "SELECT join_code AS code,
                    COUNT(*) FILTER (WHERE join_code IS DISTINCT FROM NULL) AS present
             FROM compat_l GROUP BY join_code
             HAVING (COUNT(*) IS DISTINCT FROM 2)
             ORDER BY code",
        )
        .expect("distinctness in aggregate predicates");
    let [with_code, no_code] = aggregated.result.records.as_slice() else {
        panic!("expected two groups with one row each");
    };
    assert_eq!(with_code.get("code"), Some(&Value::Integer(8)));
    assert_eq!(with_code.get("present"), Some(&Value::Integer(1)));
    assert_eq!(no_code.get("code"), Some(&Value::Null));
    assert_eq!(no_code.get("present"), Some(&Value::Integer(0)));
}

#[test]
fn is_not_distinct_from_returns_a_boolean_for_nulls_and_values() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query(
            "SELECT NULL IS NOT DISTINCT FROM NULL AS both_null,
                    2 IS NOT DISTINCT FROM NULL AS right_null,
                    NULL IS NOT DISTINCT FROM 2 AS left_null,
                    2 IS NOT DISTINCT FROM 2.0 AS equal,
                    9007199254740992::bigint IS NOT DISTINCT FROM 9007199254740993::bigint AS unequal,
                    2 = 2 IS NOT DISTINCT FROM TRUE AS left_comparison,
                    FALSE IS NOT DISTINCT FROM 2 = 3 AS right_comparison",
        )
        .expect("scalar null-safe comparisons");
    let [record] = result.result.records.as_slice() else {
        panic!("expected one scalar row");
    };
    for name in ["both_null", "equal", "left_comparison", "right_comparison"] {
        assert_eq!(record.get(name), Some(&Value::Boolean(true)), "{name}");
    }
    for name in ["right_null", "left_null", "unequal"] {
        assert_eq!(record.get(name), Some(&Value::Boolean(false)), "{name}");
    }
}

#[test]
fn is_not_distinct_from_filters_before_limit_and_binds_parameters() {
    let runtime = runtime_with_rows();
    for result in [
        runtime.execute_query(
            "SELECT row_no FROM compat_l
             WHERE join_code IS NOT DISTINCT FROM NULL LIMIT 1",
        ),
        runtime.execute_query_with_params(
            "SELECT row_no FROM compat_l WHERE join_code IS NOT DISTINCT FROM $1",
            &[Value::Null],
        ),
        runtime.execute_query(
            "SELECT row_no FROM compat_l
             WHERE row_no = 3 IS NOT DISTINCT FROM TRUE",
        ),
    ] {
        let result = result.expect("null-safe WHERE comparison");
        let [row] = result.result.records.as_slice() else {
            panic!("expected only the NULL join key");
        };
        assert_eq!(row.get("row_no"), Some(&Value::Integer(3)));
    }
}

#[test]
fn is_not_distinct_from_works_with_filtered_and_correlated_aggregates() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query(
            "SELECT l.join_code AS code,
                    COUNT(*) FILTER (WHERE l.join_code IS NOT DISTINCT FROM NULL) AS missing
             FROM compat_l l GROUP BY l.join_code
             HAVING EXISTS (SELECT 1 FROM compat_r r
                 WHERE r.join_code IS NOT DISTINCT FROM l.join_code)
             ORDER BY code",
        )
        .expect("null-safe correlated predicate");
    let [with_code, no_code] = result.result.records.as_slice() else {
        panic!("expected the non-null and NULL matches");
    };
    assert_eq!(with_code.get("code"), Some(&Value::Integer(7)));
    assert_eq!(with_code.get("missing"), Some(&Value::Integer(0)));
    assert_eq!(no_code.get("code"), Some(&Value::Null));
    assert_eq!(no_code.get("missing"), Some(&Value::Integer(1)));

    let result = runtime
        .execute_query(
            "SELECT COUNT(*) AS total FROM compat_l l CROSS JOIN compat_r r
             WHERE l.join_code IS NOT DISTINCT FROM r.join_code",
        )
        .expect("null-safe comparison on joined rows");
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(5))
    );
}

#[test]
fn having_exists_binds_outer_aggregates_and_group_keys() {
    let runtime = runtime_with_rows();
    for sql in [
        "CREATE TABLE exists_targets (total INT, match_code INT)",
        "INSERT INTO exists_targets (total, match_code) VALUES (5,7),(5,7),(2,8),(3,99),(NULL,NULL)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }

    let sql = "SELECT l.join_code AS code, SUM(DISTINCT row_no) FILTER (WHERE row_no > 10) AS total
               FROM compat_l l GROUP BY code
               HAVING EXISTS (SELECT 1 / 0 FROM exists_targets r
                   WHERE r.total = SUM(DISTINCT l.row_no) AND r.match_code = l.join_code)
               ORDER BY code";
    let result = runtime.execute_query(sql).expect("correlated aggregate");
    let [first, second] = result.result.records.as_slice() else {
        panic!("expected only the two matching groups");
    };
    assert_eq!(first.get("code"), Some(&Value::Integer(7)));
    assert_eq!(second.get("code"), Some(&Value::Integer(8)));
    assert_eq!(first.get("total"), Some(&Value::Null));
    assert_eq!(second.get("total"), Some(&Value::Null));

    let result = runtime
        .execute_query_with_params(
            "SELECT join_code AS code FROM compat_l l GROUP BY join_code
             HAVING EXISTS (SELECT 1 FROM exists_targets r
                 WHERE r.match_code = l.join_code AND r.total = $1)",
            &[Value::Integer(2)],
        )
        .expect("prepared inner predicate");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("code"),
        Some(&Value::Integer(8))
    );

    let result = runtime
        .execute_query(
            "SELECT COUNT(*) AS total FROM compat_l
             HAVING EXISTS (SELECT 1 FROM exists_targets r
                 WHERE r.total = SUM(DISTINCT compat_l.join_code) - 10)",
        )
        .expect("single implicit group without GROUP BY");
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(4))
    );

    let result = runtime
        .execute_query(
            "SELECT l.join_code AS code FROM compat_l l GROUP BY l.join_code
             HAVING EXISTS (SELECT 1 FROM exists_targets r WHERE r.match_code = l.join_code OFFSET 1)
                AND NOT EXISTS (SELECT 1 FROM exists_targets r WHERE r.match_code = l.join_code LIMIT 0)",
        )
        .expect("pagination and qualified group key");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("code"),
        Some(&Value::Integer(7))
    );
}

#[test]
fn having_exists_rejects_inner_aggregates_and_ungrouped_columns() {
    let runtime = runtime_with_rows();
    let rows = runtime
        .execute_query("SELECT row_no FROM compat_l WHERE EXISTS (SELECT 1 FROM compat_r)")
        .expect("an uncorrelated WHERE EXISTS admits each outer row");
    assert_eq!(rows.result.records.len(), 4);
    for (predicate, message) in [
        (
            "SUM(DISTINCT l.row_no + r.r_no) = r.r_no",
            "aggregate functions are not allowed in WHERE",
        ),
        (
            "SUM(r.r_no) > 0",
            "aggregate functions are not allowed in WHERE",
        ),
        ("l.row_no = r.r_no", "subquery uses ungrouped column row_no"),
    ] {
        let sql = format!(
            "SELECT COUNT(*) FROM compat_l l GROUP BY join_code
             HAVING EXISTS (SELECT 1 FROM compat_r r WHERE {predicate})"
        );
        let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn having_exists_checks_inner_row_policies_and_cache_dependencies() {
    let runtime = runtime_with_rows();
    runtime
        .execute_query("SET CONFIG runtime.result_cache.enabled = true")
        .unwrap();
    runtime
        .execute_query("CREATE POLICY visible ON compat_r FOR SELECT USING (r_no = 30)")
        .unwrap();
    runtime
        .execute_query("ALTER TABLE compat_r ENABLE ROW LEVEL SECURITY")
        .unwrap();
    let sql = "SELECT l.join_code AS code FROM compat_l l GROUP BY l.join_code
               HAVING EXISTS (SELECT 1 FROM compat_r r WHERE r.join_code = l.join_code)";
    assert!(runtime
        .execute_query(sql)
        .unwrap()
        .result
        .records
        .is_empty());
    runtime
        .execute_query("INSERT INTO compat_r (r_no, join_code) VALUES (30,8)")
        .unwrap();
    let result = runtime.execute_query(sql).unwrap();
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("code"),
        Some(&Value::Integer(8))
    );
}

#[test]
fn text_cast_regex_filters_distinct_aggregate_inputs() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE regex_values (bucket INT, n INT, pattern TEXT)",
        "INSERT INTO regex_values (bucket, n, pattern) VALUES (1,123,'^123$'),(1,123,'never'),(1,9123,'123'),(1,8,'8'),(2,NULL,'.'),(2,42,'^9'),(3,-123,'^-')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime
        .execute_query("SELECT bucket, SUM(DISTINCT n) FILTER (WHERE n::text ~ '123') AS total, COUNT(*) FILTER (WHERE n::text ~ pattern) AS matched FROM regex_values GROUP BY bucket ORDER BY bucket")
        .expect("regex in independent aggregate filters");
    let [first, second, third] = result.result.records.as_slice() else {
        panic!("expected three groups");
    };
    assert_eq!(first.get("total"), Some(&Value::Integer(9246)));
    assert_eq!(first.get("matched"), Some(&Value::Integer(3)));
    assert_eq!(second.get("total"), Some(&Value::Null));
    assert_eq!(second.get("matched"), Some(&Value::Integer(0)));
    assert_eq!(third.get("total"), Some(&Value::Integer(-123)));
    assert_eq!(third.get("matched"), Some(&Value::Integer(1)));

    let result = runtime
        .execute_query(
            "SELECT COUNT(*) AS matched FROM regex_values WHERE n::text ~ '^12' AND bucket = 1",
        )
        .expect("regex in a WHERE predicate");
    assert_eq!(
        result.result.records[0].get("matched"),
        Some(&Value::Integer(2))
    );

    let result = runtime
        .execute_query("SELECT 'Alpha' ~ '(?i)^a' AS matched")
        .expect("quoted regex flags remain in SQL mode");
    assert_eq!(
        result.result.records[0].get("matched"),
        Some(&Value::Boolean(true))
    );

    let error = runtime
        .execute_query("SELECT COUNT(*) FILTER (WHERE n::text ~ '[') FROM regex_values")
        .expect_err("malformed regex must fail");
    assert!(
        error.to_string().contains("invalid regular expression"),
        "{error}"
    );
}

#[test]
fn text_cast_regex_in_a_join_filter_uses_qualified_columns() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT SUM(DISTINCT r.r_no) FILTER (WHERE r.r_no::text ~ '^1') AS total FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code")
        .expect("regex filter on a joined aggregate");
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(10))
    );
}

#[test]
fn sum_distinct_filters_before_deduplication_and_sums_exactly() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE distinct_values (bucket INT, n BIGINT, divisor INT, keep BOOLEAN)",
        "INSERT INTO distinct_values (bucket, n, divisor, keep) VALUES (1,9007199254740993,2,TRUE),(1,9007199254740993,2,TRUE),(1,9007199254740994,1,TRUE),(1,NULL,NULL,TRUE),(1,100,0,FALSE),(2,1,0,NULL)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime
        .execute_query("SELECT bucket, SUM(DISTINCT n) FILTER (WHERE keep) AS exact, SUM(DISTINCT n) FILTER (WHERE NOT keep) AS rejected, SUM(DISTINCT 6 / divisor + 1) FILTER (WHERE keep) AS quotients FROM distinct_values GROUP BY bucket ORDER BY bucket")
        .expect("sum separate sets of admitted values");
    let [first, second] = result.result.records.as_slice() else {
        panic!("expected two groups");
    };
    assert_eq!(
        first.get("exact"),
        Some(&Value::Integer(18_014_398_509_481_987))
    );
    assert_eq!(first.get("rejected"), Some(&Value::Integer(100)));
    assert_eq!(first.get("quotients"), Some(&Value::Integer(11)));
    assert_eq!(second.get("exact"), Some(&Value::Null));
    assert_eq!(second.get("quotients"), Some(&Value::Null));

    let result = runtime
        .execute_query("SELECT bucket, SUM(DISTINCT divisor) FILTER (WHERE keep) AS total FROM distinct_values GROUP BY bucket HAVING SUM(DISTINCT divisor) FILTER (WHERE keep) > 0 ORDER BY SUM(DISTINCT n) FILTER (WHERE keep)")
        .expect("use filtered sums in HAVING and ORDER BY");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn array_agg_applies_order_and_distinct_per_projection() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE agg_entries (id INT PRIMARY KEY, entry TEXT, sort_rank INT)",
        "INSERT INTO agg_entries (id, entry, sort_rank) VALUES (1,'z',NULL),(2,'a',2),(3,'z',2),(4,NULL,1),(5,NULL,3)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime
        .execute_query(
            "SELECT array_agg(entry ORDER BY sort_rank DESC NULLS LAST, id DESC) AS ordered,
                array_agg(DISTINCT entry ORDER BY entry ASC NULLS FIRST) AS distinct_entries,
                cardinality(array_agg(DISTINCT entry)) AS entry_count,
                'missing' = ANY(array_agg(DISTINCT entry)) AS missing
         FROM agg_entries",
        )
        .expect("evaluate each aggregate independently");
    let row = &result.result.records[0];
    assert_eq!(
        row.get("ordered"),
        Some(&Value::Array(vec![
            Value::Null,
            Value::text("z"),
            Value::text("a"),
            Value::Null,
            Value::text("z")
        ]))
    );
    assert_eq!(
        row.get("distinct_entries"),
        Some(&Value::Array(vec![
            Value::Null,
            Value::text("a"),
            Value::text("z")
        ]))
    );
    assert_eq!(row.get("entry_count"), Some(&Value::Integer(3)));
    assert_eq!(row.get("missing"), Some(&Value::Null));

    let empty = runtime.execute_query(
        "SELECT cardinality(array_agg(DISTINCT entry)) AS entries FROM agg_entries WHERE id < 0"
    ).expect("compute a scalar on the empty aggregate group");
    assert_eq!(empty.result.records[0].get("entries"), Some(&Value::Null));
}

#[test]
fn sum_distinct_over_a_join_counts_repeated_values_once() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT SUM(DISTINCT r.r_no) FILTER (WHERE l.row_no > 0) AS unique_right, SUM(r.r_no) AS all_right, SUM(DISTINCT l.row_no) AS unique_left FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code")
        .expect("aggregate distinct join values");
    let record = &result.result.records[0];
    assert_eq!(record.get("unique_right"), Some(&Value::Integer(30)));
    assert_eq!(record.get("all_right"), Some(&Value::Integer(60)));
    assert_eq!(record.get("unique_left"), Some(&Value::Integer(5)));
}

#[test]
fn aggregate_filters_skip_rows_before_argument_evaluation() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE filtered_rows (bucket INT, divisor INT, keep BOOLEAN)",
        "INSERT INTO filtered_rows (bucket, divisor, keep) VALUES (1,2,TRUE),(1,0,FALSE),(1,NULL,TRUE),(2,0,NULL)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime
        .execute_query("SELECT bucket, COUNT(*) AS total, COUNT(*) FILTER (WHERE keep) AS kept, COUNT(divisor) FILTER (WHERE keep) AS non_null, SUM(6 / divisor) FILTER (WHERE keep) AS quotient, SUM(divisor) FILTER (WHERE NOT keep) AS rejected_sum, ARRAY_AGG(divisor) FILTER (WHERE keep AND divisor IS NULL) AS null_items FROM filtered_rows GROUP BY bucket ORDER BY bucket")
        .expect("apply independent aggregate filters");
    let [first, second] = result.result.records.as_slice() else {
        panic!("expected both groups");
    };
    assert_eq!(first.get("total"), Some(&Value::Integer(3)));
    assert_eq!(first.get("kept"), Some(&Value::Integer(2)));
    assert_eq!(first.get("non_null"), Some(&Value::Integer(1)));
    assert_eq!(first.get("quotient"), Some(&Value::Integer(3)));
    assert_eq!(first.get("rejected_sum"), Some(&Value::Integer(0)));
    assert_eq!(
        first.get("null_items"),
        Some(&Value::Array(vec![Value::Null]))
    );
    assert_eq!(second.get("total"), Some(&Value::Integer(1)));
    assert_eq!(second.get("kept"), Some(&Value::Integer(0)));
    assert_eq!(second.get("quotient"), Some(&Value::Null));
    assert_eq!(second.get("null_items"), Some(&Value::Null));

    let result = runtime
        .execute_query("SELECT bucket, COUNT(*) AS total FROM filtered_rows GROUP BY bucket HAVING COUNT(*) FILTER (WHERE keep) > 0 ORDER BY SUM(divisor) FILTER (WHERE keep)")
        .expect("use filtered aggregates in HAVING and ORDER BY");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("bucket"),
        Some(&Value::Integer(1))
    );

    let result = runtime
        .execute_query("SELECT COUNT(DISTINCT divisor) FILTER (WHERE keep) AS total FROM filtered_rows WHERE FALSE")
        .expect("return count zero for empty input");
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(0))
    );
}

#[test]
fn join_aggregate_filters_use_both_sides_and_preserve_null_extended_rows() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE r.r_no IS NULL) AS unmatched, COUNT(r.r_no) FILTER (WHERE l.row_no > 1) AS non_null, SUM(l.row_no + r.r_no) FILTER (WHERE r.r_no = 10) AS total_low, AVG(r.r_no) FILTER (WHERE l.row_no = 1) AS average FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code")
        .expect("aggregate filtered outer join");
    let record = &result.result.records[0];
    assert_eq!(record.get("total"), Some(&Value::Integer(6)));
    assert_eq!(record.get("unmatched"), Some(&Value::Integer(2)));
    assert_eq!(record.get("non_null"), Some(&Value::Integer(2)));
    assert_eq!(record.get("total_low"), Some(&Value::Integer(25)));
    assert_eq!(
        record.get("average"),
        Some(&Value::DecimalText("15.0000000000000000".into()))
    );

    let result = runtime
        .execute_query("SELECT l.row_no AS id, COUNT(*) AS total FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY l.row_no HAVING SUM(r.r_no) FILTER (WHERE r.r_no > 15) > 0 ORDER BY id")
        .expect("use a hidden filtered aggregate on an outer join");
    let [first, second] = result.result.records.as_slice() else {
        panic!("expected two groups");
    };
    assert_eq!(first.get("id"), Some(&Value::Integer(1)));
    assert_eq!(second.get("id"), Some(&Value::Integer(4)));
}

#[test]
fn count_star_aggregates_filtered_join_rows_before_pagination() {
    let runtime = runtime_with_rows();
    for (suffix, expected) in [
        ("", Some(4)),
        (" WHERE l.row_no < 0", Some(0)),
        (" LIMIT 1", Some(4)),
        (" LIMIT 0", None),
        (" OFFSET 1", None),
    ] {
        let result = runtime
            .execute_query(&format!(
                "SELECT COUNT(*) AS total FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code{suffix}"
            ))
            .expect("count join");
        assert_eq!(
            result.result.records.len(),
            usize::from(expected.is_some()),
            "{suffix}"
        );
        if let Some(expected) = expected {
            assert_eq!(
                result.result.records[0].get("total"),
                Some(&Value::Integer(expected))
            );
        }
    }
}

#[test]
fn sum_and_avg_aggregate_join_matches_before_pagination() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT SUM(l.row_no) AS total, AVG(r.r_no) AS average, COUNT(*) AS pairs FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code WHERE l.row_no > 1 LIMIT 1")
        .expect("aggregate joined rows");
    assert_eq!(result.result.records.len(), 1);
    let record = &result.result.records[0];
    assert_eq!(record.get("total"), Some(&Value::Integer(8)));
    assert_eq!(
        record.get("average"),
        Some(&Value::DecimalText("15.0000000000000000".into()))
    );
    assert_eq!(record.get("pairs"), Some(&Value::Integer(2)));
    for predicate in ["l.row_no < 0", "l.row_no = 2"] {
        let result = runtime
            .execute_query(&format!(
                "SELECT SUM(r.r_no) AS total, AVG(r.r_no) AS average FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code WHERE {predicate}"
            ))
            .expect("aggregate join with no non-null inputs");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].get("total"), Some(&Value::Null));
        assert_eq!(result.result.records[0].get("average"), Some(&Value::Null));
    }
}

#[test]
fn outer_join_aggregates_keep_same_named_columns_on_their_own_side() {
    let runtime = runtime_with_rows();
    for sql in [
        "CREATE TABLE compat_amt_l (id INT, amount INT)",
        "INSERT INTO compat_amt_l (id, amount) VALUES (1,8),(2,17),(3,4)",
        "CREATE TABLE compat_amt_r (id INT, amount INT)",
        "INSERT INTO compat_amt_r (id, amount) VALUES (1,3),(1,6),(2,NULL),(4,31)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime
        .execute_query("SELECT SUM(l.amount) AS lhs, SUM(r.amount) AS rhs, AVG(r.amount) AS average FROM compat_amt_l l FULL OUTER JOIN compat_amt_r r ON l.id = r.id")
        .expect("aggregate each side of the full outer join");
    assert_eq!(result.result.records.len(), 1);
    let record = &result.result.records[0];
    assert_eq!(record.get("lhs"), Some(&Value::Integer(37)));
    assert_eq!(record.get("rhs"), Some(&Value::Integer(40)));
    assert_eq!(
        record.get("average"),
        Some(&Value::DecimalText("13.3333333333333333".into()))
    );
    let result = runtime
        .execute_query("SELECT SUM(l.amount) AS lhs FROM compat_amt_l l LEFT JOIN compat_amt_r r ON l.id = r.id WHERE r.amount IS NULL")
        .expect("filter null-extended and explicitly null inputs");
    assert_eq!(
        result.result.records[0].get("lhs"),
        Some(&Value::Integer(21))
    );
    let result = runtime
        .execute_query("SELECT SUM(l.amount + r.amount) AS total FROM compat_amt_l l LEFT JOIN compat_amt_r r ON l.id = r.id")
        .expect("arithmetic uses the input scope and preserves NULL");
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(25))
    );
}

#[test]
fn aggregate_join_arguments_evaluate_arithmetic_before_accumulating() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT SUM(l.row_no + r.r_no) AS total, AVG(r.r_no - l.row_no) AS average, SUM(5 / 2) AS integer_division, SUM(5.0 / 2) AS float_division FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code")
        .expect("numeric expressions over both inputs");
    let record = &result.result.records[0];
    assert_eq!(record.get("total"), Some(&Value::Integer(70)));
    assert_eq!(
        record.get("average"),
        Some(&Value::DecimalText("12.5000000000000000".into()))
    );
    assert_eq!(record.get("integer_division"), Some(&Value::Integer(8)));
    assert_eq!(record.get("float_division"), Some(&Value::Float(10.0)));
}

#[test]
fn integer_division_preserves_precision_in_aggregates_and_updates() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE quotients (n BIGINT, d INTEGER)",
        "INSERT INTO quotients (n, d) VALUES (9007199254740995,2),(5,2),(NULL,2)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime
        .execute_query("SELECT SUM(n / d) AS total FROM quotients")
        .expect("aggregate the quotients");
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(4_503_599_627_370_499))
    );
    runtime
        .execute_query("UPDATE quotients SET n = n / d WHERE n / d = 4503599627370497")
        .expect("update the matching row");
    let result = runtime
        .execute_query("SELECT n FROM quotients WHERE n > 100")
        .expect("read the updated quotient");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("n"),
        Some(&Value::BigInt(4_503_599_627_370_497))
    );
}

#[test]
fn aggregates_accept_arithmetic_and_casts() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE readings (id INTEGER, kind TEXT, n INTEGER, wide BIGINT, label TEXT)",
        "INSERT INTO readings (id, kind, n, wide, label) VALUES (1,'a',10,9007199254740993,'5'), (2,'a',NULL,NULL,'x'), (3,'b',30,2,'7')",
        "CREATE DOCUMENT events",
        r#"INSERT INTO events DOCUMENT VALUES ({"n":1}), ({"n":5}), ({"other":2})"#,
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let values = |sql: &str| {
        let result = runtime.execute_query(sql).expect(sql);
        result
            .result
            .records
            .iter()
            .map(|record| record.get("x").cloned().unwrap_or(Value::Null))
            .collect::<Vec<_>>()
    };
    for (expression, expected) in [
        ("SUM(n + 1)", Value::Integer(42)),
        ("SUM(n - 1)", Value::Integer(38)),
        ("SUM(n * 2)", Value::Integer(80)),
        ("SUM(n % 7)", Value::Integer(5)),
        ("MIN(-n)", Value::Integer(-30)),
        ("MAX(ABS(-n) + 1)", Value::Integer(31)),
        ("COUNT(n + 1)", Value::Integer(2)),
        ("COUNT(DISTINCT n * 0)", Value::Integer(1)),
        ("SUM(COALESCE(n + 1, 0))", Value::Integer(42)),
        ("SUM(n + 1) FILTER (WHERE kind = 'b')", Value::Integer(31)),
        ("SUM(n * wide / wide)", Value::Integer(40)),
        ("COUNT(DISTINCT n % 7)", Value::Integer(2)),
        ("SUM(wide + 0)", Value::Integer(9_007_199_254_740_995)),
        ("MAX(CAST(label AS INTEGER))", Value::Integer(7)),
        ("COUNT(CAST(label AS INTEGER))", Value::Integer(2)),
        ("COUNT(CAST(n AS TEXT))", Value::Integer(2)),
    ] {
        assert_eq!(
            values(&format!("SELECT {expression} AS x FROM readings")),
            [expected],
            "{expression}"
        );
    }
    assert_eq!(
        values("SELECT kind, SUM(n + 1) AS x FROM readings GROUP BY kind ORDER BY kind"),
        [Value::Integer(11), Value::Integer(31)]
    );
    assert_eq!(
        values("SELECT kind AS x FROM readings GROUP BY kind HAVING SUM(n + 1) > 15"),
        [Value::text("b")]
    );
    assert_eq!(
        values("SELECT SUM(n + 1) OVER (PARTITION BY kind) AS x FROM readings ORDER BY id"),
        [Value::Integer(11), Value::Integer(11), Value::Integer(31)]
    );
    assert_eq!(
        values("SELECT SUM(n + 1) AS x FROM events"),
        [Value::Integer(8)]
    );
    assert_eq!(
        values("SELECT wide + 0 AS x FROM readings WHERE id = 1"),
        [Value::Integer(9_007_199_254_740_993)]
    );
}

#[test]
fn groups_accept_expressions_in_having_and_order_by() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE orders (id INTEGER, n INTEGER, note TEXT, price FLOAT, qty INTEGER)",
        "INSERT INTO orders (id, n, note, price, qty) VALUES (1,1,'b',1.5,2), (2,2,'A',2.0,3), (3,3,'a',4.0,1), (4,5,'C',0.5,4), (5,NULL,NULL,NULL,NULL)",
        "CREATE DOCUMENT events",
        r#"INSERT INTO events DOCUMENT VALUES ({"n":1,"note":"b"}), ({"n":2,"note":"A"}), ({"n":3,"note":"a"}), ({"other":2})"#,
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let groups = |sql: &str| {
        let result = runtime.execute_query(sql).expect(sql);
        result
            .result
            .records
            .iter()
            .map(|record| {
                let text = |name: &str| match record.get(name) {
                    None | Some(Value::Null) => "NULL".to_string(),
                    Some(value) => value.plain_text(),
                };
                format!("{}:{}", text("x"), text("c"))
            })
            .collect::<Vec<_>>()
    };
    for (sql, expected) in [
        ("SELECT n % 2 AS x, COUNT(*) AS c FROM orders GROUP BY n % 2 ORDER BY n % 2", vec!["0:1", "1:3", "NULL:1"]),
        ("SELECT n % 2 AS x, COUNT(*) AS c FROM orders GROUP BY x ORDER BY x", vec!["0:1", "1:3", "NULL:1"]),
        ("SELECT n % 2 AS x, SUM(price * qty) AS c FROM orders WHERE n > 0 GROUP BY n % 2 ORDER BY n % 2 DESC", vec!["1:9", "0:6"]),
        ("SELECT n % 2 AS x, COUNT(*) AS c FROM orders GROUP BY n % 2 HAVING n % 2 = 1", vec!["1:3"]),
        ("SELECT n % 2 AS x, COUNT(*) AS c FROM orders GROUP BY n % 2 HAVING COUNT(*) > 1", vec!["1:3"]),
        ("SELECT n + 1 AS x, COUNT(*) AS c FROM orders WHERE n < 3 GROUP BY n + 1 ORDER BY (n + 1) * 2 DESC", vec!["3:1", "2:1"]),
        ("SELECT UPPER(note) AS x, COUNT(*) AS c FROM orders GROUP BY UPPER(note) ORDER BY UPPER(note)", vec!["A:2", "B:1", "C:1", "NULL:1"]),
        ("SELECT UPPER(note) AS x, COUNT(*) AS c FROM orders WHERE n > 0 GROUP BY UPPER(note) ORDER BY UPPER(note) DESC", vec!["C:1", "B:1", "A:2"]),
        ("SELECT UPPER(note) AS x, COUNT(*) AS c FROM orders WHERE n > 0 GROUP BY UPPER(note) ORDER BY COUNT(*) DESC, UPPER(note) DESC LIMIT 2", vec!["A:2", "C:1"]),
        ("SELECT UPPER(note) AS x, COUNT(*) AS c FROM orders GROUP BY UPPER(note) HAVING UPPER(note) = 'A'", vec!["A:2"]),
        ("SELECT CAST(n AS TEXT) AS x, COUNT(*) AS c FROM orders WHERE n < 3 GROUP BY CAST(n AS TEXT) ORDER BY x", vec!["1:1", "2:1"]),
        ("SELECT n % 2 AS x, COUNT(*) AS c FROM events GROUP BY n % 2 ORDER BY n % 2", vec!["0:1", "1:2", "NULL:1"]),
        ("SELECT UPPER(note) AS x, COUNT(*) AS c FROM events WHERE n > 0 GROUP BY UPPER(note) ORDER BY UPPER(note) DESC", vec!["B:1", "A:2"]),
    ] {
        assert_eq!(groups(sql), expected, "{sql}");
    }
}

#[test]
fn sum_join_integers_preserves_values_beyond_float_and_signed_integer_ranges() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT AVG(9007199254740993) AS large_avg, SUM(9007199254740993) AS total, SUM(9223372036854775807) AS wide, SUM(9007199254740993 + 0) AS integer_total, SUM(9007199254740993 + 0.0) AS float_total FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code")
        .expect("integer SUM remains exact even when sharing an AVG input");
    let record = &result.result.records[0];
    assert_eq!(
        record.get("large_avg"),
        Some(&Value::DecimalText("9007199254740993.0000".into()))
    );
    assert_eq!(
        record.get("total"),
        Some(&Value::Integer(36_028_797_018_963_972))
    );
    assert_eq!(
        record.get("wide"),
        Some(&Value::DecimalText("36893488147419103228".into()))
    );
    assert_eq!(
        record.get("integer_total"),
        Some(&Value::Integer(36_028_797_018_963_972))
    );
    assert_eq!(
        record.get("float_total"),
        Some(&Value::Float(36_028_797_018_963_968.0))
    );
}

#[test]
fn group_by_join_aggregates_orders_and_paginates_groups() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket, SUM(l.row_no + r.r_no) AS total, AVG(l.row_no) AS average, COUNT(*) AS pairs FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code WHERE l.row_no > 0 GROUP BY r_no ORDER BY total DESC, 1 DESC LIMIT 1 OFFSET 1")
        .expect("grouping, then ordering and pagination");
    assert_eq!(result.result.records.len(), 1);
    let record = &result.result.records[0];
    assert_eq!(record.get("bucket"), Some(&Value::Integer(10)));
    assert_eq!(record.get("total"), Some(&Value::Integer(25)));
    assert_eq!(
        record.get("average"),
        Some(&Value::DecimalText("2.5000000000000000".into()))
    );
    assert_eq!(record.get("pairs"), Some(&Value::Integer(2)));
    assert!(runtime
        .execute_query("SELECT l.row_no, COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no")
        .expect_err("invalid ungrouped projection")
        .to_string()
        .contains("must appear in GROUP BY"));
}

#[test]
fn having_on_join_filters_with_hidden_aggregates_before_pagination() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING SUM(l.row_no + r.r_no) > 25 AND COUNT(*) = 2 ORDER BY bucket LIMIT 1")
        .expect("HAVING uses aggregates outside SELECT");
    assert_eq!(result.result.columns, vec!["bucket"]);
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("bucket"),
        Some(&Value::Integer(20))
    );
    assert_eq!(result.result.records[0].column_names().len(), 1);

    let result = runtime
        .execute_query("SELECT r.r_no AS bucket FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING SUM(r.r_no) >= 20 ORDER BY bucket NULLS FIRST LIMIT 1 OFFSET 1")
        .expect("exclude unknown HAVING before OFFSET");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("bucket"),
        Some(&Value::Integer(20))
    );
}

#[test]
fn avg_join_integers_keeps_fractional_precision_after_cancellation() {
    let runtime = runtime_with_rows();
    runtime
        .execute_query("CREATE TABLE compat_avg (row_no INT, amount BIGINT)")
        .expect("table");
    runtime.execute_query("INSERT INTO compat_avg (row_no, amount) VALUES (1,9007199254740993),(1,-9007199254740992),(1,0),(1,NULL)").expect("amounts");
    let result = runtime
        .execute_query("SELECT AVG(a.amount) AS average, AVG(-a.amount) AS negative, AVG(l.row_no + 0.5) AS float_avg FROM compat_avg a JOIN compat_l l ON l.row_no = a.row_no")
        .expect("average exact inputs before rounding");
    let record = &result.result.records[0];
    assert_eq!(
        record.get("average"),
        Some(&Value::DecimalText("0.33333333333333333333".into()))
    );
    assert_eq!(
        record.get("negative"),
        Some(&Value::DecimalText("-0.33333333333333333333".into()))
    );
    assert_eq!(record.get("float_avg"), Some(&Value::Float(1.5)));
}

#[test]
fn avg_join_integers_remains_numeric_in_having_and_order_by() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket, AVG(l.row_no + r.r_no) AS average FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING AVG(l.row_no + r.r_no) BETWEEN 12.49 AND 22.51 AND AVG(9007199254740993) > 9007199254740992 ORDER BY average DESC")
        .expect("decimal averages compare numerically");
    let records = &result.result.records;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].get("bucket"), Some(&Value::Integer(20)));
    assert_eq!(records[1].get("bucket"), Some(&Value::Integer(10)));
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING AVG(l.row_no + r.r_no) + 1.0 > 20.0")
        .expect("AVG values still work with arithmetic in HAVING");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("bucket"),
        Some(&Value::Integer(20))
    );
}

#[test]
fn having_on_join_checks_group_columns_nulls_and_wide_integer_sums() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT COUNT(*) AS pairs FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING r_no IS NULL AND SUM(r.r_no) IS NULL")
        .expect("HAVING can inspect a hidden group key and NULL aggregate");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("pairs"),
        Some(&Value::Integer(2))
    );
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING SUM(9223372036854775807) > 9223372036854775807")
        .expect("HAVING preserves exact comparison of sums above i64");
    assert_eq!(result.result.records.len(), 2);

    let error = runtime
        .execute_query("SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING l.row_no > 1")
        .expect_err("HAVING must reject ungrouped input columns");
    assert!(error.to_string().contains("must appear in GROUP BY"));
}

#[test]
fn group_by_outer_join_combines_null_keys_and_omits_empty_groups() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT COUNT(*) AS pairs FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no, l.join_code ORDER BY r.r_no DESC NULLS FIRST, l.join_code DESC NULLS LAST")
        .expect("sort by unprojected keys, including NULL");
    let actual: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| row.get("pairs").cloned())
        .collect();
    assert_eq!(
        actual,
        vec![
            Some(Value::Integer(1)),
            Some(Value::Integer(1)),
            Some(Value::Integer(2)),
            Some(Value::Integer(2)),
        ]
    );
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket, COUNT(*) AS pairs FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no ORDER BY bucket DESC NULLS FIRST")
        .expect("all missing right keys form a single NULL group");
    let records = &result.result.records;
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].get("bucket"), Some(&Value::Null));
    assert_eq!(records[0].get("pairs"), Some(&Value::Integer(2)));
    assert_eq!(records[1].get("bucket"), Some(&Value::Integer(20)));
    assert_eq!(records[2].get("bucket"), Some(&Value::Integer(10)));
    let result = runtime
        .execute_query("SELECT r.r_no AS bucket FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code WHERE l.row_no < 0 GROUP BY r.r_no")
        .expect("empty grouped input");
    assert!(result.result.records.is_empty());
    runtime
        .execute_query("SET CONFIG stream.executor.max_materialized_rows = 1")
        .expect("set group limit");
    let error = runtime
        .execute_query("SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no")
        .expect_err("second group exceeds the materialization limit");
    assert!(matches!(
        error,
        RedDBError::MaterializationLimitExceeded {
            executor: "aggregation",
            limit: 1,
            current: 2,
        }
    ));
}

#[test]
fn group_by_join_authorizes_unprojected_group_columns() {
    use reddb_server::auth::{
        policies::Policy, store::PrincipalRef, AuthConfig, AuthStore, Role, UserId,
    };
    use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use std::sync::Arc;

    let runtime = runtime_with_rows();
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("reader", "p", Role::Write)
        .expect("reader");
    let policy = Policy::from_json_str(r#"{
        "id":"join-group-columns","version":1,"statements":[
            {"effect":"allow","actions":["select"],"resources":["database:*","table:compat_l","table:compat_r"]},
            {"effect":"deny","actions":["select"],"resources":["column:compat_r.r_no"]}
        ]
    }"#).expect("policy");
    store.put_policy(policy).expect("store policy");
    store
        .attach_policy(
            PrincipalRef::User(UserId::platform("reader")),
            "join-group-columns",
        )
        .expect("attach policy");
    runtime.set_auth_store(store);

    set_current_auth_identity("reader".to_string(), Role::Write);
    let allowed = runtime.execute_query("SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY l.row_no");
    let denied = runtime.execute_query("SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no");
    let denied_having = runtime.execute_query("SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY l.row_no HAVING SUM(r.r_no) > 0");
    let denied_filter = runtime.execute_query("SELECT SUM(l.row_no) FILTER (WHERE r.r_no > 0) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code");
    let denied_table_filter =
        runtime.execute_query("SELECT SUM(join_code) FILTER (WHERE r_no > 0) FROM compat_r");
    let denied_distinct = runtime.execute_query("SELECT SUM(DISTINCT r.r_no + 1) FILTER (WHERE FALSE) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code");
    let denied_table_distinct =
        runtime.execute_query("SELECT SUM(DISTINCT r_no + 1) FILTER (WHERE FALSE) FROM compat_r");
    let denied_exists_inner = runtime.execute_query(
        "SELECT COUNT(*) FROM compat_l l GROUP BY join_code
         HAVING EXISTS (SELECT 1 FROM compat_r r WHERE r.r_no = l.join_code)",
    );
    let denied_exists_outer = runtime.execute_query(
        "SELECT COUNT(*) FROM compat_r r GROUP BY join_code
         HAVING EXISTS (SELECT 1 FROM compat_l l WHERE SUM(r.r_no) = l.join_code)",
    );
    clear_current_auth_identity();

    assert_eq!(allowed.expect("allowed grouping").result.records.len(), 2);
    let error = denied.expect_err("protected grouping column").to_string();
    assert!(error.contains("column `r_no` of `compat_r`"), "{error}");
    for denied in [
        denied_filter,
        denied_table_filter,
        denied_distinct,
        denied_table_distinct,
        denied_exists_inner,
        denied_exists_outer,
    ] {
        let error = denied
            .expect_err("protected aggregate filter column")
            .to_string();
        assert!(error.contains("column `r_no` of `compat_r`"), "{error}");
    }
    let error = denied_having
        .expect_err("protected aggregate argument in HAVING")
        .to_string();
    assert!(error.contains("column `r_no` of `compat_r`"), "{error}");
}

#[test]
fn join_order_uses_select_aliases_before_pagination() {
    let runtime = runtime_with_rows();
    for order in ["left_id DESC, right_id DESC", "1 DESC, 2 DESC"] {
        let result = runtime
            .execute_query(&format!(
                "SELECT l.row_no AS left_id, r.r_no AS right_id FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code ORDER BY {order} LIMIT 2"
            ))
            .expect("ordered join");
        let records = &result.result.records;
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].get("left_id"), Some(&Value::Integer(4)));
        assert_eq!(records[0].get("right_id"), Some(&Value::Integer(20)));
        assert_eq!(records[1].get("left_id"), Some(&Value::Integer(4)));
        assert_eq!(records[1].get("right_id"), Some(&Value::Integer(10)));
    }
}

#[test]
fn distinct_order_by_ordinal_respects_projection_and_limit() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT DISTINCT join_code AS code FROM compat_l ORDER BY 1 LIMIT 2")
        .expect("ordered distinct");
    let records = &result.result.records;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].get("code"), Some(&Value::Integer(7)));
    assert_eq!(records[1].get("code"), Some(&Value::Integer(8)));
    let result = runtime
        .execute_query(
            "SELECT DISTINCT join_code AS code FROM compat_l ORDER BY 1 LIMIT 1 OFFSET 1",
        )
        .expect("offset excludes distinct rows");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("code"),
        Some(&Value::Integer(8))
    );
    for position in [-1, 0, 2] {
        let error = runtime
            .execute_query(&format!(
                "SELECT DISTINCT join_code FROM compat_l ORDER BY {position}"
            ))
            .expect_err("position outside the SELECT list");
        assert!(error.to_string().contains("is not in the select list"));
    }
}

#[test]
fn unknown_sql_projection_function_fails_even_without_input_rows() {
    let runtime = runtime_with_rows();
    for sql in [
        "SELECT compat_unregistered_90321(row_no) AS result FROM compat_l WHERE row_no = 1",
        "SELECT compat_unregistered_90321(row_no) AS result FROM compat_l WHERE row_no < 0",
        "SELECT compat_unregistered_90321(1) AS result",
        "SELECT COALESCE(compat_unregistered_90321(row_no), 0) FROM compat_l",
        "SELECT compat_unregistered_90321(l.row_no) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql);
        assert!(error.to_string().contains("compat_unregistered_90321"));
    }
    let result = runtime
        .execute_query("SELECT LOWER(NULL) AS result FROM compat_l LIMIT 1")
        .expect("known function may return NULL");
    assert_eq!(result.result.records[0].get("result"), Some(&Value::Null));
    let result = runtime
        .execute_query("SELECT ROW_NUMBER() OVER (ORDER BY row_no) AS result FROM compat_l")
        .expect("window projections use their own evaluator");
    assert_eq!(result.result.records.len(), 4);
}

#[test]
fn correlated_delete_checks_inner_read_and_outer_delete_policies() {
    let runtime = runtime_with_rows();
    for sql in [
        "CREATE POLICY read_r ON compat_r FOR SELECT USING (r_no = 30)",
        "ALTER TABLE compat_r ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY delete_l ON compat_l FOR DELETE USING (row_no = 1)",
        "CREATE POLICY read_l ON compat_l FOR SELECT USING (row_no > 0)",
        "ALTER TABLE compat_l ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let result = runtime.execute_query("DELETE FROM compat_l WHERE NOT EXISTS (SELECT 1 FROM compat_r WHERE compat_r.join_code = compat_l.join_code)").expect("delete permitted orphan");
    assert_eq!(result.affected_rows, 1);
    let survivors = runtime
        .execute_query("SELECT row_no FROM compat_l ORDER BY row_no")
        .expect("read survivors");
    let ids: Vec<_> = survivors
        .result
        .records
        .iter()
        .map(|row| row.get("row_no").cloned())
        .collect();
    assert_eq!(ids, [2, 3, 4].map(|id| Some(Value::Integer(id))));
}

/// `acct` has ids 1 to 4 and one NULL; `row_no` names each row.
fn runtime_for_where_subqueries() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE acct (row_no INT, id INT, plan TEXT, hits INT)",
        "INSERT INTO acct (row_no, id, plan, hits) VALUES
            (1,1,'x',0),(2,2,'x',0),(3,3,'y',0),(4,4,'y',0),(5,NULL,'x',0)",
        "CREATE TABLE paid (a_id INT)",
        "INSERT INTO paid (a_id) VALUES (1),(3)",
        "CREATE TABLE paid_null (a_id INT)",
        "INSERT INTO paid_null (a_id) VALUES (1),(NULL)",
        "CREATE TABLE late (a_id INT)",
        "INSERT INTO late (a_id) VALUES (4)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

fn integers(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<i64> {
    let mut values: Vec<_> = runtime
        .execute_query(sql)
        .expect(sql)
        .result
        .records
        .iter()
        .map(|row| match row.get(column) {
            Some(Value::Integer(value) | Value::BigInt(value)) => *value,
            other => panic!("{sql}: expected an integer {column}, found {other:?}"),
        })
        .collect();
    values.sort_unstable();
    values
}

#[test]
fn select_update_and_delete_pick_the_same_rows_for_a_where_subquery() {
    // NOTHING stands for a subquery without rows.
    const CASES: &[(&str, &[i64])] = &[
        ("id IN (SELECT a_id FROM paid)", &[1, 3]),
        ("id NOT IN (SELECT a_id FROM paid)", &[2, 4]),
        ("NOT (id IN (SELECT a_id FROM paid))", &[2, 4]),
        ("id IN NOTHING", &[]),
        ("id IN (SELECT a_id FROM paid_null)", &[1]),
        ("id NOT IN (SELECT a_id FROM paid_null)", &[]),
        ("NOT (id IN (SELECT a_id FROM paid_null))", &[]),
        ("id = (SELECT MAX(a_id) FROM paid)", &[3]),
        ("id <> (SELECT MAX(a_id) FROM paid)", &[1, 2, 4]),
        ("id > (SELECT MIN(a_id) FROM paid)", &[2, 3, 4]),
        ("id = NOTHING", &[]),
        ("id <> NOTHING", &[]),
        ("NOT (id = NOTHING)", &[]),
        ("id + 0 <> NOTHING", &[]),
        ("NOTHING IS NULL AND id < 3", &[1, 2]),
        ("id BETWEEN (SELECT MIN(a_id) FROM paid) AND 2", &[1, 2]),
        (
            "NOT (id BETWEEN (SELECT MIN(a_id) FROM paid) AND 2)",
            &[3, 4],
        ),
        ("id BETWEEN NOTHING AND 2", &[]),
        (
            "id IN (SELECT a_id FROM paid UNION SELECT a_id FROM late)",
            &[1, 3, 4],
        ),
        ("id = 2 OR id IN (SELECT a_id FROM paid)", &[1, 2, 3]),
        ("plan = 'x' AND id NOT IN (SELECT a_id FROM paid)", &[2]),
        (
            "id NOT IN (SELECT a_id FROM paid) AND id NOT IN (SELECT a_id FROM late)",
            &[2],
        ),
        (
            "CASE WHEN id > (SELECT MAX(a_id) FROM paid) THEN TRUE ELSE FALSE END = TRUE",
            &[4],
        ),
    ];
    for (predicate, expected) in CASES {
        let predicate = predicate.replace("NOTHING", "(SELECT a_id FROM paid WHERE a_id > 50)");
        let expected = *expected;
        let runtime = runtime_for_where_subqueries();
        let selected = integers(
            &runtime,
            &format!("SELECT row_no FROM acct WHERE {predicate}"),
            "row_no",
        );
        assert_eq!(selected, expected, "SELECT WHERE {predicate}");

        let sql = format!("UPDATE acct SET hits = 1 WHERE {predicate}");
        let updated = runtime.execute_query(&sql).expect(&sql);
        assert_eq!(updated.affected_rows, expected.len() as u64, "{sql}");
        let changed = integers(&runtime, "SELECT row_no FROM acct WHERE hits = 1", "row_no");
        assert_eq!(changed, expected, "{sql}");

        let sql = format!("DELETE FROM acct WHERE {predicate}");
        let deleted = runtime.execute_query(&sql).expect(&sql);
        assert_eq!(deleted.affected_rows, expected.len() as u64, "{sql}");
        let left = integers(&runtime, "SELECT row_no FROM acct", "row_no");
        let kept: Vec<_> = (1..=5).filter(|row| !expected.contains(row)).collect();
        assert_eq!(left, kept, "{sql}");
    }
}

#[test]
fn update_runs_a_where_subquery_in_every_form_of_the_statement() {
    let runtime = runtime_for_where_subqueries();
    let changed = |runtime: &RedDBRuntime, hits: i64| {
        integers(
            runtime,
            &format!("SELECT row_no FROM acct WHERE hits = {hits}"),
            "row_no",
        )
    };

    let returned = runtime
        .execute_query(
            "UPDATE acct SET hits = 1 WHERE id IN (SELECT a_id FROM paid) RETURNING row_no",
        )
        .expect("update returning");
    assert_eq!(returned.result.records.len(), 2);
    assert_eq!(changed(&runtime, 1), [1, 3]);

    runtime
        .execute_query(
            "UPDATE acct SET hits = 2 WHERE id NOT IN (SELECT a_id FROM paid) ORDER BY row_no LIMIT 1",
        )
        .expect("ordered update");
    assert_eq!(changed(&runtime, 2), [2]);

    runtime
        .execute_query_with_params(
            "UPDATE acct SET hits = $1 WHERE id IN (SELECT a_id FROM paid WHERE a_id > $2)",
            &[Value::Integer(3), Value::Integer(2)],
        )
        .expect("update with parameters");
    assert_eq!(changed(&runtime, 3), [3]);

    // The subquery reads the table before this statement changes it.
    runtime
        .execute_query("UPDATE acct SET id = id + 1 WHERE id = (SELECT MAX(id) FROM acct)")
        .expect("update that reads its own table");
    assert_eq!(
        integers(&runtime, "SELECT id FROM acct WHERE id IS NOT NULL", "id"),
        [1, 2, 3, 5]
    );

    for sql in [
        "BEGIN",
        "UPDATE acct SET hits = 4 WHERE id NOT IN (SELECT a_id FROM paid)",
        "COMMIT",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    assert_eq!(changed(&runtime, 4), [2, 4]);

    for sql in [
        "CREATE DOCUMENT notes",
        r#"INSERT INTO notes DOCUMENT VALUES ({"n": 1, "state": "old"})"#,
        r#"INSERT INTO notes DOCUMENT VALUES ({"n": 2, "state": "old"})"#,
        "UPDATE notes SET state = 'new' WHERE n NOT IN (SELECT a_id FROM paid)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    assert_eq!(
        integers(&runtime, "SELECT n FROM notes WHERE state = 'new'", "n"),
        [2]
    );
}

/// `'007'` used to become 7 in a select list, and `2.0` became 2 (B-460), so an
/// UPDATE and an upsert chose the wrong rows.
#[test]
fn update_chooses_rows_with_the_exact_constants_of_a_subquery() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    for sql in [
        "CREATE TABLE src (id INT, n INT, code TEXT)",
        "INSERT INTO src (id, n, code) VALUES (1, 5, '007')",
        "CREATE TABLE goal (row_no INT, code TEXT, price FLOAT, hits INT)",
        "CREATE UNIQUE INDEX goal_row ON goal (row_no)",
        "INSERT INTO goal (row_no, code, price, hits) VALUES (1, '007', 2.5, 0), (2, '7', 2.0, 0), (3, 'abc', 7.5, 0)",
    ] {
        run(sql);
    }
    // The rows that the last statement changed.
    let changed = || {
        let rows = integers(
            &runtime,
            "SELECT row_no FROM goal WHERE hits <> 0 ORDER BY row_no",
            "row_no",
        );
        run("UPDATE goal SET hits = 0");
        rows
    };

    for (predicate, expected) in [
        ("@code IN (SELECT '007' FROM src)", &[1i64][..]),
        ("@code NOT IN (SELECT '007' FROM src)", &[2, 3]),
        ("NOT (@code = (SELECT '007' FROM src))", &[2, 3]),
        ("@code = (SELECT COALESCE(code, '') FROM src)", &[1]),
        (
            "@code <> (SELECT CASE WHEN id = 1 THEN '007' ELSE 'x' END FROM src)",
            &[2, 3],
        ),
        (
            "@code IN (SELECT code FROM src UNION SELECT '007' FROM src)",
            &[1],
        ),
        (
            "@code IN (SELECT x FROM (SELECT '007' AS x FROM src) q)",
            &[1],
        ),
        (
            "@row_no IN (SELECT id FROM src WHERE code IN (SELECT '007' FROM src))",
            &[1],
        ),
        ("@price > (SELECT n / 2.0 FROM src)", &[3]),
        ("@price > (SELECT AVG(n / 2.0) FROM src)", &[3]),
        (
            "@price > (SELECT x / 2 FROM (SELECT n * 1.0 AS x FROM src) q)",
            &[3],
        ),
        ("@price / (SELECT n * 1.0 FROM src) > 0", &[1, 2, 3]),
        ("@price > (SELECT n / -2.0 FROM src)", &[1, 2, 3]),
        ("@code IN (SELECT CAST('007' AS TEXT) FROM src)", &[1]),
        (
            "@code IN (SELECT '007' FROM src JOIN goal g ON g.row_no = src.id)",
            &[1],
        ),
        (
            "@row_no IN (SELECT id FROM src WHERE n > (SELECT AVG(n / 2.0) FROM src))",
            &[1],
        ),
        (
            "@code NOT IN (SELECT (SELECT code FROM src WHERE id = 1) FROM src)",
            &[2, 3],
        ),
        (
            "@row_no IN (SELECT COUNT(*) FROM src GROUP BY ROLLUP (n / 2.0))",
            &[1],
        ),
        (
            "@row_no IN (SELECT COUNT(*) FROM src GROUP BY CUBE (n / 2.0))",
            &[1],
        ),
        (
            "@row_no IN (SELECT COUNT(*) FROM src GROUP BY GROUPING SETS ((n / 2.0), ()))",
            &[1],
        ),
        (
            "@row_no IN (SELECT id FROM src GROUP BY id HAVING AVG(n / 2.0) < 2.2)",
            &[],
        ),
        (
            "@row_no IN (SELECT id FROM src GROUP BY id ORDER BY SUM(n / 2.0) LIMIT 1)",
            &[1],
        ),
        ("@code IN (SELECT TRIM('007 ') FROM src)", &[1]),
        ("@price > (SELECT n / CAST(2 AS FLOAT) FROM src)", &[3]),
        ("@code IN (SELECT 'abc' FROM src)", &[3]),
    ] {
        run(&format!(
            "UPDATE goal SET hits = 1 WHERE {}",
            predicate.replace('@', "")
        ));
        assert_eq!(changed(), expected, "UPDATE {predicate}");

        for row in 1..=3 {
            run(&format!(
                "INSERT INTO goal (row_no, hits) VALUES ({row}, 9) ON CONFLICT (row_no) DO UPDATE SET hits = 1 WHERE {}",
                predicate.replace('@', "goal.")
            ));
        }
        assert_eq!(changed(), expected, "ON CONFLICT {predicate}");
    }

    // The same statement again, with another value each time.
    for (sql, value, expected) in [
        (
            "@code IN (SELECT $1 FROM src)",
            Value::text("007"),
            &[1][..],
        ),
        ("@code IN (SELECT $1 FROM src)", Value::text("abc"), &[3]),
        ("@code IN (SELECT $1 FROM src)", Value::text("007"), &[1]),
        ("@price > (SELECT n / $1 FROM src)", Value::Float(2.0), &[3]),
        (
            "@price > (SELECT n / $1 FROM src)",
            Value::Float(4.0),
            &[1, 2, 3],
        ),
        ("@price > (SELECT n / $1 FROM src)", Value::Float(2.0), &[3]),
    ] {
        let sql = format!("UPDATE goal SET hits = 1 WHERE {}", sql.replace('@', ""));
        runtime
            .execute_query_with_params(&sql, std::slice::from_ref(&value))
            .expect(&sql);
        assert_eq!(changed(), expected, "{sql} {value:?}");
    }
}

/// What a select list, GROUP BY, HAVING and ORDER BY make of a constant is what
/// they make of the same value in a column (B-460).
#[test]
fn a_constant_keeps_its_type_wherever_a_select_list_uses_it() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql).result;
    for sql in [
        "CREATE TABLE t (id INT, n INT, seven TEXT, blank TEXT, two FLOAT)",
        "INSERT INTO t (id, n, seven, blank, two) VALUES (1, 1, '007', '', 2.0), (2, 2, '007', '', 2.0), (3, 5, '007', '', 2.0)",
        "CREATE TABLE copied (id INT, code TEXT)",
    ] {
        run(sql);
    }
    let values = |sql: &str| -> Vec<Value> {
        let rows = run(sql).records;
        rows.iter()
            .map(|row| {
                row.get("x")
                    .cloned()
                    .unwrap_or_else(|| panic!("no x: {sql}"))
            })
            .collect()
    };
    for (template, constants) in [
        (
            "SELECT # AS x FROM t ORDER BY id",
            &["seven", "blank", "two"][..],
        ),
        (
            "SELECT COALESCE(NULL, #) AS x FROM t",
            &["seven", "blank", "two"],
        ),
        (
            "SELECT CASE WHEN id = 1 THEN # END AS x FROM t ORDER BY id",
            &["seven", "blank", "two"],
        ),
        ("SELECT MAX(#) AS x FROM t", &["seven", "blank", "two"]),
        ("SELECT DISTINCT # AS x FROM t", &["seven", "blank", "two"]),
        (
            "WITH q AS (SELECT # AS x FROM t) SELECT x FROM q",
            &["seven", "blank", "two"],
        ),
        (
            "SELECT # AS x FROM t WHERE id = 1 UNION SELECT # AS x FROM t",
            &["seven", "blank", "two"],
        ),
        (
            "SELECT (SELECT # FROM t WHERE id = 1) AS x FROM t",
            &["seven", "blank", "two"],
        ),
        (
            "SELECT # AS x FROM t a JOIN t b ON a.id = b.id",
            &["seven", "blank", "two"],
        ),
        ("SELECT n / # AS x FROM t ORDER BY id", &["two"]),
        ("SELECT # / n AS x FROM t ORDER BY id", &["two"]),
        ("SELECT SUM(n / #) AS x FROM t", &["two"]),
        ("SELECT AVG(n / #) AS x FROM t", &["two"]),
        (
            "SELECT n / # AS x, COUNT(*) FROM t GROUP BY n / # ORDER BY x",
            &["two"],
        ),
        (
            "SELECT n AS x FROM t GROUP BY n HAVING AVG(n / #) > 0.9 ORDER BY x",
            &["two"],
        ),
        ("SELECT n AS x FROM t ORDER BY ABS(n / # - 0.9)", &["two"]),
    ] {
        for constant in constants {
            let (text, side) = match *constant {
                "seven" => ("'007'", "seven"),
                "blank" => ("''", "blank"),
                _ => ("2.0", "two"),
            };
            let column = if template.contains("JOIN") {
                format!("a.{side}")
            } else {
                side.to_string()
            };
            assert_eq!(
                values(&template.replace('#', text)),
                values(&template.replace('#', &column)),
                "{template} with {text}"
            );
        }
    }

    // A column without a name keeps the one it had.
    for (sql, name) in [
        ("SELECT '007' FROM t", "LIT:007"),
        ("SELECT '' FROM t", "LIT:"),
        ("SELECT 2.0 FROM t", "LIT:2"),
        ("SELECT n / 2.0 FROM t", "n / 2"),
        (
            "SELECT COALESCE(seven, '007') FROM t",
            "COALESCE(seven, 007)",
        ),
    ] {
        assert_eq!(run(sql).columns, [name], "{sql}");
    }

    // A constant without a name in a JOIN was NULL.
    run("INSERT INTO copied (id, code) SELECT a.id, '007' FROM t a JOIN t b ON a.id = b.id");
    run("INSERT INTO copied (id, code) SELECT id, '007' FROM t");
    let codes: Vec<_> = run("SELECT code FROM copied").records;
    assert_eq!(codes.len(), 6);
    for row in &codes {
        assert_eq!(row.get("code"), Some(&Value::text("007")));
    }
}

/// The sort ignores a window function, so LIMIT picks the wrong row (B-464).
#[test]
fn update_refuses_a_where_subquery_that_sorts_by_a_window_function() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    for sql in [
        "CREATE TABLE g (id INT, n INT)",
        "INSERT INTO g (id, n) VALUES (1, 10), (2, 20), (3, 30)",
        "CREATE TABLE goal (row_no INT, hits INT)",
        "CREATE UNIQUE INDEX goal_row ON goal (row_no)",
        "INSERT INTO goal (row_no, hits) VALUES (1, 0), (2, 0), (3, 0)",
    ] {
        run(sql);
    }
    let changed = || {
        integers(
            &runtime,
            "SELECT row_no FROM goal WHERE hits <> 0",
            "row_no",
        )
    };
    let statements = |select: &str| {
        [
            format!("UPDATE goal SET hits = 1 WHERE row_no IN ({select})"),
            format!("INSERT INTO goal (row_no, hits) VALUES (3, 9) ON CONFLICT (row_no) DO UPDATE SET hits = 1 WHERE goal.row_no IN ({select})"),
        ]
    };
    for select in [
        "SELECT id FROM g ORDER BY SUM(n) OVER (PARTITION BY id) DESC LIMIT 1",
        "SELECT id FROM g ORDER BY ROW_NUMBER() OVER (ORDER BY n DESC)",
        "SELECT id FROM g ORDER BY 0 - SUM(n) OVER (PARTITION BY id) LIMIT 1",
        "SELECT a.id FROM g a JOIN g b ON a.id = b.id ORDER BY SUM(a.n) OVER (PARTITION BY a.id) DESC LIMIT 1",
        "SELECT q.id FROM (SELECT id FROM g ORDER BY SUM(n) OVER (PARTITION BY id) DESC LIMIT 1) q",
    ] {
        for sql in statements(select) {
            let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
            assert!(error.contains("window function in the ORDER BY"), "{sql}: {error}");
            assert_eq!(changed(), [0i64; 0], "{sql}");
        }
    }
    let ranked = "(SELECT id, ROW_NUMBER() OVER (ORDER BY n DESC) AS r FROM g) s";
    for select in [
        format!("SELECT id FROM {ranked} ORDER BY r LIMIT 1"),
        format!("SELECT id FROM {ranked} WHERE r = 1"),
        "SELECT id FROM g ORDER BY n DESC LIMIT 1".to_string(),
    ] {
        for sql in statements(&select) {
            run(&sql);
            assert_eq!(changed(), [3], "{sql}");
            run("UPDATE goal SET hits = 0");
        }
    }
}

/// The sort takes `deep.n` for the column `n` of a table `deep`, so LIMIT picks
/// a wrong document.
#[test]
fn update_refuses_a_where_subquery_that_sorts_by_a_field_without_its_table() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    run("CREATE DOCUMENT docs");
    run("CREATE TABLE plain (id INT, m INT, deep JSON, n INT)");
    run("CREATE TABLE goal (row_no INT, hits INT)");
    run("CREATE UNIQUE INDEX goal_row ON goal (row_no)");
    // A field `n` outside `deep` has the opposite order.
    for (id, n, other) in [(1, 30, 10), (2, 10, 30), (3, 20, 20)] {
        let deep = format!(r#"{{"n": {n}, "a": {{"b": {n}}}}}"#);
        run(&format!(
            r#"INSERT INTO docs DOCUMENT VALUES ({{"id": {id}, "m": {n}, "deep": {deep}, "n": {other}}})"#
        ));
        run(&format!(
            "INSERT INTO plain (id, m, deep, n) VALUES ({id}, {n}, {deep}, {other})"
        ));
        run(&format!("INSERT INTO goal (row_no, hits) VALUES ({id}, 0)"));
    }
    let changed = || {
        integers(
            &runtime,
            "SELECT row_no FROM goal WHERE hits <> 0",
            "row_no",
        )
    };
    let statements = |select: &str| {
        [
            format!("UPDATE goal SET hits = 1 WHERE row_no IN ({select})"),
            format!("INSERT INTO goal (row_no, hits) VALUES (2, 9) ON CONFLICT (row_no) DO UPDATE SET hits = 1 WHERE goal.row_no IN ({select})"),
        ]
    };
    for source in ["docs", "plain"] {
        // What the error advises instead.
        for (select, advice) in [
            ("SELECT id FROM docs ORDER BY deep.n LIMIT 1", "docs.deep.n"),
            ("SELECT d.id FROM docs d ORDER BY deep.n LIMIT 1", "d.deep.n"),
            ("SELECT id FROM docs ORDER BY \"deep\".\"n\" LIMIT 1", "docs.deep.n"),
            ("SELECT id FROM docs ORDER BY m, deep.a.b DESC LIMIT 1", "docs.deep.a.b"),
            ("SELECT id FROM docs ORDER BY deep.n OFFSET 1", "docs.deep.n"),
            ("SELECT id FROM (SELECT id FROM docs ORDER BY deep.n LIMIT 1) s", "docs.deep.n"),
            ("SELECT id FROM (SELECT * FROM docs) s ORDER BY deep.n LIMIT 1", "s.deep.n"),
            ("SELECT id FROM docs WHERE id IN (SELECT id FROM docs ORDER BY deep.n LIMIT 1)", "docs.deep.n"),
            ("SELECT id FROM docs UNION SELECT id FROM (SELECT id FROM docs ORDER BY deep.n LIMIT 1) s", "docs.deep.n"),
            ("SELECT a.id FROM docs a JOIN docs b ON a.id = b.id ORDER BY deep.n LIMIT 1", "<table>.deep.n"),
            ("SELECT a.id FROM docs a JOIN docs b ON a.id = b.id ORDER BY body.deep.n LIMIT 1", "<table>.body.deep.n"),
        ] {
            let advice = format!("its table first: ORDER BY {}", advice.replace("docs", source));
            for sql in statements(&select.replace("docs", source)) {
                let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
                assert!(error.ends_with(&advice), "{sql}: {error}");
                assert_eq!(changed(), [0i64; 0], "{sql}");
            }
        }
        for select in [
            "SELECT id FROM docs ORDER BY docs.deep.n LIMIT 1",
            "SELECT id FROM docs ORDER BY docs.body.deep.n LIMIT 1",
            "SELECT d.id FROM docs d ORDER BY d.body.deep.n LIMIT 1",
            "SELECT id FROM docs ORDER BY docs.\"deep\".\"n\" LIMIT 1",
            "SELECT id FROM \"docs\" ORDER BY \"docs\".deep.n LIMIT 1",
            "SELECT id FROM docs ORDER BY DOCS.m LIMIT 1",
            "SELECT d.id FROM docs d ORDER BY d.m LIMIT 1",
            "SELECT d.id FROM docs d ORDER BY d.deep.a.b LIMIT 1",
            "SELECT id FROM docs ORDER BY body.deep.n LIMIT 1",
            "SELECT id FROM docs ORDER BY deep.n + 0 LIMIT 1",
            "SELECT id FROM docs ORDER BY m LIMIT 1",
            "SELECT s.id FROM (SELECT id, deep.n AS r FROM docs) s ORDER BY s.r LIMIT 1",
            "SELECT id FROM (SELECT id, deep.n AS r FROM docs) s ORDER BY r LIMIT 1",
            "SELECT x.id FROM (SELECT id, m AS r FROM docs ORDER BY r LIMIT 1) x",
            "SELECT a.id FROM docs a JOIN docs b ON a.id = b.id ORDER BY a.deep.n LIMIT 1",
            "SELECT a.id FROM docs a JOIN docs b ON a.id = b.id ORDER BY b.body.deep.n LIMIT 1",
            "SELECT id FROM docs WHERE deep.n = 10 ORDER BY deep.n",
        ] {
            for sql in statements(
                &select
                    .replace("docs", source)
                    .replace("DOCS", &source.to_uppercase()),
            ) {
                run(&sql);
                assert_eq!(changed(), [2], "{sql}");
                run("UPDATE goal SET hits = 0");
            }
        }
        let limited = format!("UPDATE goal SET hits = 1 WHERE row_no IN (SELECT id FROM {source} ORDER BY deep.n LIMIT $1)");
        let error = runtime.execute_query_with_params(&limited, &[Value::Integer(1)]);
        let error = error.expect_err(&limited).to_string();
        assert!(
            error.contains(&format!("ORDER BY {source}.deep.n")),
            "{error}"
        );
        assert_eq!(changed(), [0i64; 0]);
        // A table of the write is known, and SELECT and DELETE stay as they are.
        let outer = format!("UPDATE goal SET hits = 1 WHERE row_no IN (SELECT id FROM {source} ORDER BY goal.row_no LIMIT 1)");
        let error = runtime.execute_query(&outer).expect_err(&outer).to_string();
        assert!(error.contains("correlated"), "{error}");
        run(&format!("SELECT id FROM {source} ORDER BY deep.n LIMIT 1"));
        run(&format!(
            "CREATE VIEW v_{source} AS SELECT id, m FROM {source} ORDER BY deep.n LIMIT 1"
        ));
        run(&format!(
            "SELECT id FROM v_{source} ORDER BY v_{source}.m LIMIT 1"
        ));
        run(&format!("DELETE FROM goal WHERE row_no = 9 AND row_no IN (SELECT id FROM {source} ORDER BY deep.n LIMIT 1)"));
    }
}

#[test]
fn sorting_by_a_case_variant_of_the_source_keeps_the_key() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    runtime.execute_query("CREATE DOCUMENT docs").unwrap();
    runtime.execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"deep":{"n":30}}), ({"id":2,"deep":{"n":10}}), ({"id":3,"deep":{"n":20}})"#).unwrap();
    for (from, key) in [("docs", "DOCS.deep.n"), ("docs d", "D.deep.n")] {
        for (direction, expected) in [("ASC", 2), ("DESC", 1)] {
            let sql = format!("SELECT id FROM {from} ORDER BY {key} {direction} LIMIT 1");
            assert_eq!(integers(&runtime, &sql, "id"), [expected], "{sql}");
        }
    }
}

#[test]
fn joined_paths_keep_nulls_before_and_after_adding_a_projection() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    for sql in [
        "CREATE TABLE old_rows (id INT, n INT)",
        "INSERT INTO old_rows (id,n) VALUES (1,5)",
        "ALTER TABLE old_rows ADD COLUMN deep JSON",
        r#"INSERT INTO old_rows (id,n,deep) VALUES (2,7,{"n":30})"#,
        "CREATE TABLE links (ref INT)",
        "INSERT INTO links (ref) VALUES (1),(2),(3)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    for fields in ["i.ref AS id", "i.ref AS id, d.deep.n + 1 AS value"] {
        for (condition, expected) in [
            ("d.deep.n IS NULL", vec![1, 3]),
            ("d.deep.n <> 10", vec![2]),
            ("d.deep.n NOT IN (10,20)", vec![2]),
            ("i.ref = 3 AND d.deep.n <> 10", vec![]),
            ("i.ref = 3 AND d.deep.n <> i.ref + 0", vec![]),
            ("i.ref = 3 AND COALESCE(d.deep.n, 7) <> i.ref + 0", vec![3]),
        ] {
            let sql = format!("SELECT {fields} FROM links i LEFT JOIN old_rows d ON i.ref = d.id WHERE {condition}");
            assert_eq!(integers(&runtime, &sql, "id"), expected, "{sql}");
        }
    }
    let sql = "SELECT d.deep.n + 1 AS n FROM links i LEFT JOIN old_rows d ON i.ref = d.id WHERE i.ref = 1";
    let result = runtime.execute_query(sql).expect(sql);
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(result.result.records[0].get("n"), Some(&Value::Null));
}

#[test]
fn joined_expressions_read_nested_fields_from_the_qualified_side() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    for sql in [
        "CREATE DOCUMENT docs",
        "CREATE TABLE items (ref INT, deep JSON)",
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"deep":{"n":10},"n":5}), ({"id":2,"n":6})"#,
        r#"INSERT INTO items (ref, deep) VALUES (1, {"n":30}), (2, {"n":40}), (3, {"n":50})"#,
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    for select in ["i.ref AS id", "i.ref AS id, d.deep.n + 1 AS a"] {
        for sort in ["d.deep.n", "d.deep.n + 0"] {
            let sql = format!("SELECT {select} FROM items i JOIN docs d ON i.ref = d.id ORDER BY {sort} DESC NULLS LAST LIMIT 1");
            assert_eq!(integers(&runtime, &sql, "id"), [1], "{sql}");
        }
    }
    for from in [
        "docs d JOIN items i ON i.ref = d.id",
        "items i JOIN docs d ON i.ref = d.id",
        "items i LEFT JOIN docs d ON i.ref = d.id",
    ] {
        let sql = format!("SELECT d.deep.n + 1 AS a, i.deep.n + 1 AS b FROM {from} ORDER BY i.ref");
        let rows = runtime.execute_query(&sql).expect(&sql).result.records;
        assert_eq!(rows.len(), if from.contains("LEFT") { 3 } else { 2 });
        for (index, row) in rows.iter().enumerate() {
            let expected = if index == 0 {
                Value::Integer(11)
            } else {
                Value::Null
            };
            assert_eq!(row.get("a"), Some(&expected), "{sql}");
            assert_eq!(
                row.get("b"),
                Some(&Value::Integer(31 + 10 * index as i64)),
                "{sql}"
            );
        }
    }
}

/// For `deep.n` or `D.n` a JOIN finds no value, or takes the column `n`, so NOT
/// IN and IS NULL accept every row.
#[test]
fn update_refuses_a_join_in_a_subquery_that_misses_the_exact_table_of_a_field() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    run("CREATE DOCUMENT docs");
    run("CREATE TABLE plain (id INT, m INT, deep JSON, n INT)");
    run("CREATE TABLE s (ref INT, n INT, deep JSON)");
    run("CREATE TABLE goal (row_no INT, hits INT)");
    run("CREATE UNIQUE INDEX goal_row ON goal (row_no)");
    for (id, n) in [(1, 30), (2, 10), (3, 20)] {
        let deep = format!(r#"{{"n": {n}, "id": {id}}}"#);
        run(&format!(
            r#"INSERT INTO docs DOCUMENT VALUES ({{"id": {id}, "m": {n}, "deep": {deep}, "n": 5}})"#
        ));
        run(&format!(
            "INSERT INTO plain (id, m, deep, n) VALUES ({id}, {n}, {deep}, 5)"
        ));
        run(&format!(
            "INSERT INTO s (ref, n, deep) VALUES ({id}, {n}, {deep})"
        ));
        run(&format!("INSERT INTO goal (row_no, hits) VALUES ({id}, 0)"));
    }
    let changed = || {
        integers(
            &runtime,
            "SELECT row_no FROM goal WHERE hits <> 0",
            "row_no",
        )
    };
    let statements = |select: &str| {
        [
            format!("UPDATE goal SET hits = 1 WHERE row_no IN ({select})"),
            format!("INSERT INTO goal (row_no, hits) VALUES (2, 9) ON CONFLICT (row_no) DO UPDATE SET hits = 1 WHERE goal.row_no IN ({select})"),
        ]
    };
    let joined = "SELECT d.id FROM docs d JOIN s ON s.ref = d.id";
    for source in ["docs", "plain"] {
        // What the error advises instead.
        for (select, advice) in [
            (
                format!("{joined} WHERE deep.n NOT IN (30, 20)"),
                "<table>.deep.n",
            ),
            (
                format!("{joined} WHERE body.deep.n NOT IN (30, 20)"),
                "<table>.body.deep.n",
            ),
            (
                format!("{joined} WHERE s.ref = 1 AND deep.n IS NULL"),
                "<table>.deep.n",
            ),
            (format!("{joined} WHERE deep.n = s.n"), "<table>.deep.n"),
            (format!("{joined} WHERE ABS(deep.n) = 10"), "<table>.deep.n"),
            (format!("{joined} AND deep.n = 10"), "<table>.deep.n"),
            (
                format!("{joined} ORDER BY deep.n + 0 LIMIT 1"),
                "<table>.deep.n",
            ),
            (
                format!("SELECT x.id FROM ({joined} WHERE deep.n IS NULL) x"),
                "<table>.deep.n",
            ),
            (
                format!("SELECT id FROM s WHERE ref IN ({joined} WHERE deep.n IS NULL)"),
                "<table>.deep.n",
            ),
            (
                format!("{joined} JOIN goal g ON g.row_no = d.id WHERE deep.n IS NULL"),
                "<table>.deep.n",
            ),
            (
                "SELECT d.id FROM docs d JOIN s ON s.ref = deep.id".to_string(),
                "<table>.deep.id",
            ),
            (
                "SELECT d.id FROM docs d LEFT JOIN s ON s.ref = deep.id".to_string(),
                "<table>.deep.id",
            ),
            (
                "SELECT deep.id FROM docs d JOIN s ON s.ref = d.id".to_string(),
                "<table>.deep.id",
            ),
            (
                "SELECT ABS(deep.n) FROM docs d JOIN s ON s.ref = d.id".to_string(),
                "<table>.deep.n",
            ),
            (
                "SELECT COALESCE(deep.n, 0) FROM docs d JOIN s ON s.ref = d.id".to_string(),
                "<table>.deep.n",
            ),
            (
                "SELECT deep.n + 0 FROM docs d JOIN s ON s.ref = d.id".to_string(),
                "<table>.deep.n",
            ),
            // Another case than in FROM.
            (format!("{joined} WHERE D.m NOT IN (30, 20)"), "d.m"),
            (format!("{joined} WHERE D.deep.n IS NULL"), "d.deep.n"),
            (format!("{joined} WHERE S.n NOT IN (30, 20)"), "s.n"),
            (format!("{joined} ORDER BY D.m LIMIT 1"), "d.m"),
            (
                "SELECT D.id FROM docs d JOIN s ON s.ref = d.id".to_string(),
                "d.id",
            ),
            (
                "SELECT d.id FROM docs d JOIN s ON S.ref = d.id".to_string(),
                "s.ref",
            ),
        ] {
            for sql in statements(&select.replace("docs", source)) {
                let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
                // The names of an UPDATE have a check of their own before.
                let known = advice.split('.').next().unwrap_or_default();
                let own =
                    format!("upper and lower case count, and this statement calls it '{known}'");
                let advice = format!("in the same case as in FROM: {advice}");
                assert!(
                    error.ends_with(&advice) || error.ends_with(&own),
                    "{sql}: {error}"
                );
                assert_eq!(changed(), [0i64; 0], "{sql}");
            }
        }
        for select in [
            format!("{joined} WHERE d.deep.n NOT IN (30, 20)"),
            format!("{joined} WHERE d.body.deep.n NOT IN (30, 20)"),
            format!("{joined} WHERE s.deep.n = 10"),
            format!("{joined} WHERE m = 10"),
            format!("{joined} AND d.deep.n = 10"),
            format!("{joined} ORDER BY d.deep.n + 0 LIMIT 1"),
            "SELECT d.id FROM docs d JOIN s ON s.ref = d.id WHERE ABS(d.deep.n) = 10".to_string(),
            "SELECT ABS(d.id) FROM docs d JOIN s ON s.ref = d.id WHERE d.deep.n = 10".to_string(),
            "SELECT d.deep.n / 5 FROM docs d JOIN s ON s.ref = d.id WHERE s.n = 10".to_string(),
            format!("{joined} WHERE d.deep.n = s.n AND s.n = 10"),
            "SELECT d.id FROM s JOIN goal g ON g.row_no = s.ref JOIN docs d ON d.id = s.ref WHERE d.deep.n = 10".to_string(),
            "SELECT docs.id FROM docs JOIN s ON s.ref = docs.id WHERE docs.body.deep.n NOT IN (30, 20)".to_string(),
            "SELECT docs.id FROM docs JOIN s ON s.ref = docs.id ORDER BY docs.body.deep.n LIMIT 1".to_string(),
            "SELECT docs.id FROM docs JOIN s ON s.ref = docs.id WHERE docs.deep.n = 10".to_string(),
            "SELECT deep.id FROM docs deep JOIN s ON s.ref = deep.id WHERE deep.m = 10".to_string(),
            "SELECT d.id FROM (SELECT id, deep.n AS n FROM docs) d JOIN s ON s.ref = d.id WHERE d.n = 10".to_string(),
            "SELECT d.id FROM (SELECT id FROM docs WHERE deep.n = 10) d JOIN s ON s.ref = d.id".to_string(),
            "SELECT d.id FROM docs d CROSS JOIN s WHERE s.ref = d.id AND d.deep.n = 10".to_string(),
        ] {
            for sql in statements(&select.replace("docs", source)) {
                run(&sql);
                assert_eq!(changed(), [2], "{sql}");
                run("UPDATE goal SET hits = 0");
            }
        }
        // The table of the write is known inside EXISTS, and SELECT and DELETE
        // stay as they are.
        let exists = format!("UPDATE goal SET hits = 1 WHERE EXISTS (SELECT 1 FROM {source} d JOIN s ON s.ref = d.id WHERE d.id = goal.row_no AND d.deep.n = 10)");
        if let Err(error) = runtime.execute_query(&exists) {
            assert!(!error.to_string().contains("as in FROM"), "{error}");
        }
        run("UPDATE goal SET hits = 0");
        let unnamed = format!("{} WHERE deep.n = 10", joined.replace("docs", source));
        run(&unnamed);
        run(&format!("DELETE FROM goal WHERE row_no IN ({unnamed})"));
    }
}

/// A subquery reads the current rows, whatever its AS OF says.
#[test]
fn update_refuses_as_of_in_a_subquery() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    for sql in [
        "CREATE TABLE past (id INT)",
        "ALTER TABLE past SET VERSIONED = true",
        "INSERT INTO past (id) VALUES (1), (2)",
        "CREATE TABLE ids (id INT)",
        "INSERT INTO ids (id) VALUES (1), (2), (3)",
        "CREATE TABLE snapshot (tag INT, branch INT)",
        "INSERT INTO snapshot (tag, branch) VALUES (2, 7)",
        "CREATE TABLE goal (row_no INT, hits INT)",
        "CREATE UNIQUE INDEX goal_row ON goal (row_no)",
        "INSERT INTO goal (row_no, hits) VALUES (1, 0), (2, 0), (3, 0)",
    ] {
        run(sql);
    }
    let changed = || {
        integers(
            &runtime,
            "SELECT row_no FROM goal WHERE hits <> 0",
            "row_no",
        )
    };
    let refused = |sql: &str, reason: &str| {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains(reason), "{sql}: {error}");
        assert_eq!(changed(), [0i64; 0], "{sql}");
    };
    // ROW is the row number of the row that the statement would change.
    let statements = |predicate: &str| {
        [
            format!("UPDATE goal SET hits = 1 WHERE {}", predicate.replace("ROW", "row_no")),
            format!(
                "INSERT INTO goal (row_no, hits) VALUES (2, 9) ON CONFLICT (row_no) DO UPDATE SET hits = 1 WHERE {}",
                predicate.replace("ROW", "goal.row_no")
            ),
        ]
    };
    for anchor in [
        "TAG 'v1'",
        "BRANCH 'main'",
        "COMMIT 'abc123'",
        "SNAPSHOT 1",
        "TIMESTAMP 1710000000000",
    ] {
        let past = format!("past AS OF {anchor}");
        for predicate in [
            format!("ROW IN (SELECT id FROM {past})"),
            format!("ROW NOT IN (SELECT id FROM {past})"),
            format!("ROW = (SELECT id FROM {past} WHERE id = 2)"),
            format!("ROW IN (SELECT p.id FROM past AS p AS OF {anchor})"),
            format!("CASE WHEN ROW IN (SELECT id FROM {past}) THEN 1 ELSE 0 END = 1"),
            format!("ROW IN (SELECT q.id FROM (SELECT id FROM {past}) q)"),
            format!("ROW IN (SELECT id FROM ids WHERE id IN (SELECT id FROM {past}))"),
            format!("ROW IN (SELECT id FROM ids WHERE EXISTS (SELECT 1 FROM {past}))"),
            format!("ROW IN (SELECT id FROM ids WHERE NOT EXISTS (SELECT 1 FROM {past}))"),
            format!("ROW IN (SELECT id FROM ids GROUP BY id HAVING id IN (SELECT id FROM {past}))"),
            format!("ROW IN (SELECT id FROM ids UNION SELECT id FROM {past})"),
            format!("ROW IN (SELECT a.id FROM ids a JOIN ids b ON b.id = a.id AND b.id IN (SELECT id FROM {past}))"),
            format!("ROW IN (SELECT a.id FROM ids a JOIN ids b ON b.id = a.id WHERE a.id IN (SELECT id FROM {past}))"),
        ] {
            for sql in statements(&predicate) {
                refused(&sql, "AS OF works only in a SELECT");
            }
        }
        let value = format!("(SELECT id FROM {past} WHERE id = 2)");
        refused(
            &format!("UPDATE goal SET hits = {value} WHERE row_no = 2"),
            "AS OF works only in a SELECT",
        );
        refused(
            &format!("INSERT INTO goal (row_no, hits) VALUES (2, 9) ON CONFLICT (row_no) DO UPDATE SET hits = {value}"),
            "AS OF works only in a SELECT",
        );
    }
    // Without AS OF a subquery still works, also with names that look like one.
    for predicate in [
        "ROW IN (SELECT id FROM past WHERE id = 2)",
        "ROW = (SELECT id FROM past WHERE id = 2)",
        "ROW IN (2)",
        "ROW IN (SELECT tag FROM snapshot)",
        "ROW IN (SELECT branch.tag FROM snapshot AS branch WHERE branch.branch = 7)",
    ] {
        for sql in statements(predicate) {
            run(&sql);
            assert_eq!(changed(), [2], "{sql}");
            run("UPDATE goal SET hits = 0");
        }
    }
}

/// A SELECT over a view used only some of its own clauses (B-350). A LEFT JOIN
/// that looks for rows without a match then accepted every row.
#[test]
fn a_write_reads_a_view_in_a_where_subquery() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let run = |sql: &str| runtime.execute_query(sql).expect(sql);
    for sql in [
        "CREATE TABLE g (id INT, n INT)",
        "INSERT INTO g (id, n) VALUES (1, 10), (2, 20), (3, 30)",
        "CREATE TABLE goal (row_no INT, hits INT)",
        "CREATE UNIQUE INDEX goal_row ON goal (row_no)",
        "INSERT INTO goal (row_no, hits) VALUES (1, 0), (2, 0), (3, 0)",
        "CREATE VIEW big AS SELECT id FROM g WHERE n > 20",
        "CREATE VIEW big_again AS SELECT id FROM big",
        "CREATE MATERIALIZED VIEW big_rows AS SELECT id FROM g WHERE n > 20",
        "REFRESH MATERIALIZED VIEW big_rows",
    ] {
        run(sql);
    }
    let changed = || {
        integers(
            &runtime,
            "SELECT row_no FROM goal WHERE hits <> 0",
            "row_no",
        )
    };
    for (select, chosen) in [
        ("SELECT id FROM big", &[3i64][..]),
        ("SELECT COUNT(*) FROM big", &[1]),
        ("SELECT id FROM big_again", &[3]),
        (
            "SELECT x.id FROM g x LEFT JOIN big y ON y.id = x.id WHERE y.id IS NULL",
            &[1, 2],
        ),
        ("SELECT y.id FROM big y JOIN g x ON y.id = x.id", &[3]),
        ("SELECT q.id FROM (SELECT id FROM big) q", &[3]),
        ("SELECT id FROM g WHERE id IN (SELECT id FROM big)", &[3]),
        ("SELECT id FROM g UNION SELECT id FROM big", &[1, 2, 3]),
        ("SELECT id FROM big_rows", &[3]),
    ] {
        let sql = format!("UPDATE goal SET hits = 1 WHERE row_no IN ({select})");
        run(&sql);
        assert_eq!(changed(), chosen, "{sql}");
        run("UPDATE goal SET hits = 0");
        let sql = format!("INSERT INTO goal (row_no, hits) VALUES (3, 9) ON CONFLICT (row_no) DO UPDATE SET hits = 1 WHERE goal.row_no IN ({select})");
        run(&sql);
        let updated: &[i64] = if chosen.contains(&3) { &[3] } else { &[] };
        assert_eq!(changed(), updated, "{sql}");
        run("UPDATE goal SET hits = 0");
    }
    run("DELETE FROM goal WHERE row_no IN (SELECT id FROM big)");
    assert_eq!(
        integers(&runtime, "SELECT row_no FROM goal", "row_no"),
        [1, 2]
    );
}

#[test]
fn not_in_an_empty_subquery_fails_before_any_row_changes() {
    let runtime = runtime_for_where_subqueries();
    for statement in [
        "SELECT row_no FROM acct",
        "UPDATE acct SET hits = 1",
        "DELETE FROM acct",
    ] {
        let sql = format!("{statement} WHERE id NOT IN (SELECT a_id FROM paid WHERE a_id > 50)");
        let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
        assert!(error.contains("IN list is empty"), "{sql}: {error}");
        assert_eq!(
            integers(&runtime, "SELECT row_no FROM acct WHERE hits = 0", "row_no"),
            [1, 2, 3, 4, 5],
            "{sql}"
        );
    }
}

/// `FROM compat_l b` leaves the name `compat_l` to the statement around it.
#[test]
fn a_subquery_with_an_alias_for_the_table_of_the_outer_row() {
    let runtime = runtime_with_rows();
    let counts = "SELECT row_no, (SELECT COUNT(*) FROM compat_l b
                                  WHERE b.join_code = compat_l.join_code) AS n
                  FROM compat_l WHERE join_code IS NOT NULL ORDER BY row_no";
    assert_eq!(integers(&runtime, counts, "n"), [1, 2, 2]);
    let twice = "EXISTS (SELECT 1 FROM compat_l b
                         WHERE b.join_code = compat_l.join_code AND b.row_no < compat_l.row_no)";
    for (sql, expected) in [
        (
            format!("SELECT row_no FROM compat_l WHERE {twice}"),
            &[4][..],
        ),
        (
            format!("SELECT row_no FROM compat_l WHERE NOT {twice} ORDER BY row_no"),
            &[1, 2, 3],
        ),
    ] {
        assert_eq!(integers(&runtime, &sql, "row_no"), expected, "{sql}");
    }
    runtime
        .execute_query("CREATE UNIQUE INDEX compat_l_row ON compat_l (row_no)")
        .expect("index");
    for condition in [
        "(SELECT COUNT(*) FROM compat_l b WHERE b.join_code = compat_l.join_code) = 0",
        "row_no > (SELECT MIN(b.row_no) FROM compat_l b WHERE b.join_code = compat_l.join_code)",
    ] {
        for statement in [
            "SELECT * FROM compat_l",
            "UPDATE compat_l SET join_code = 1",
            "DELETE FROM compat_l",
            "INSERT INTO compat_l (row_no, join_code) VALUES (4, 9)
             ON CONFLICT (row_no) DO UPDATE SET join_code = 1",
        ] {
            let sql = format!("{statement} WHERE {condition}");
            let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
            assert!(error.contains("NOT_YET_SUPPORTED"), "{sql}: {error}");
        }
    }
    let rows = "SELECT row_no FROM compat_l
                WHERE join_code IS NOT NULL AND join_code <> 1 ORDER BY row_no";
    assert_eq!(integers(&runtime, rows, "row_no"), [1, 2, 4]);
    runtime
        .execute_query(&format!("DELETE FROM compat_l WHERE {twice}"))
        .expect("delete");
    let rows = "SELECT row_no FROM compat_l ORDER BY row_no";
    assert_eq!(integers(&runtime, rows, "row_no"), [1, 2, 3]);
}

#[test]
fn where_subqueries_refuse_columns_of_the_outer_row() {
    let runtime = runtime_for_where_subqueries();
    for statement in [
        "SELECT row_no FROM acct",
        "UPDATE acct SET hits = 1",
        "DELETE FROM acct",
    ] {
        for subquery in [
            "SELECT a_id FROM paid WHERE paid.a_id = acct.id",
            "SELECT b.id FROM acct b WHERE b.row_no = acct.row_no",
            "SELECT b.id FROM paid JOIN acct b ON b.id = paid.a_id WHERE b.row_no = acct.row_no",
            "SELECT p.a_id FROM paid p WHERE p.a_id IN (SELECT b.id FROM acct b WHERE b.id = acct.id)",
            "SELECT a_id FROM paid WHERE plan = 'x'",
            "SELECT a_id FROM paid WHERE plan IS NULL",
            "SELECT id FROM paid",
            "SELECT a_id AS plan FROM paid WHERE plan = 'x'",
            "SELECT a_id FROM late UNION SELECT a_id FROM paid WHERE plan IS NULL",
        ] {
            let sql = format!("{statement} WHERE id IN ({subquery})");
            let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
            assert!(
                error.contains("correlated subqueries are not supported"),
                "{sql}: {error}"
            );
        }
    }
    assert_eq!(
        integers(&runtime, "SELECT row_no FROM acct WHERE hits = 0", "row_no"),
        [1, 2, 3, 4, 5]
    );

    // A qualified name, an output column and a row field are not the outer row's.
    const ALLOWED: &[(&str, &[i64])] = &[
        ("SELECT a_id FROM paid WHERE paid.plan IS NULL", &[1, 3]),
        (
            "SELECT a_id AS hits FROM paid ORDER BY hits DESC LIMIT 1",
            &[3],
        ),
        ("SELECT a_id FROM paid WHERE created_at > 0", &[1, 3]),
        ("SELECT id FROM acct WHERE plan = 'y'", &[3, 4]),
        ("SELECT id FROM acct WHERE acct.plan = 'y'", &[3, 4]),
        ("SELECT b.id FROM acct b WHERE b.plan = 'y'", &[3, 4]),
    ];
    for (subquery, expected) in ALLOWED {
        let sql = format!("SELECT row_no FROM acct WHERE id IN ({subquery})");
        assert_eq!(integers(&runtime, &sql, "row_no"), *expected, "{sql}");
    }

    // Neither is a field that the inner rows have without declaring it.
    for sql in [
        "CREATE DOCUMENT notes",
        "ALTER TABLE notes ADD COLUMN email TEXT",
        r#"INSERT INTO notes DOCUMENT VALUES ({"n": 3, "plan": "x"})"#,
        r#"INSERT INTO notes DOCUMENT VALUES ({"n": 1, "plan": "z"})"#,
        "CREATE TABLE loose (n INT)",
        "ALTER TABLE loose SET FLEXIBLE = true",
        "INSERT INTO loose (n, plan) VALUES (3, 'x'), (1, 'z')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    for inner in ["notes", "loose"] {
        let sql =
            format!("SELECT row_no FROM acct WHERE id IN (SELECT n FROM {inner} WHERE plan = 'x')");
        assert_eq!(integers(&runtime, &sql, "row_no"), [3], "{sql}");
    }
}

#[test]
fn upsert_condition_runs_its_subquery() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE stock (id INT PRIMARY KEY, amount INT)",
        "INSERT INTO stock (id, amount) VALUES (1,10),(2,10),(3,10)",
        "CREATE TABLE frozen (s_id INT)",
        "INSERT INTO frozen (s_id) VALUES (1)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let amounts = || {
        runtime
            .execute_query("SELECT amount FROM stock ORDER BY id")
            .expect("read stock")
            .result
            .records
            .iter()
            .map(|row| row.get("amount").cloned())
            .collect::<Vec<_>>()
    };
    let expect = |values: &[i64]| -> Vec<_> {
        values
            .iter()
            .map(|value| Some(Value::Integer(*value)))
            .collect()
    };
    for (values, condition, expected) in [
        (
            "(1,11)",
            "stock.id NOT IN (SELECT s_id FROM frozen)",
            [10, 10, 10],
        ),
        (
            "(2,12)",
            "stock.id NOT IN (SELECT s_id FROM frozen)",
            [10, 12, 10],
        ),
        (
            "(1,13)",
            "stock.id IN (SELECT s_id FROM frozen)",
            [13, 12, 10],
        ),
        (
            "(1,14)",
            "EXCLUDED.id NOT IN (SELECT s_id FROM frozen)",
            [13, 12, 10],
        ),
        (
            "(3,15)",
            "EXCLUDED.id <> (SELECT MAX(s_id) FROM frozen)",
            [13, 12, 15],
        ),
    ] {
        let sql = format!(
            "INSERT INTO stock (id, amount) VALUES {values}
             ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount WHERE {condition}"
        );
        runtime.execute_query(&sql).expect(&sql);
        assert_eq!(amounts(), expect(&expected), "{sql}");
    }

    for condition in [
        "stock.id IN (SELECT s_id FROM frozen WHERE frozen.s_id = stock.id)",
        "stock.id IN (SELECT s_id FROM frozen WHERE frozen.s_id = EXCLUDED.id)",
        "stock.id NOT IN (SELECT s_id FROM frozen WHERE s_id > 50)",
    ] {
        let sql = format!(
            "INSERT INTO stock (id, amount) VALUES (1,99)
             ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount WHERE {condition}"
        );
        runtime.execute_query(&sql).expect_err(&sql);
        assert_eq!(amounts(), expect(&[13, 12, 15]), "{sql}");
    }
}

#[test]
fn where_subqueries_need_read_permission_on_the_inner_table() {
    use reddb_server::auth::{
        enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
        AuthStore, Role, UserId,
    };
    use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use std::sync::Arc;

    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE stock (id INT PRIMARY KEY, amount INT)",
        "INSERT INTO stock (id, amount) VALUES (1,10),(2,10)",
        "CREATE TABLE frozen (s_id INT)",
        "INSERT INTO frozen (s_id) VALUES (1)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, statements) in [
        (
            "stock_only",
            r#"{"effect":"allow","actions":["select","insert","update","delete"],"resources":["database:*","table:stock"]}"#,
        ),
        (
            "both_tables",
            r#"{"effect":"allow","actions":["select","insert","update","delete"],"resources":["database:*","table:stock"]},
               {"effect":"allow","actions":["select"],"resources":["table:frozen"]}"#,
        ),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    // Otherwise the role alone lets both users read every table.
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);

    let run = |user: &str, sql: &str| {
        set_current_auth_identity(user.to_string(), Role::Write);
        let result = runtime.execute_query(sql);
        clear_current_auth_identity();
        result
    };
    let read = "SELECT s_id FROM frozen";
    let statements = [
        format!(
            "INSERT INTO stock (id, amount) VALUES (1,0)
             ON CONFLICT (id) DO UPDATE SET amount = 0 WHERE stock.id IN ({read})"
        ),
        format!("SELECT id FROM stock WHERE id IN ({read})"),
        format!("UPDATE stock SET amount = 0 WHERE id IN ({read})"),
        format!("DELETE FROM stock WHERE id IN ({read})"),
    ];
    for sql in std::iter::once(read).chain(statements.iter().map(String::as_str)) {
        let error = run("stock_only", sql).expect_err(sql).to_string();
        assert!(error.contains("frozen"), "{sql}: {error}");
    }
    assert_eq!(
        integers(&runtime, "SELECT id FROM stock WHERE amount = 10", "id"),
        [1, 2]
    );

    for sql in std::iter::once(read).chain(statements.iter().map(String::as_str)) {
        run("both_tables", sql).expect(sql);
    }
    assert_eq!(integers(&runtime, "SELECT id FROM stock", "id"), [2]);
}
