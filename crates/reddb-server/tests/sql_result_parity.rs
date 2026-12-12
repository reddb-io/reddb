use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;

fn mem_runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn run_all(rt: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        rt.execute_query(sql).expect(sql);
    }
}

fn runtime_with_rows() -> RedDBRuntime {
    let runtime = mem_runtime();
    run_all(
        &runtime,
        &[
            "CREATE TABLE compat_l (row_no INT, join_code INT)",
            "INSERT INTO compat_l (row_no, join_code) VALUES (2,8),(1,7),(3,NULL),(4,7)",
            "CREATE TABLE compat_r (r_no INT, join_code INT)",
            "INSERT INTO compat_r (r_no, join_code) VALUES (10,7),(20,7),(30,9),(40,NULL)",
        ],
    );
    runtime
}

fn query(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn query_params(rt: &RedDBRuntime, sql: &str, params: &[Value]) -> RuntimeQueryResult {
    rt.execute_query_with_params(sql, params).expect(sql)
}

fn int(v: i64) -> Value {
    Value::Integer(v)
}

fn dec(s: &str) -> Value {
    Value::DecimalText(s.into())
}

fn assert_rows(res: &RuntimeQueryResult, expected: &[&[(&str, Value)]]) {
    assert_eq!(res.result.records.len(), expected.len(), "{}", res.query);
    for (row, fields) in res.result.records.iter().zip(expected) {
        for (col, val) in *fields {
            assert_eq!(row.get(col), Some(val), "col {col} in {}", res.query);
        }
    }
}

fn assert_row0(rt: &RedDBRuntime, sql: &str, fields: &[(&str, Value)]) {
    let res = query(rt, sql);
    for (col, val) in fields {
        assert_eq!(res.result.records[0].get(col), Some(val), "col {col}");
    }
}

fn assert_one_row(rt: &RedDBRuntime, sql: &str, fields: &[(&str, Value)]) {
    assert_rows(&query(rt, sql), &[fields]);
}

fn col_values(res: &RuntimeQueryResult, col: &str) -> Vec<Option<Value>> {
    res.result
        .records
        .iter()
        .map(|row| row.get(col).cloned())
        .collect()
}

fn assert_err_contains(rt: &RedDBRuntime, sql: &str, needle: &str) {
    let error = rt.execute_query(sql).expect_err(sql).to_string();
    assert!(error.contains(needle), "{error}");
}

#[test]
fn correlated_scalar_respects_row_policies_on_both_tables_and_refreshes_inner_writes() {
    let runtime = runtime_with_rows();
    run_all(
        &runtime,
        &[
            "SET CONFIG runtime.result_cache.enabled = true",
            "CREATE POLICY outer_visible ON compat_l FOR SELECT USING (row_no <= 2)",
            "ALTER TABLE compat_l ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY inner_visible ON compat_r FOR SELECT USING (r_no = 10)",
            "ALTER TABLE compat_r ENABLE ROW LEVEL SECURITY",
        ],
    );
    let sql = "SELECT l.row_no, (SELECT COUNT(*) FROM compat_r AS r
                                WHERE r.join_code = l.join_code) AS visible_count
               FROM compat_l AS l ORDER BY l.row_no";
    let check = |pairs: [(i64, i64); 2]| {
        let actual: Vec<_> = query(&runtime, sql)
            .result
            .records
            .iter()
            .map(|r| (r.get("row_no").cloned(), r.get("visible_count").cloned()))
            .collect();
        assert_eq!(actual, pairs.map(|(id, c)| (Some(int(id)), Some(int(c)))));
    };
    check([(1, 1), (2, 0)]);
    query(
        &runtime,
        "INSERT INTO compat_r (r_no, join_code) VALUES (10,8)",
    );
    check([(1, 1), (2, 1)]);
    query(&runtime, "DROP POLICY inner_visible ON compat_r");
    check([(1, 0), (2, 0)]);
}

#[test]
fn sql_identity_and_added_defaults_survive_reopen() {
    let directory = tempfile::tempdir().expect("database directory");
    let path = directory.path().join("schema_defaults.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
    let matching_ids = |runtime: &RedDBRuntime| {
        let mut ids: Vec<_> = query(runtime, "SELECT id FROM schema_defaults WHERE score = 7")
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
    run_all(
        &runtime,
        &[
            "CREATE TABLE schema_defaults (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, label TEXT)",
            "INSERT INTO schema_defaults (label) VALUES ('first')",
            "BEGIN",
            "INSERT INTO schema_defaults (label) VALUES ('discarded')",
            "ROLLBACK",
            "ALTER TABLE schema_defaults ADD COLUMN score INT DEFAULT 7",
            "INSERT INTO schema_defaults (label, score) VALUES ('null', NULL)",
        ],
    );
    assert_eq!(matching_ids(&runtime), vec![1]);
    query(
        &runtime,
        "CREATE INDEX schema_defaults_score_idx ON schema_defaults (score)",
    );
    assert_eq!(matching_ids(&runtime), vec![1]);
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);

    let runtime = open();
    assert_row0(
        &runtime,
        "INSERT INTO schema_defaults (label) VALUES ('later') RETURNING id",
        &[("id", int(4))],
    );
    assert_eq!(matching_ids(&runtime), vec![1, 4]);
    assert_rows(
        &query(
            &runtime,
            "SELECT id, score FROM schema_defaults ORDER BY id",
        ),
        &[
            &[("id", int(1)), ("score", int(7))],
            &[("id", int(3)), ("score", Value::Null)],
            &[("id", int(4)), ("score", int(7))],
        ],
    );
}

#[test]
fn is_distinct_from_returns_a_boolean_for_nulls_and_values() {
    let runtime = runtime_with_rows();
    assert_one_row(
        &runtime,
        "SELECT NULL IS DISTINCT FROM NULL AS both_null,
                2 IS DISTINCT FROM NULL AS right_null,
                NULL IS DISTINCT FROM 2 AS left_null,
                2 IS DISTINCT FROM 2.0 AS equal,
                9007199254740992::bigint IS DISTINCT FROM 9007199254740993::bigint AS unequal,
                2 = 2 IS DISTINCT FROM TRUE AS left_comparison,
                FALSE IS DISTINCT FROM 2 = 2 AS right_comparison",
        &[
            ("right_null", Value::Boolean(true)),
            ("left_null", Value::Boolean(true)),
            ("unequal", Value::Boolean(true)),
            ("right_comparison", Value::Boolean(true)),
            ("both_null", Value::Boolean(false)),
            ("equal", Value::Boolean(false)),
            ("left_comparison", Value::Boolean(false)),
        ],
    );
}

#[test]
fn is_distinct_from_filters_nulls_in_prepared_and_grouped_queries() {
    let runtime = runtime_with_rows();
    let prepared = query_params(
        &runtime,
        "SELECT row_no FROM compat_l WHERE (join_code IS DISTINCT FROM $1) ORDER BY row_no",
        &[Value::Null],
    );
    assert_eq!(
        col_values(&prepared, "row_no"),
        [1, 2, 4].map(|n| Some(int(n)))
    );

    let aggregated = query(
        &runtime,
        "SELECT join_code AS code,
                COUNT(*) FILTER (WHERE join_code IS DISTINCT FROM NULL) AS present
         FROM compat_l GROUP BY join_code
         HAVING (COUNT(*) IS DISTINCT FROM 2)
         ORDER BY code",
    );
    assert_rows(
        &aggregated,
        &[
            &[("code", int(8)), ("present", int(1))],
            &[("code", Value::Null), ("present", int(0))],
        ],
    );
}

#[test]
fn is_not_distinct_from_returns_a_boolean_for_nulls_and_values() {
    let runtime = runtime_with_rows();
    assert_one_row(
        &runtime,
        "SELECT NULL IS NOT DISTINCT FROM NULL AS both_null,
                2 IS NOT DISTINCT FROM NULL AS right_null,
                NULL IS NOT DISTINCT FROM 2 AS left_null,
                2 IS NOT DISTINCT FROM 2.0 AS equal,
                9007199254740992::bigint IS NOT DISTINCT FROM 9007199254740993::bigint AS unequal,
                2 = 2 IS NOT DISTINCT FROM TRUE AS left_comparison,
                FALSE IS NOT DISTINCT FROM 2 = 3 AS right_comparison",
        &[
            ("both_null", Value::Boolean(true)),
            ("equal", Value::Boolean(true)),
            ("left_comparison", Value::Boolean(true)),
            ("right_comparison", Value::Boolean(true)),
            ("right_null", Value::Boolean(false)),
            ("left_null", Value::Boolean(false)),
            ("unequal", Value::Boolean(false)),
        ],
    );
}

#[test]
fn is_not_distinct_from_filters_before_limit_and_binds_parameters() {
    let runtime = runtime_with_rows();
    for res in [
        query(
            &runtime,
            "SELECT row_no FROM compat_l WHERE join_code IS NOT DISTINCT FROM NULL LIMIT 1",
        ),
        query_params(
            &runtime,
            "SELECT row_no FROM compat_l WHERE join_code IS NOT DISTINCT FROM $1",
            &[Value::Null],
        ),
        query(
            &runtime,
            "SELECT row_no FROM compat_l WHERE row_no = 3 IS NOT DISTINCT FROM TRUE",
        ),
    ] {
        assert_rows(&res, &[&[("row_no", int(3))]]);
    }
}

#[test]
fn is_not_distinct_from_works_with_filtered_and_correlated_aggregates() {
    let runtime = runtime_with_rows();
    let res = query(
        &runtime,
        "SELECT l.join_code AS code,
                COUNT(*) FILTER (WHERE l.join_code IS NOT DISTINCT FROM NULL) AS missing
         FROM compat_l l GROUP BY l.join_code
         HAVING EXISTS (SELECT 1 FROM compat_r r
             WHERE r.join_code IS NOT DISTINCT FROM l.join_code)
         ORDER BY code",
    );
    assert_rows(
        &res,
        &[
            &[("code", int(7)), ("missing", int(0))],
            &[("code", Value::Null), ("missing", int(1))],
        ],
    );
    assert_row0(
        &runtime,
        "SELECT COUNT(*) AS total FROM compat_l l CROSS JOIN compat_r r
         WHERE l.join_code IS NOT DISTINCT FROM r.join_code",
        &[("total", int(5))],
    );
}

#[test]
fn having_exists_binds_outer_aggregates_and_group_keys() {
    let runtime = runtime_with_rows();
    run_all(
        &runtime,
        &[
            "CREATE TABLE exists_targets (total INT, match_code INT)",
            "INSERT INTO exists_targets (total, match_code) VALUES (5,7),(5,7),(2,8),(3,99),(NULL,NULL)",
        ],
    );
    assert_rows(
        &query(
            &runtime,
            "SELECT l.join_code AS code, SUM(DISTINCT row_no) FILTER (WHERE row_no > 10) AS total
             FROM compat_l l GROUP BY code
             HAVING EXISTS (SELECT 1 / 0 FROM exists_targets r
                 WHERE r.total = SUM(DISTINCT l.row_no) AND r.match_code = l.join_code)
             ORDER BY code",
        ),
        &[
            &[("code", int(7)), ("total", Value::Null)],
            &[("code", int(8)), ("total", Value::Null)],
        ],
    );
    assert_rows(
        &query_params(
            &runtime,
            "SELECT join_code AS code FROM compat_l l GROUP BY join_code
             HAVING EXISTS (SELECT 1 FROM exists_targets r
                 WHERE r.match_code = l.join_code AND r.total = $1)",
            &[int(2)],
        ),
        &[&[("code", int(8))]],
    );
    assert_row0(
        &runtime,
        "SELECT COUNT(*) AS total FROM compat_l
         HAVING EXISTS (SELECT 1 FROM exists_targets r
             WHERE r.total = SUM(DISTINCT compat_l.join_code) - 10)",
        &[("total", int(4))],
    );
    assert_one_row(
        &runtime,
        "SELECT l.join_code AS code FROM compat_l l GROUP BY l.join_code
         HAVING EXISTS (SELECT 1 FROM exists_targets r WHERE r.match_code = l.join_code OFFSET 1)
            AND NOT EXISTS (SELECT 1 FROM exists_targets r WHERE r.match_code = l.join_code LIMIT 0)",
        &[("code", int(7))],
    );
}

#[test]
fn having_exists_rejects_inner_aggregates_and_ungrouped_columns() {
    let runtime = runtime_with_rows();
    assert_eq!(
        query(
            &runtime,
            "SELECT row_no FROM compat_l WHERE EXISTS (SELECT 1 FROM compat_r)"
        )
        .result
        .records
        .len(),
        4
    );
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
        assert_err_contains(&runtime, &sql, message);
    }
}

#[test]
fn having_exists_checks_inner_row_policies_and_cache_dependencies() {
    let runtime = runtime_with_rows();
    run_all(
        &runtime,
        &[
            "SET CONFIG runtime.result_cache.enabled = true",
            "CREATE POLICY visible ON compat_r FOR SELECT USING (r_no = 30)",
            "ALTER TABLE compat_r ENABLE ROW LEVEL SECURITY",
        ],
    );
    let sql = "SELECT l.join_code AS code FROM compat_l l GROUP BY l.join_code
               HAVING EXISTS (SELECT 1 FROM compat_r r WHERE r.join_code = l.join_code)";
    assert!(query(&runtime, sql).result.records.is_empty());
    query(
        &runtime,
        "INSERT INTO compat_r (r_no, join_code) VALUES (30,8)",
    );
    assert_one_row(&runtime, sql, &[("code", int(8))]);
}

#[test]
fn text_cast_regex_filters_distinct_aggregate_inputs() {
    let runtime = mem_runtime();
    run_all(
        &runtime,
        &[
            "CREATE TABLE regex_values (bucket INT, n INT, pattern TEXT)",
            "INSERT INTO regex_values (bucket, n, pattern) VALUES (1,123,'^123$'),(1,123,'never'),(1,9123,'123'),(1,8,'8'),(2,NULL,'.'),(2,42,'^9'),(3,-123,'^-')",
        ],
    );
    assert_rows(
        &query(
            &runtime,
            "SELECT bucket, SUM(DISTINCT n) FILTER (WHERE n::text ~ '123') AS total, COUNT(*) FILTER (WHERE n::text ~ pattern) AS matched FROM regex_values GROUP BY bucket ORDER BY bucket",
        ),
        &[
            &[("total", int(9246)), ("matched", int(3))],
            &[("total", Value::Null), ("matched", int(0))],
            &[("total", int(-123)), ("matched", int(1))],
        ],
    );
    assert_row0(
        &runtime,
        "SELECT COUNT(*) AS matched FROM regex_values WHERE n::text ~ '^12' AND bucket = 1",
        &[("matched", int(2))],
    );
    assert_row0(
        &runtime,
        "SELECT 'Alpha' ~ '(?i)^a' AS matched",
        &[("matched", Value::Boolean(true))],
    );
    assert_err_contains(
        &runtime,
        "SELECT COUNT(*) FILTER (WHERE n::text ~ '[') FROM regex_values",
        "invalid regular expression",
    );
}

#[test]
fn text_cast_regex_in_a_join_filter_uses_qualified_columns() {
    let runtime = runtime_with_rows();
    assert_row0(
        &runtime,
        "SELECT SUM(DISTINCT r.r_no) FILTER (WHERE r.r_no::text ~ '^1') AS total FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code",
        &[("total", int(10))],
    );
}

#[test]
fn sum_distinct_filters_before_deduplication_and_sums_exactly() {
    let runtime = mem_runtime();
    run_all(
        &runtime,
        &[
            "CREATE TABLE distinct_values (bucket INT, n BIGINT, divisor INT, keep BOOLEAN)",
            "INSERT INTO distinct_values (bucket, n, divisor, keep) VALUES (1,9007199254740993,2,TRUE),(1,9007199254740993,2,TRUE),(1,9007199254740994,1,TRUE),(1,NULL,NULL,TRUE),(1,100,0,FALSE),(2,1,0,NULL)",
        ],
    );
    assert_rows(
        &query(
            &runtime,
            "SELECT bucket, SUM(DISTINCT n) FILTER (WHERE keep) AS exact, SUM(DISTINCT n) FILTER (WHERE NOT keep) AS rejected, SUM(DISTINCT 6 / divisor + 1) FILTER (WHERE keep) AS quotients FROM distinct_values GROUP BY bucket ORDER BY bucket",
        ),
        &[
            &[
                ("exact", int(18_014_398_509_481_987)),
                ("rejected", int(100)),
                ("quotients", int(11)),
            ],
            &[("exact", Value::Null), ("quotients", Value::Null)],
        ],
    );
    assert_one_row(
        &runtime,
        "SELECT bucket, SUM(DISTINCT divisor) FILTER (WHERE keep) AS total FROM distinct_values GROUP BY bucket HAVING SUM(DISTINCT divisor) FILTER (WHERE keep) > 0 ORDER BY SUM(DISTINCT n) FILTER (WHERE keep)",
        &[("total", int(3))],
    );
}

#[test]
fn array_agg_applies_order_and_distinct_per_projection() {
    let runtime = mem_runtime();
    run_all(
        &runtime,
        &[
            "CREATE TABLE agg_entries (id INT PRIMARY KEY, entry TEXT, sort_rank INT)",
            "INSERT INTO agg_entries (id, entry, sort_rank) VALUES (1,'z',NULL),(2,'a',2),(3,'z',2),(4,NULL,1),(5,NULL,3)",
        ],
    );
    assert_row0(
        &runtime,
        "SELECT array_agg(entry ORDER BY sort_rank DESC NULLS LAST, id DESC) AS ordered,
                array_agg(DISTINCT entry ORDER BY entry ASC NULLS FIRST) AS distinct_entries,
                cardinality(array_agg(DISTINCT entry)) AS entry_count,
                'missing' = ANY(array_agg(DISTINCT entry)) AS missing
         FROM agg_entries",
        &[
            (
                "ordered",
                Value::Array(vec![
                    Value::Null,
                    Value::text("z"),
                    Value::text("a"),
                    Value::Null,
                    Value::text("z"),
                ]),
            ),
            (
                "distinct_entries",
                Value::Array(vec![Value::Null, Value::text("a"), Value::text("z")]),
            ),
            ("entry_count", int(3)),
            ("missing", Value::Null),
        ],
    );
    assert_row0(
        &runtime,
        "SELECT cardinality(array_agg(DISTINCT entry)) AS entries FROM agg_entries WHERE id < 0",
        &[("entries", Value::Null)],
    );
}

#[test]
fn sum_distinct_over_a_join_counts_repeated_values_once() {
    let runtime = runtime_with_rows();
    assert_row0(
        &runtime,
        "SELECT SUM(DISTINCT r.r_no) FILTER (WHERE l.row_no > 0) AS unique_right, SUM(r.r_no) AS all_right, SUM(DISTINCT l.row_no) AS unique_left FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code",
        &[
            ("unique_right", int(30)),
            ("all_right", int(60)),
            ("unique_left", int(5)),
        ],
    );
}

#[test]
fn aggregate_filters_skip_rows_before_argument_evaluation() {
    let runtime = mem_runtime();
    run_all(
        &runtime,
        &[
            "CREATE TABLE filtered_rows (bucket INT, divisor INT, keep BOOLEAN)",
            "INSERT INTO filtered_rows (bucket, divisor, keep) VALUES (1,2,TRUE),(1,0,FALSE),(1,NULL,TRUE),(2,0,NULL)",
        ],
    );
    assert_rows(
        &query(
            &runtime,
            "SELECT bucket, COUNT(*) AS total, COUNT(*) FILTER (WHERE keep) AS kept, COUNT(divisor) FILTER (WHERE keep) AS non_null, SUM(6 / divisor) FILTER (WHERE keep) AS quotient, SUM(divisor) FILTER (WHERE NOT keep) AS rejected_sum, ARRAY_AGG(divisor) FILTER (WHERE keep AND divisor IS NULL) AS null_items FROM filtered_rows GROUP BY bucket ORDER BY bucket",
        ),
        &[
            &[
                ("total", int(3)),
                ("kept", int(2)),
                ("non_null", int(1)),
                ("quotient", int(3)),
                ("rejected_sum", int(0)),
                ("null_items", Value::Array(vec![Value::Null])),
            ],
            &[
                ("total", int(1)),
                ("kept", int(0)),
                ("quotient", Value::Null),
                ("null_items", Value::Null),
            ],
        ],
    );
    assert_one_row(
        &runtime,
        "SELECT bucket, COUNT(*) AS total FROM filtered_rows GROUP BY bucket HAVING COUNT(*) FILTER (WHERE keep) > 0 ORDER BY SUM(divisor) FILTER (WHERE keep)",
        &[("bucket", int(1))],
    );
    assert_row0(
        &runtime,
        "SELECT COUNT(DISTINCT divisor) FILTER (WHERE keep) AS total FROM filtered_rows WHERE FALSE",
        &[("total", int(0))],
    );
}

#[test]
fn join_aggregate_filters_use_both_sides_and_preserve_null_extended_rows() {
    let runtime = runtime_with_rows();
    assert_row0(
        &runtime,
        "SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE r.r_no IS NULL) AS unmatched, COUNT(r.r_no) FILTER (WHERE l.row_no > 1) AS non_null, SUM(l.row_no + r.r_no) FILTER (WHERE r.r_no = 10) AS total_low, AVG(r.r_no) FILTER (WHERE l.row_no = 1) AS average FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code",
        &[
            ("total", int(6)),
            ("unmatched", int(2)),
            ("non_null", int(2)),
            ("total_low", int(25)),
            ("average", dec("15.0000000000000000")),
        ],
    );
    assert_rows(
        &query(
            &runtime,
            "SELECT l.row_no AS id, COUNT(*) AS total FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY l.row_no HAVING SUM(r.r_no) FILTER (WHERE r.r_no > 15) > 0 ORDER BY id",
        ),
        &[&[("id", int(1))], &[("id", int(4))]],
    );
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
        let res = query(
            &runtime,
            &format!("SELECT COUNT(*) AS total FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code{suffix}"),
        );
        assert_eq!(
            res.result.records.len(),
            usize::from(expected.is_some()),
            "{suffix}"
        );
        if let Some(expected) = expected {
            assert_eq!(res.result.records[0].get("total"), Some(&int(expected)));
        }
    }
}

#[test]
fn sum_and_avg_aggregate_join_matches_before_pagination() {
    let runtime = runtime_with_rows();
    assert_one_row(
        &runtime,
        "SELECT SUM(l.row_no) AS total, AVG(r.r_no) AS average, COUNT(*) AS pairs FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code WHERE l.row_no > 1 LIMIT 1",
        &[
            ("total", int(8)),
            ("average", dec("15.0000000000000000")),
            ("pairs", int(2)),
        ],
    );
    for predicate in ["l.row_no < 0", "l.row_no = 2"] {
        assert_one_row(
            &runtime,
            &format!("SELECT SUM(r.r_no) AS total, AVG(r.r_no) AS average FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code WHERE {predicate}"),
            &[("total", Value::Null), ("average", Value::Null)],
        );
    }
}

#[test]
fn outer_join_aggregates_keep_same_named_columns_on_their_own_side() {
    let runtime = runtime_with_rows();
    run_all(
        &runtime,
        &[
            "CREATE TABLE compat_amt_l (id INT, amount INT)",
            "INSERT INTO compat_amt_l (id, amount) VALUES (1,8),(2,17),(3,4)",
            "CREATE TABLE compat_amt_r (id INT, amount INT)",
            "INSERT INTO compat_amt_r (id, amount) VALUES (1,3),(1,6),(2,NULL),(4,31)",
        ],
    );
    assert_one_row(
        &runtime,
        "SELECT SUM(l.amount) AS lhs, SUM(r.amount) AS rhs, AVG(r.amount) AS average FROM compat_amt_l l FULL OUTER JOIN compat_amt_r r ON l.id = r.id",
        &[
            ("lhs", int(37)),
            ("rhs", int(40)),
            ("average", dec("13.3333333333333333")),
        ],
    );
    assert_row0(
        &runtime,
        "SELECT SUM(l.amount) AS lhs FROM compat_amt_l l LEFT JOIN compat_amt_r r ON l.id = r.id WHERE r.amount IS NULL",
        &[("lhs", int(21))],
    );
    assert_row0(
        &runtime,
        "SELECT SUM(l.amount + r.amount) AS total FROM compat_amt_l l LEFT JOIN compat_amt_r r ON l.id = r.id",
        &[("total", int(25))],
    );
}

#[test]
fn aggregate_join_arguments_evaluate_arithmetic_before_accumulating() {
    let runtime = runtime_with_rows();
    assert_row0(
        &runtime,
        "SELECT SUM(l.row_no + r.r_no) AS total, AVG(r.r_no - l.row_no) AS average, SUM(5 / 2) AS integer_division, SUM(5.0 / 2) AS float_division FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code",
        &[
            ("total", int(70)),
            ("average", dec("12.5000000000000000")),
            ("integer_division", int(8)),
            ("float_division", int(10)),
        ],
    );
}

#[test]
fn integer_division_preserves_precision_in_aggregates_and_updates() {
    let runtime = mem_runtime();
    run_all(
        &runtime,
        &[
            "CREATE TABLE quotients (n BIGINT, d INTEGER)",
            "INSERT INTO quotients (n, d) VALUES (9007199254740995,2),(5,2),(NULL,2)",
        ],
    );
    assert_row0(
        &runtime,
        "SELECT SUM(n / d) AS total FROM quotients",
        &[("total", int(4_503_599_627_370_499))],
    );
    query(
        &runtime,
        "UPDATE quotients SET n = n / d WHERE n / d = 4503599627370497",
    );
    assert_one_row(
        &runtime,
        "SELECT n FROM quotients WHERE n > 100",
        &[("n", Value::BigInt(4_503_599_627_370_497))],
    );
}

#[test]
fn sum_join_integers_preserves_values_beyond_float_and_signed_integer_ranges() {
    let runtime = runtime_with_rows();
    assert_row0(
        &runtime,
        "SELECT AVG(9007199254740993) AS large_avg, SUM(9007199254740993) AS total, SUM(9223372036854775807) AS wide, SUM(9007199254740993 + 0) AS integer_total, SUM(9007199254740993 + 0.0) AS float_total FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code",
        &[
            ("large_avg", dec("9007199254740993.0000")),
            ("total", int(36_028_797_018_963_972)),
            ("wide", dec("36893488147419103228")),
            ("integer_total", int(36_028_797_018_963_972)),
            ("float_total", int(36_028_797_018_963_968)),
        ],
    );
}

#[test]
fn group_by_join_aggregates_orders_and_paginates_groups() {
    let runtime = runtime_with_rows();
    assert_one_row(
        &runtime,
        "SELECT r.r_no AS bucket, SUM(l.row_no + r.r_no) AS total, AVG(l.row_no) AS average, COUNT(*) AS pairs FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code WHERE l.row_no > 0 GROUP BY r_no ORDER BY total DESC, 1 DESC LIMIT 1 OFFSET 1",
        &[
            ("bucket", int(10)),
            ("total", int(25)),
            ("average", dec("2.5000000000000000")),
            ("pairs", int(2)),
        ],
    );
    assert_err_contains(
        &runtime,
        "SELECT l.row_no, COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no",
        "must appear in GROUP BY",
    );
}

#[test]
fn having_on_join_filters_with_hidden_aggregates_before_pagination() {
    let runtime = runtime_with_rows();
    let result = query(
        &runtime,
        "SELECT r.r_no AS bucket FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING SUM(l.row_no + r.r_no) > 25 AND COUNT(*) = 2 ORDER BY bucket LIMIT 1",
    );
    assert_eq!(result.result.columns, vec!["bucket"]);
    assert_rows(&result, &[&[("bucket", int(20))]]);
    assert_eq!(result.result.records[0].column_names().len(), 1);

    assert_one_row(
        &runtime,
        "SELECT r.r_no AS bucket FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING SUM(r.r_no) >= 20 ORDER BY bucket NULLS FIRST LIMIT 1 OFFSET 1",
        &[("bucket", int(20))],
    );
}

#[test]
fn avg_join_integers_keeps_fractional_precision_after_cancellation() {
    let runtime = runtime_with_rows();
    run_all(
        &runtime,
        &[
            "CREATE TABLE compat_avg (row_no INT, amount BIGINT)",
            "INSERT INTO compat_avg (row_no, amount) VALUES (1,9007199254740993),(1,-9007199254740992),(1,0),(1,NULL)",
        ],
    );
    assert_row0(
        &runtime,
        "SELECT AVG(a.amount) AS average, AVG(-a.amount) AS negative, AVG(l.row_no + 0.5) AS float_avg FROM compat_avg a JOIN compat_l l ON l.row_no = a.row_no",
        &[
            ("average", dec("0.33333333333333333333")),
            ("negative", dec("-0.33333333333333333333")),
            ("float_avg", Value::Float(1.5)),
        ],
    );
}

#[test]
fn avg_join_integers_remains_numeric_in_having_and_order_by() {
    let runtime = runtime_with_rows();
    assert_rows(
        &query(
            &runtime,
            "SELECT r.r_no AS bucket, AVG(l.row_no + r.r_no) AS average FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING AVG(l.row_no + r.r_no) BETWEEN 12.49 AND 22.51 AND AVG(9007199254740993) > 9007199254740992 ORDER BY average DESC",
        ),
        &[&[("bucket", int(20))], &[("bucket", int(10))]],
    );
    assert_one_row(
        &runtime,
        "SELECT r.r_no AS bucket FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING AVG(l.row_no + r.r_no) + 1.0 > 20.0",
        &[("bucket", int(20))],
    );
}

#[test]
fn having_on_join_checks_group_columns_nulls_and_wide_integer_sums() {
    let runtime = runtime_with_rows();
    assert_one_row(
        &runtime,
        "SELECT COUNT(*) AS pairs FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING r_no IS NULL AND SUM(r.r_no) IS NULL",
        &[("pairs", int(2))],
    );
    assert_eq!(
        query(
            &runtime,
            "SELECT r.r_no AS bucket FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING SUM(9223372036854775807) > 9223372036854775807",
        )
        .result
        .records
        .len(),
        2
    );
    assert_err_contains(
        &runtime,
        "SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no HAVING l.row_no > 1",
        "must appear in GROUP BY",
    );
}

#[test]
fn group_by_outer_join_combines_null_keys_and_omits_empty_groups() {
    let runtime = runtime_with_rows();
    assert_eq!(
        col_values(
            &query(
                &runtime,
                "SELECT COUNT(*) AS pairs FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no, l.join_code ORDER BY r.r_no DESC NULLS FIRST, l.join_code DESC NULLS LAST",
            ),
            "pairs"
        ),
        [1, 1, 2, 2].map(|n| Some(int(n)))
    );
    assert_rows(
        &query(
            &runtime,
            "SELECT r.r_no AS bucket, COUNT(*) AS pairs FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no ORDER BY bucket DESC NULLS FIRST",
        ),
        &[
            &[("bucket", Value::Null), ("pairs", int(2))],
            &[("bucket", int(20))],
            &[("bucket", int(10))],
        ],
    );
    assert!(query(
        &runtime,
        "SELECT r.r_no AS bucket FROM compat_l l LEFT JOIN compat_r r ON l.join_code = r.join_code WHERE l.row_no < 0 GROUP BY r.r_no",
    )
    .result
    .records
    .is_empty());
    query(
        &runtime,
        "SET CONFIG stream.executor.max_materialized_rows = 1",
    );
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
    let denied_cases = [
        (
            "SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY r.r_no",
            "cannot select column `compat_r.r_no`",
        ),
        (
            "SELECT COUNT(*) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code GROUP BY l.row_no HAVING SUM(r.r_no) > 0",
            "cannot select column `compat_r.r_no`",
        ),
        (
            "SELECT SUM(l.row_no) FILTER (WHERE r.r_no > 0) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code",
            "compat_r.r_no",
        ),
        (
            "SELECT SUM(join_code) FILTER (WHERE r_no > 0) FROM compat_r",
            "compat_r.r_no",
        ),
        (
            "SELECT SUM(DISTINCT r.r_no + 1) FILTER (WHERE FALSE) FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code",
            "compat_r.r_no",
        ),
        (
            "SELECT SUM(DISTINCT r_no + 1) FILTER (WHERE FALSE) FROM compat_r",
            "compat_r.r_no",
        ),
        (
            "SELECT COUNT(*) FROM compat_l l GROUP BY join_code HAVING EXISTS (SELECT 1 FROM compat_r r WHERE r.r_no = l.join_code)",
            "compat_r.r_no",
        ),
        (
            "SELECT COUNT(*) FROM compat_r r GROUP BY join_code HAVING EXISTS (SELECT 1 FROM compat_l l WHERE SUM(r.r_no) = l.join_code)",
            "compat_r.r_no",
        ),
    ];
    let denied_results: Vec<_> = denied_cases
        .iter()
        .map(|(sql, needle)| (runtime.execute_query(sql), *needle))
        .collect();
    clear_current_auth_identity();

    assert_eq!(allowed.expect("allowed grouping").result.records.len(), 2);
    for (res, needle) in denied_results {
        let error = res.expect_err("protected column").to_string();
        assert!(error.contains(needle), "{error}");
    }
}

#[test]
fn join_order_uses_select_aliases_before_pagination() {
    let runtime = runtime_with_rows();
    for order in ["left_id DESC, right_id DESC", "1 DESC, 2 DESC"] {
        assert_rows(
            &query(
                &runtime,
                &format!("SELECT l.row_no AS left_id, r.r_no AS right_id FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code ORDER BY {order} LIMIT 2"),
            ),
            &[
                &[("left_id", int(4)), ("right_id", int(20))],
                &[("left_id", int(4)), ("right_id", int(10))],
            ],
        );
    }
}

#[test]
fn distinct_order_by_ordinal_respects_projection_and_limit() {
    let runtime = runtime_with_rows();
    assert_rows(
        &query(
            &runtime,
            "SELECT DISTINCT join_code AS code FROM compat_l ORDER BY 1 LIMIT 2",
        ),
        &[&[("code", int(7))], &[("code", int(8))]],
    );
    assert_one_row(
        &runtime,
        "SELECT DISTINCT join_code AS code FROM compat_l ORDER BY 1 LIMIT 1 OFFSET 1",
        &[("code", int(8))],
    );
    for position in [-1, 0, 2] {
        assert_err_contains(
            &runtime,
            &format!("SELECT DISTINCT join_code FROM compat_l ORDER BY {position}"),
            "is not in the select list",
        );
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
        assert_err_contains(&runtime, sql, "compat_unregistered_90321");
    }
    assert_row0(
        &runtime,
        "SELECT LOWER(NULL) AS result FROM compat_l LIMIT 1",
        &[("result", Value::Null)],
    );
    assert_eq!(
        query(
            &runtime,
            "SELECT ROW_NUMBER() OVER (ORDER BY row_no) AS result FROM compat_l"
        )
        .result
        .records
        .len(),
        4
    );
}

#[test]
fn correlated_delete_checks_inner_read_and_outer_delete_policies() {
    let runtime = runtime_with_rows();
    run_all(
        &runtime,
        &[
            "CREATE POLICY read_r ON compat_r FOR SELECT USING (r_no = 30)",
            "ALTER TABLE compat_r ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY delete_l ON compat_l FOR DELETE USING (row_no = 1)",
            "CREATE POLICY read_l ON compat_l FOR SELECT USING (row_no > 0)",
            "ALTER TABLE compat_l ENABLE ROW LEVEL SECURITY",
        ],
    );
    let result = query(
        &runtime,
        "DELETE FROM compat_l WHERE NOT EXISTS (SELECT 1 FROM compat_r WHERE compat_r.join_code = compat_l.join_code)",
    );
    assert_eq!(result.affected_rows, 1);
    assert_eq!(
        col_values(
            &query(&runtime, "SELECT row_no FROM compat_l ORDER BY row_no"),
            "row_no"
        ),
        [2, 3, 4].map(|id| Some(int(id)))
    );
}
