use reddb_server::{RedDBOptions, RedDBRuntime};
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
    assert_eq!(record.get("average"), Some(&Value::Float(15.0)));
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
    assert_eq!(record.get("average"), Some(&Value::Float(40.0 / 3.0)));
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
    assert_eq!(record.get("average"), Some(&Value::Float(12.5)));
    // RedDB promotes integer division to Float, including inside aggregates.
    assert_eq!(record.get("integer_division"), Some(&Value::Integer(10)));
    assert_eq!(record.get("float_division"), Some(&Value::Integer(10)));
}

#[test]
fn sum_join_integers_preserves_values_beyond_float_and_signed_integer_ranges() {
    let runtime = runtime_with_rows();
    let result = runtime
        .execute_query("SELECT AVG(9007199254740993) AS approx_avg, SUM(9007199254740993) AS total, SUM(9223372036854775807) AS wide, SUM(9007199254740993 + 0) AS integer_total, SUM(9007199254740993 + 0.0) AS float_total FROM compat_l l JOIN compat_r r ON l.join_code = r.join_code")
        .expect("integer SUM remains exact even when sharing an AVG input");
    let record = &result.result.records[0];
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
        Some(&Value::Integer(36_028_797_018_963_968))
    );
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
