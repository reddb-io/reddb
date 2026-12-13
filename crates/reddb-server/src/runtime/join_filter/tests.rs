//! join_filter unit tests.
use super::*;
use crate::storage::query::unified::MatchedNode;

fn col_field(table: &str, col: &str) -> FieldRef {
    FieldRef::TableColumn {
        table: table.into(),
        column: col.into(),
    }
}

fn jfield(col: &str) -> FieldRef {
    col_field("", col)
}

fn jrec(col: &str, val: Value) -> UnifiedRecord {
    let mut r = UnifiedRecord::with_capacity(1);
    r.set(col, val);
    r
}

fn jrecs_i(col: &str, vals: &[i64]) -> Vec<UnifiedRecord> {
    vals.iter().map(|&v| jrec(col, Value::Integer(v))).collect()
}

fn jrecs_t(col: &str, vals: &[&str]) -> Vec<UnifiedRecord> {
    vals.iter().map(|&s| jrec(col, Value::text(s))).collect()
}

fn rec_pair(c1: &str, v1: Value, c2: &str, v2: Value) -> UnifiedRecord {
    let mut r = UnifiedRecord::with_capacity(2);
    r.set(c1, v1);
    r.set(c2, v2);
    r
}

fn order_by_col(col: &str, asc: bool, nulls_first: bool) -> OrderByClause {
    OrderByClause {
        field: jfield(col),
        expr: None,
        ascending: asc,
        nulls_first,
    }
}

fn reference_sort_truncate(
    mut records: Vec<UnifiedRecord>,
    ob: &[OrderByClause],
    k: usize,
) -> Vec<UnifiedRecord> {
    sort_records_by_order_by_with_db(None, &mut records, ob, None, None);
    records.truncate(k);
    records
}

fn topk_via(mut records: Vec<UnifiedRecord>, ob: &[OrderByClause], k: usize) -> Vec<UnifiedRecord> {
    top_k_records_by_order_by_with_db(None, &mut records, ob, k, None, None);
    records
}

fn extract_i(records: &[UnifiedRecord], col: &str) -> Vec<Option<i64>> {
    records
        .iter()
        .map(|r| match r.get(col) {
            Some(Value::Integer(n)) => Some(*n),
            _ => None,
        })
        .collect()
}

fn extract_f(records: &[UnifiedRecord], col: &str) -> Vec<Option<f64>> {
    records
        .iter()
        .map(|r| match r.get(col) {
            Some(Value::Float(n)) => Some(*n),
            _ => None,
        })
        .collect()
}

fn extract_t(records: &[UnifiedRecord], col: &str) -> Vec<Option<String>> {
    records
        .iter()
        .map(|r| match r.get(col) {
            Some(Value::Text(s)) => Some(s.as_ref().to_string()),
            _ => None,
        })
        .collect()
}

fn both_join_count(
    left: &[UnifiedRecord],
    right: &[UnifiedRecord],
    lcol: &str,
    rcol: &str,
    jt: JoinType,
    expected: usize,
    label: &str,
) {
    let (tq, lf, rf) = (TableQuery::new("L"), jfield(lcol), jfield(rcol));
    let nl =
        execute_runtime_nested_loop_join(&tq, left, None, None, &lf, right, None, None, &rf, jt)
            .unwrap_or_else(|e| panic!("nl {label}: {e}"));
    let hj = execute_runtime_hash_join(&tq, left, None, None, &lf, right, None, None, &rf, jt)
        .unwrap_or_else(|e| panic!("hj {label}: {e}"));
    assert_eq!(nl.len(), expected, "nested_loop {label}");
    assert_eq!(hj.len(), expected, "hash_join {label}");
}

fn indexed_count(
    left: &[UnifiedRecord],
    right: &[UnifiedRecord],
    lcol: &str,
    rcol: &str,
    jt: JoinType,
) -> usize {
    execute_runtime_indexed_join(
        &TableQuery::new("L"),
        left,
        None,
        None,
        &jfield(lcol),
        right,
        None,
        None,
        &jfield(rcol),
        jt,
    )
    .unwrap()
    .len()
}

#[test]
fn test_evaluate_metadata_field_compare_entity_type_is_case_insensitive() {
    let f = col_field("any", "red_entity_type");
    assert_eq!(
        evaluate_metadata_field_compare(
            &f,
            &Value::text("table"),
            CompareOp::Eq,
            &Value::text("TABLE")
        ),
        Some(true)
    );
    assert_eq!(
        evaluate_metadata_field_compare(
            &f,
            &Value::text("graph_node"),
            CompareOp::Ne,
            &Value::text("GRAPH_NODE")
        ),
        Some(false)
    );
}

#[test]
fn test_evaluate_metadata_field_in_entity_type_is_case_insensitive() {
    let f = col_field("any", "red_entity_type");
    assert_eq!(
        evaluate_metadata_field_in(
            &f,
            &Value::text("vector"),
            &[
                Value::text("TABLE"),
                Value::text("vector"),
                Value::text("graph_node")
            ]
        ),
        Some(true)
    );
    assert_eq!(
        evaluate_metadata_field_in(
            &f,
            &Value::text("document"),
            &[Value::text("TABLE"), Value::text("GRAPH_NODE")]
        ),
        Some(false)
    );
}

#[test]
fn test_evaluate_metadata_field_compare_entity_type_unsupported_op_is_false() {
    assert_eq!(
        evaluate_metadata_field_compare(
            &col_field("any", "red_entity_type"),
            &Value::text("vector"),
            CompareOp::Gt,
            &Value::text("vector")
        ),
        Some(false)
    );
}

#[test]
fn test_resolve_runtime_field_node_property_from_node_properties() {
    let mut rec = UnifiedRecord::new();
    rec.set_node(
        "svc",
        MatchedNode {
            id: "svc:nginx:80".into(),
            label: "nginx".into(),
            node_label: "service".into(),
            properties: HashMap::from([("nginx_version".into(), Value::text("1.22.1"))]),
        },
    );
    assert_eq!(
        resolve_runtime_field(
            &rec,
            &FieldRef::node_prop("svc", "nginx_version"),
            None,
            None
        ),
        Some(Value::text("1.22.1"))
    );
}

#[test]
fn test_compare_runtime_values_preserves_integer_unsigned_boundaries() {
    let (above, max) = (
        Value::UnsignedInteger(i64::MAX as u64 + 1),
        Value::Integer(i64::MAX),
    );
    assert!(compare_runtime_values(&above, &max, CompareOp::Gt));
    assert!(compare_runtime_values(&above, &max, CompareOp::Ge));
    assert!(!compare_runtime_values(&above, &max, CompareOp::Eq));
    assert!(compare_runtime_values(
        &Value::Integer(-1),
        &Value::UnsignedInteger(0),
        CompareOp::Lt
    ));
    assert!(compare_runtime_values(
        &Value::UnsignedInteger(0),
        &Value::Integer(-1),
        CompareOp::Gt
    ));
}

#[test]
fn topk_asc_smaller_k_matches_sort_truncate() {
    let rows = jrecs_i("a", &[5, 3, 8, 1, 9, 4, 7, 2, 6, 0]);
    let ob = [order_by_col("a", true, false)];
    for k in [1, 3, 5, 9] {
        assert_eq!(
            extract_i(&topk_via(rows.clone(), &ob, k), "a"),
            extract_i(&reference_sort_truncate(rows.clone(), &ob, k), "a"),
            "k={k}"
        );
    }
}

#[test]
fn topk_desc_matches_sort_truncate() {
    let rows = jrecs_i("a", &[5, 3, 8, 1, 9, 4, 7, 2, 6, 0]);
    let ob = [order_by_col("a", false, false)];
    for k in [1, 3, 5, 9] {
        assert_eq!(
            extract_i(&topk_via(rows.clone(), &ob, k), "a"),
            extract_i(&reference_sort_truncate(rows.clone(), &ob, k), "a"),
            "k={k}"
        );
    }
}

#[test]
fn topk_ties_preserve_stable_order() {
    let rows: Vec<_> = [(1, "a"), (2, "b"), (1, "c"), (2, "d"), (1, "e")]
        .into_iter()
        .map(|(k, t)| rec_pair("k", Value::Integer(k), "tag", Value::text(t)))
        .collect();
    let ob = [order_by_col("k", true, false)];
    for k in [1, 2, 3, 4] {
        assert_eq!(
            extract_t(&topk_via(rows.clone(), &ob, k), "tag"),
            extract_t(&reference_sort_truncate(rows.clone(), &ob, k), "tag"),
            "k={k}"
        );
    }
}

#[test]
fn topk_multi_key_mixed_asc_desc() {
    let rows: Vec<_> = [(1, 10), (2, 5), (1, 30), (2, 25), (1, 20)]
        .into_iter()
        .map(|(a, b)| rec_pair("a", Value::Integer(a), "b", Value::Integer(b)))
        .collect();
    let ob = [
        order_by_col("a", true, false),
        order_by_col("b", false, false),
    ];
    for k in [1, 2, 3, 4] {
        let (exp, act) = (
            reference_sort_truncate(rows.clone(), &ob, k),
            topk_via(rows.clone(), &ob, k),
        );
        assert_eq!(extract_i(&act, "a"), extract_i(&exp, "a"), "k={k} a");
        assert_eq!(extract_i(&act, "b"), extract_i(&exp, "b"), "k={k} b");
    }
}

#[test]
fn topk_nulls_first_and_last() {
    let rows = vec![
        jrec("a", Value::Integer(3)),
        jrec("a", Value::Null),
        jrec("a", Value::Integer(1)),
        jrec("a", Value::Null),
        jrec("a", Value::Integer(2)),
    ];
    for nf in [false, true] {
        let ob = [order_by_col("a", true, nf)];
        for k in [1, 2, 3, 4] {
            assert_eq!(
                extract_i(&topk_via(rows.clone(), &ob, k), "a"),
                extract_i(&reference_sort_truncate(rows.clone(), &ob, k), "a"),
                "nf={nf} k={k}"
            );
        }
    }
}

#[test]
fn topk_nan_float_count_and_subset() {
    let rows: Vec<_> = [1.5, f64::NAN, 0.5, f64::NAN, 2.5]
        .into_iter()
        .map(|v| jrec("a", Value::Float(v)))
        .collect();
    let ob = [order_by_col("a", true, false)];
    for k in 1..=5 {
        let actual = topk_via(rows.clone(), &ob, k);
        assert_eq!(actual.len(), k.min(rows.len()));
        for rec in &actual {
            let v = extract_f(std::slice::from_ref(rec), "a").pop().flatten();
            assert!(matches!(v, Some(f) if f.is_nan() || [0.5_f64, 1.5, 2.5].contains(&f)));
        }
    }
}

#[test]
fn topk_k_zero_clears() {
    assert!(topk_via(
        jrecs_i("a", &[0, 1, 2, 3, 4]),
        &[order_by_col("a", true, false)],
        0
    )
    .is_empty());
}

#[test]
fn topk_k_ge_len_full_sorted() {
    let rows = jrecs_i("a", &[5, 3, 8, 1, 9, 4]);
    let ob = [order_by_col("a", true, false)];
    assert_eq!(
        extract_i(&topk_via(rows.clone(), &ob, 100), "a"),
        extract_i(&reference_sort_truncate(rows, &ob, 100), "a")
    );
}

#[test]
fn topk_text_abbrev_path_matches_sort() {
    let rows = jrecs_t(
        "a",
        &[
            "delta", "alpha", "echo", "bravo", "charlie", "foxtrot", "golf",
        ],
    );
    let ob = [order_by_col("a", true, false)];
    for k in 1..=6 {
        assert_eq!(
            extract_t(&topk_via(rows.clone(), &ob, k), "a"),
            extract_t(&reference_sort_truncate(rows.clone(), &ob, k), "a"),
            "k={k}"
        );
    }
}

#[test]
fn topk_property_random_matches_sort() {
    let mut state: u64 = 0x9E3779B97F4A7C15;
    let rows: Vec<_> = (0..200)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            jrec("a", Value::Integer((state % 50) as i64))
        })
        .collect();
    for asc in [true, false] {
        let ob = [order_by_col("a", asc, false)];
        for k in [1, 10, 50, 100, 199] {
            assert_eq!(
                extract_i(&topk_via(rows.clone(), &ob, k), "a"),
                extract_i(&reference_sort_truncate(rows.clone(), &ob, k), "a"),
                "asc={asc} k={k}"
            );
        }
    }
}

#[test]
fn join_semantics_integer_inner_basic() {
    both_join_count(
        &jrecs_i("k", &[1, 2, 3]),
        &jrecs_i("k", &[2, 3, 4]),
        "k",
        "k",
        JoinType::Inner,
        2,
        "integer_inner",
    );
}

#[test]
fn join_semantics_float_inner_basic() {
    let l: Vec<_> = [1.0, 2.5, 3.0]
        .into_iter()
        .map(|v| jrec("f", Value::Float(v)))
        .collect();
    let r: Vec<_> = [2.5, 3.0, 4.0]
        .into_iter()
        .map(|v| jrec("f", Value::Float(v)))
        .collect();
    both_join_count(&l, &r, "f", "f", JoinType::Inner, 2, "float_inner");
}

#[test]
fn join_semantics_boolean_inner() {
    let l: Vec<_> = [true, false, true]
        .into_iter()
        .map(|b| jrec("b", Value::Boolean(b)))
        .collect();
    let r: Vec<_> = [true, false]
        .into_iter()
        .map(|b| jrec("b", Value::Boolean(b)))
        .collect();
    both_join_count(&l, &r, "b", "b", JoinType::Inner, 3, "boolean_inner");
}

#[test]
fn join_semantics_text_inner() {
    both_join_count(
        &jrecs_t("name", &["alice", "bob", "carol"]),
        &jrecs_t("name", &["bob", "dave", "carol"]),
        "name",
        "name",
        JoinType::Inner,
        2,
        "text_inner",
    );
}

#[test]
fn join_semantics_null_both_sides_inner() {
    let side = vec![jrec("k", Value::Null), jrec("k", Value::Integer(1))];
    both_join_count(&side, &side, "k", "k", JoinType::Inner, 2, "null_inner");
}

#[test]
fn join_semantics_missing_field_nested_loop_no_inner_match() {
    let nl = execute_runtime_nested_loop_join(
        &TableQuery::new("L"),
        &[jrec("x", Value::Integer(1))],
        None,
        None,
        &jfield("k"),
        &[jrec("y", Value::Integer(1))],
        None,
        None,
        &jfield("k"),
        JoinType::Inner,
    )
    .unwrap();
    assert_eq!(nl.len(), 0);
}

#[test]
fn join_semantics_duplicate_key_many_to_many() {
    both_join_count(
        &jrecs_i("k", &[1, 1]),
        &jrecs_i("k", &[1, 1]),
        "k",
        "k",
        JoinType::Inner,
        4,
        "dup_key",
    );
}

#[test]
fn join_semantics_left_outer_unmatched_left_row() {
    both_join_count(
        &jrecs_i("k", &[1, 2]),
        &jrecs_i("k", &[1]),
        "k",
        "k",
        JoinType::LeftOuter,
        2,
        "left_outer",
    );
}

#[test]
fn join_semantics_right_outer_unmatched_right_row() {
    both_join_count(
        &jrecs_i("k", &[1]),
        &jrecs_i("k", &[1, 5]),
        "k",
        "k",
        JoinType::RightOuter,
        2,
        "right_outer",
    );
}

#[test]
fn join_semantics_full_outer_both_sides_unmatched() {
    both_join_count(
        &jrecs_i("k", &[1, 2]),
        &jrecs_i("k", &[1, 3]),
        "k",
        "k",
        JoinType::FullOuter,
        3,
        "full_outer",
    );
}

#[test]
fn join_semantics_cross_join_cartesian_product() {
    both_join_count(
        &jrecs_i("a", &[0, 1, 2]),
        &jrecs_i("b", &[0, 1, 2, 3]),
        "a",
        "b",
        JoinType::Cross,
        12,
        "cross",
    );
}

#[test]
fn join_semantics_mixed_type_integer_float_numeric_equality() {
    let r = vec![jrec("k", Value::Float(2.0)), jrec("k", Value::Float(4.0))];
    both_join_count(
        &jrecs_i("k", &[2, 3]),
        &r,
        "k",
        "k",
        JoinType::Inner,
        1,
        "mixed_int_float",
    );
}

#[test]
fn join_semantics_noderef_identity_match() {
    let l = vec![
        jrec("id", Value::NodeRef("svc:1".into())),
        jrec("id", Value::NodeRef("svc:2".into())),
    ];
    let r = vec![
        jrec("ref", Value::NodeRef("svc:2".into())),
        jrec("ref", Value::NodeRef("svc:3".into())),
    ];
    both_join_count(&l, &r, "id", "ref", JoinType::Inner, 1, "noderef");
}

#[test]
fn join_semantics_result_columns_preserved_after_join() {
    let nl = execute_runtime_nested_loop_join(
        &TableQuery::new("L"),
        &[jrec("l_id", Value::Integer(7))],
        None,
        None,
        &jfield("l_id"),
        &[jrec("r_val", Value::text("hello"))],
        None,
        None,
        &jfield("l_id"),
        JoinType::LeftOuter,
    )
    .unwrap();
    assert_eq!(nl.len(), 1);
    assert_eq!(nl[0].get("l_id"), Some(&Value::Integer(7)));
}

#[test]
fn indexed_join_borrowed_candidate_list_matches_hash_join() {
    let (l, r) = (jrecs_i("k", &[1, 1, 2, 3]), jrecs_i("k", &[1, 1, 2, 4]));
    let (tq, f) = (TableQuery::new("L"), jfield("k"));
    let idx_in =
        execute_runtime_indexed_join(&tq, &l, None, None, &f, &r, None, None, &f, JoinType::Inner)
            .expect("idx");
    let hash_in =
        execute_runtime_hash_join(&tq, &l, None, None, &f, &r, None, None, &f, JoinType::Inner)
            .expect("hash");
    assert_eq!(idx_in.len(), 5);
    assert_eq!(idx_in.len(), hash_in.len());
    assert_eq!(indexed_count(&l, &r, "k", "k", JoinType::LeftOuter), 6);
}

#[test]
fn typed_join_key_classes_are_disjoint_namespaces() {
    assert_ne!(
        runtime_join_lookup_key(&Value::Integer(1)),
        runtime_join_lookup_key(&Value::text("1"))
    );
    assert_ne!(
        runtime_join_lookup_key(&Value::Boolean(true)),
        runtime_join_lookup_key(&Value::text("true"))
    );
    assert_eq!(
        runtime_join_lookup_key(&Value::Integer(2)),
        runtime_join_lookup_key(&Value::Float(2.0))
    );
    assert_eq!(
        runtime_join_lookup_key(&Value::Integer(2)),
        Some(RuntimeJoinKey::Number(2.0f64.to_bits()))
    );
    assert_eq!(runtime_join_lookup_key(&Value::Null), None);
}

#[test]
fn typed_identity_key_matches_numeric_to_reference_suffix() {
    assert!(runtime_join_lookup_keys(&Value::Integer(2))
        .contains(&RuntimeJoinKey::Identity("2".into())));
    assert!(runtime_join_lookup_keys(&Value::NodeRef("svc:2".into()))
        .contains(&RuntimeJoinKey::Identity("2".into())));
}

#[test]
fn indexed_join_integer_inner_matches_reference() {
    assert_eq!(
        indexed_count(
            &jrecs_i("k", &[1, 2, 3]),
            &jrecs_i("k", &[2, 3, 4]),
            "k",
            "k",
            JoinType::Inner
        ),
        2
    );
}

#[test]
fn indexed_join_text_inner_matches_reference() {
    assert_eq!(
        indexed_count(
            &jrecs_t("name", &["alice", "bob", "carol"]),
            &jrecs_t("name", &["bob", "dave", "carol"]),
            "name",
            "name",
            JoinType::Inner
        ),
        2
    );
}

#[test]
fn indexed_join_mixed_int_float_inner() {
    assert_eq!(
        indexed_count(
            &jrecs_i("k", &[2, 3]),
            &[jrec("k", Value::Float(2.0)), jrec("k", Value::Float(4.0))],
            "k",
            "k",
            JoinType::Inner
        ),
        1
    );
}

#[test]
fn indexed_join_duplicate_key_many_to_many() {
    assert_eq!(
        indexed_count(
            &jrecs_i("k", &[1, 1]),
            &jrecs_i("k", &[1, 1]),
            "k",
            "k",
            JoinType::Inner
        ),
        4
    );
}

#[test]
fn indexed_join_left_outer_pads_unmatched() {
    assert_eq!(
        indexed_count(
            &jrecs_i("k", &[1, 2]),
            &jrecs_i("k", &[1]),
            "k",
            "k",
            JoinType::LeftOuter
        ),
        2
    );
}
