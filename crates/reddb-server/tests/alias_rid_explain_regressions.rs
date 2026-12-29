//! Regression tests for Lane 1 embedded-performance fixes:
//! 1. Plain column aliases (`SELECT col AS alias`) keep using index seeks
//!    without losing aliased output names or mis-sorting `ORDER BY` collisions.
//! 2. `SELECT rid` and `SELECT rid AS <alias>` stay on index and compiled
//!    fast-path lookups without dropping or duplicating `rid`.
//! 3. `EXPLAIN` accepts bound `$N` parameters, truthfully reflects runtime
//!    projection/masking/index guards, and exposes the chosen index name.

use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;

struct AuthIdentityGuard;

impl AuthIdentityGuard {
    fn install(username: &str, role: Role) -> Self {
        set_current_auth_identity(username.to_string(), role);
        Self
    }
}

impl Drop for AuthIdentityGuard {
    fn drop(&mut self) {
        clear_current_auth_identity();
    }
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("SQL failed `{sql}`: {err:?}"))
}

fn exec_params(rt: &RedDBRuntime, sql: &str, params: &[Value]) -> RuntimeQueryResult {
    rt.execute_query_with_params(sql, params)
        .unwrap_or_else(|err| panic!("parameterized SQL failed `{sql}`: {err:?}"))
}

fn explain_ops(result: &RuntimeQueryResult) -> Vec<String> {
    result
        .result
        .records
        .iter()
        .filter_map(|rec| rec.get("op").and_then(Value::as_text).map(str::to_owned))
        .collect()
}

fn explain_seek_index(result: &RuntimeQueryResult) -> Option<String> {
    result.result.records.iter().find_map(|rec| {
        let is_seek = rec
            .get("op")
            .and_then(Value::as_text)
            .is_some_and(|op| op == "index_seek");
        is_seek
            .then(|| rec.get("index").and_then(Value::as_text).map(str::to_owned))
            .flatten()
    })
}

fn rid_u64(value: Option<&Value>, label: &str) -> u64 {
    match value {
        Some(Value::UnsignedInteger(n)) => *n,
        Some(Value::Integer(n)) => {
            u64::try_from(*n).expect("invariant: row rid must be non-negative")
        }
        other => panic!("expected numeric `{label}`, got {other:?}"),
    }
}

fn seed_turn_items(rt: &RedDBRuntime, row_count: usize) {
    exec(
        rt,
        "CREATE TABLE turn_items (\
            turn_item_id TEXT PRIMARY KEY, \
            thread_ord_key TEXT, \
            payload TEXT\
        )",
    );
    exec(
        rt,
        "CREATE INDEX idx_turn_items_ord ON turn_items (thread_ord_key) USING BTREE",
    );
    for base in (0..row_count).step_by(250) {
        let end = (base + 250).min(row_count);
        let values = (base..end)
            .map(|i| {
                format!(
                    "('item-{i:06}', 't001:{i:06}', 'payload-body-for-row-{i:06}-padding-text')"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        exec(
            rt,
            &format!(
                "INSERT INTO turn_items (turn_item_id, thread_ord_key, payload) VALUES {values}"
            ),
        );
    }
}

#[test]
fn btree_range_with_aliases_and_rid_uses_index_seek_without_limit() {
    const ROW_COUNT: usize = 5_200;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("turn_items_paged.rdb");
    let options = RedDBOptions::persistent(&path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    let rt = RedDBRuntime::with_options(options).expect("persistent runtime");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    seed_turn_items(&rt, ROW_COUNT);
    rt.checkpoint().expect("checkpoint paged btree");

    let lo = Value::text("t001:004100");
    let hi = Value::text("t001:004114");
    let range_sql = "SELECT rid AS rowid, turn_item_id AS item_id, thread_ord_key AS ord_key \
                     FROM turn_items \
                     WHERE thread_ord_key >= $1 AND thread_ord_key <= $2 \
                     ORDER BY thread_ord_key";

    // EXPLAIN with bound parameters must succeed and report index_seek with exact index name.
    let explain = exec_params(
        &rt,
        &format!("EXPLAIN {range_sql}"),
        &[lo.clone(), hi.clone()],
    );
    assert!(
        explain_ops(&explain).iter().any(|op| op == "index_seek"),
        "expected index_seek for aliased BTREE range query, got {:?}",
        explain_ops(&explain)
    );
    assert_eq!(
        explain_seek_index(&explain).as_deref(),
        Some("idx_turn_items_ord"),
        "EXPLAIN must expose chosen BTREE index name"
    );
    assert!(
        explain.result.columns.iter().any(|col| col == "index"),
        "EXPLAIN columns should include `index`: {:?}",
        explain.result.columns
    );

    // Execute the aliased + rid range query without LIMIT and verify page reads
    // stay far below a full table scan on the 5,200-row paged table.
    let (res, indexed_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
        exec_params(&rt, range_sql, &[lo.clone(), hi.clone()])
    });
    assert_eq!(res.result.columns, vec!["rowid", "item_id", "ord_key"]);
    assert_eq!(res.result.records.len(), 15);

    let baseline = exec_params(
        &rt,
        "SELECT rid, turn_item_id, thread_ord_key \
         FROM turn_items \
         WHERE thread_ord_key >= $1 AND thread_ord_key <= $2 \
         ORDER BY thread_ord_key",
        &[lo.clone(), hi.clone()],
    );
    assert_eq!(baseline.result.records.len(), 15);

    for (offset, (aliased_row, base_row)) in res
        .result
        .records
        .iter()
        .zip(baseline.result.records.iter())
        .enumerate()
    {
        let idx = 4_100 + offset;
        let expected_id = format!("item-{idx:06}");
        let expected_ord = format!("t001:{idx:06}");
        let expected_rid = rid_u64(base_row.get("rid"), "rid");
        assert_eq!(rid_u64(aliased_row.get("rowid"), "rowid"), expected_rid);
        assert_eq!(
            aliased_row.get("item_id"),
            Some(&Value::text(expected_id.as_str()))
        );
        assert_eq!(
            aliased_row.get("ord_key"),
            Some(&Value::text(expected_ord.as_str()))
        );
        // Unaliased source column names must not leak into aliased output records.
        assert!(aliased_row.get("turn_item_id").is_none());
        assert!(aliased_row.get("thread_ord_key").is_none());
    }

    // Compare page reads against a genuine unindexed full-table scan.
    let (_, full_scan_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
        exec_params(
            &rt,
            "SELECT turn_item_id FROM turn_items WHERE payload = $1",
            &[Value::text("payload-body-for-row-004100-padding-text")],
        )
    });
    assert!(
        indexed_metrics.logical_page_reads < full_scan_metrics.logical_page_reads,
        "aliased BTREE range scan should touch fewer pages than full scan: indexed={} full={}",
        indexed_metrics.logical_page_reads,
        full_scan_metrics.logical_page_reads
    );
}

#[test]
fn indexed_in_and_point_lookups_preserve_rid_and_rid_alias() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    seed_turn_items(&rt, 1_000);

    // Update one target row so its physical EntityId diverges from its logical_id.
    exec(
        &rt,
        "UPDATE turn_items SET payload = 'updated' WHERE turn_item_id = 'item-000500'",
    );

    let targets = [
        Value::text("item-000010"),
        Value::text("item-000500"),
        Value::text("item-000999"),
    ];

    // 1. Indexed `WHERE turn_item_id IN (...)` with `SELECT rid AS rowid` (no LIMIT).
    let in_sql = "SELECT rid AS rowid, turn_item_id \
                  FROM turn_items \
                  WHERE turn_item_id IN ($1, $2, $3)";
    let in_explain = exec_params(&rt, &format!("EXPLAIN {in_sql}"), &targets);
    assert!(
        explain_ops(&in_explain).iter().any(|op| op == "index_seek"),
        "IN lookup with rid alias should use index_seek, got {:?}",
        explain_ops(&in_explain)
    );
    assert!(
        explain_seek_index(&in_explain).is_some(),
        "EXPLAIN for IN lookup must report chosen index name"
    );

    let in_res = exec_params(&rt, in_sql, &targets);
    assert_eq!(in_res.result.columns, vec!["rowid", "turn_item_id"]);
    assert_eq!(in_res.result.records.len(), 3);

    // 2. Compiled FastPointLookupPlan with `SELECT rid` AND `SELECT rid AS rowid`.
    for target in &targets {
        let bare = exec_params(
            &rt,
            "SELECT rid, turn_item_id FROM turn_items WHERE turn_item_id = $1",
            std::slice::from_ref(target),
        );
        assert_eq!(bare.result.columns, vec!["rid", "turn_item_id"]);
        assert_eq!(bare.result.records.len(), 1);
        let bare_row = &bare.result.records[0];
        let rid_field_count = bare_row
            .iter_fields()
            .filter(|(name, _)| name.as_ref() == "rid")
            .count();
        assert_eq!(
            rid_field_count, 1,
            "SELECT rid must not emit duplicate `rid` fields in columnar schema"
        );
        let expected_rid = rid_u64(bare_row.get("rid"), "rid");
        assert_eq!(bare_row.get("turn_item_id"), Some(target));

        let aliased = exec_params(
            &rt,
            "SELECT rid AS rowid, turn_item_id FROM turn_items WHERE turn_item_id = $1",
            std::slice::from_ref(target),
        );
        assert_eq!(aliased.result.columns, vec!["rowid", "turn_item_id"]);
        assert_eq!(aliased.result.records.len(), 1);
        assert_eq!(
            rid_u64(aliased.result.records[0].get("rowid"), "rowid"),
            expected_rid
        );
        assert_eq!(aliased.result.records[0].get("turn_item_id"), Some(target));

        // Verify the IN lookup row returned the exact same stable logical_id.
        let matching_in = in_res
            .result
            .records
            .iter()
            .find(|rec| rec.get("turn_item_id") == Some(target))
            .expect("target row must appear in IN result");
        assert_eq!(rid_u64(matching_in.get("rowid"), "rowid"), expected_rid);

        // Aliasing a non-rid column TO `rid` must not be clobbered by envelope rid.
        let shadowed = exec_params(
            &rt,
            "SELECT turn_item_id AS rid FROM turn_items WHERE turn_item_id = $1",
            std::slice::from_ref(target),
        );
        assert_eq!(shadowed.result.columns, vec!["rid"]);
        assert_eq!(shadowed.result.records.len(), 1);
        assert_eq!(shadowed.result.records[0].get("rid"), Some(target));
    }

    // 3. Document collection FastPointLookupPlan with `SELECT rid` and `SELECT rid AS rowid`.
    exec(&rt, "CREATE DOCUMENT docs");
    exec(&rt, "CREATE UNIQUE INDEX idx_docs_slug ON docs (slug)");
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"slug":"alpha","title":"First"})"#,
    );
    let doc_bare = exec_params(
        &rt,
        "SELECT rid, title FROM docs WHERE slug = $1",
        &[Value::text("alpha")],
    );
    assert_eq!(doc_bare.result.columns, vec!["rid", "title"]);
    assert_eq!(doc_bare.result.records.len(), 1);
    let doc_rid = rid_u64(doc_bare.result.records[0].get("rid"), "rid");
    assert_eq!(
        doc_bare.result.records[0].get("title"),
        Some(&Value::text("First"))
    );
    let doc_alias = exec_params(
        &rt,
        "SELECT rid AS rowid, title FROM docs WHERE slug = $1",
        &[Value::text("alpha")],
    );
    assert_eq!(doc_alias.result.columns, vec!["rowid", "title"]);
    assert_eq!(doc_alias.result.records.len(), 1);
    assert_eq!(
        rid_u64(doc_alias.result.records[0].get("rowid"), "rowid"),
        doc_rid
    );

    // 4. FastRangeLimitPlan (`WHERE eq = $1 AND score BETWEEN $2 AND $3 ORDER BY score DESC LIMIT N`).
    exec(
        &rt,
        "CREATE TABLE scores (tenant_key TEXT, score INT, label TEXT)",
    );
    exec(
        &rt,
        "CREATE INDEX idx_scores_tenant_score ON scores (tenant_key, score) USING BTREE",
    );
    for score in 1..=20 {
        exec(
            &rt,
            &format!(
                "INSERT INTO scores (tenant_key, score, label) VALUES ('t1', {score}, 's{score}')"
            ),
        );
    }
    let top_scores = exec_params(
        &rt,
        "SELECT rid AS rowid, score, label FROM scores \
         WHERE tenant_key = $1 AND score BETWEEN $2 AND $3 \
         ORDER BY score DESC LIMIT 3",
        &[Value::text("t1"), Value::Integer(5), Value::Integer(15)],
    );
    assert_eq!(top_scores.result.columns, vec!["rowid", "score", "label"]);
    assert_eq!(top_scores.result.records.len(), 3);
    let returned_scores: Vec<i64> = top_scores
        .result
        .records
        .iter()
        .map(|rec| {
            rec.get("score")
                .and_then(Value::as_integer)
                .expect("integer score")
        })
        .collect();
    assert_eq!(returned_scores, vec![15, 14, 13]);
    for rec in &top_scores.result.records {
        assert!(rid_u64(rec.get("rowid"), "rowid") > 0);
    }
}

#[test]
fn order_by_alias_vs_base_column_collision_semantics() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    exec(&rt, "CREATE TABLE collision (id INT, a INT, b INT)");
    exec(
        &rt,
        "CREATE INDEX idx_collision_a ON collision (a) USING BTREE",
    );
    // `a` increases with `id`, while `b` strictly decreases with `id`.
    for id in 1..=40 {
        let a = id;
        let b = 100 - id;
        exec(
            &rt,
            &format!("INSERT INTO collision (id, a, b) VALUES ({id}, {a}, {b})"),
        );
    }

    // 1. Unqualified `ORDER BY a` resolves to output alias `b AS a` (descending id).
    let by_alias = exec(
        &rt,
        "SELECT b AS a, id FROM collision WHERE a >= 10 AND a <= 15 ORDER BY a",
    );
    assert_eq!(by_alias.result.columns, vec!["a", "id"]);
    let alias_ids: Vec<i64> = by_alias
        .result
        .records
        .iter()
        .map(|r| r.get("id").and_then(Value::as_integer).expect("id"))
        .collect();
    assert_eq!(alias_ids, vec![15, 14, 13, 12, 11, 10]);

    // 2. Qualified `ORDER BY collision.a` sorts by base column `a` (ascending id).
    let by_base = exec(
        &rt,
        "SELECT b AS a, id FROM collision WHERE a >= 10 AND a <= 15 ORDER BY collision.a",
    );
    assert_eq!(by_base.result.columns, vec!["a", "id"]);
    let base_ids: Vec<i64> = by_base
        .result
        .records
        .iter()
        .map(|r| r.get("id").and_then(Value::as_integer).expect("id"))
        .collect();
    assert_eq!(base_ids, vec![10, 11, 12, 13, 14, 15]);
    assert_eq!(
        by_base.result.records[0].get("a"),
        Some(&Value::Integer(90))
    );

    // 3. Shadowed alias WITH `LIMIT` must sort by alias `b` before applying `LIMIT`.
    let by_alias_limit = exec(
        &rt,
        "SELECT b AS a, id FROM collision WHERE a >= 10 AND a <= 15 ORDER BY a LIMIT 3",
    );
    let alias_limit_ids: Vec<i64> = by_alias_limit
        .result
        .records
        .iter()
        .map(|r| r.get("id").and_then(Value::as_integer).expect("id"))
        .collect();
    assert_eq!(alias_limit_ids, vec![15, 14, 13]);

    // 4. Qualified base column WITH `LIMIT` sorts by `collision.a` before `LIMIT`.
    let by_base_limit = exec(
        &rt,
        "SELECT b AS a, id FROM collision WHERE a >= 10 AND a <= 15 ORDER BY collision.a LIMIT 3",
    );
    let base_limit_ids: Vec<i64> = by_base_limit
        .result
        .records
        .iter()
        .map(|r| r.get("id").and_then(Value::as_integer).expect("id"))
        .collect();
    assert_eq!(base_limit_ids, vec![10, 11, 12]);

    // 5. Non-colliding output alias (`a AS sort_code`) sorts accurately and uses index_seek.
    let non_colliding_sql =
        "SELECT a AS sort_code, id FROM collision WHERE a >= 10 AND a <= 13 ORDER BY sort_code";
    let explain = exec(&rt, &format!("EXPLAIN {non_colliding_sql}"));
    assert_eq!(
        explain_seek_index(&explain).as_deref(),
        Some("idx_collision_a")
    );
    let non_colliding = exec(&rt, non_colliding_sql);
    assert_eq!(non_colliding.result.columns, vec!["sort_code", "id"]);
    let codes: Vec<i64> = non_colliding
        .result
        .records
        .iter()
        .map(|r| {
            r.get("sort_code")
                .and_then(Value::as_integer)
                .expect("code")
        })
        .collect();
    assert_eq!(codes, vec![10, 11, 12, 13]);
}

#[test]
fn alias_guard_preserves_quoted_literals_rid_rls_masking_and_document_paths() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");

    // 1. Historical commits cfcff0437c / 4ae5c4f50b: quoted column alias vs literal alias.
    exec(
        &rt,
        "CREATE TABLE labels (first_label TEXT, second_label TEXT)",
    );
    exec(&rt, "CREATE INDEX idx_labels_first ON labels (first_label)");
    exec(
        &rt,
        "INSERT INTO labels (first_label, second_label) VALUES ('left', 'right')",
    );
    let quoted_col = exec(
        &rt,
        r#"SELECT "first_label" AS value FROM labels WHERE first_label = 'left'"#,
    );
    assert_eq!(quoted_col.result.columns, vec!["value"]);
    assert_eq!(
        quoted_col.result.records[0].get("value"),
        Some(&Value::text("left"))
    );
    let literal_alias = exec(
        &rt,
        r#"SELECT 'first_label' AS value FROM labels WHERE first_label = 'left'"#,
    );
    assert_eq!(
        literal_alias.result.records[0].get("value"),
        Some(&Value::text("first_label"))
    );

    // 2. Direct `WHERE rid = N` with ORDER BY / DISTINCT must still apply aliases.
    let label_rid = rid_u64(
        exec(&rt, "SELECT rid FROM labels WHERE first_label = 'left'")
            .result
            .records[0]
            .get("rid"),
        "rid",
    );
    let rid_ordered = exec(
        &rt,
        &format!(
            "SELECT first_label AS renamed FROM labels WHERE rid = {label_rid} ORDER BY first_label"
        ),
    );
    assert_eq!(rid_ordered.result.columns, vec!["renamed"]);
    assert_eq!(rid_ordered.result.records.len(), 1);
    assert_eq!(
        rid_ordered.result.records[0].get("renamed"),
        Some(&Value::text("left"))
    );

    // 3. Document-path projection (`body.level AS severity`) keeps working accurately.
    exec(&rt, "CREATE DOCUMENT events");
    exec(
        &rt,
        r#"INSERT INTO events DOCUMENT VALUES ({"level":"warn","service":{"tier":"edge"}})"#,
    );
    let doc_path = exec(
        &rt,
        "SELECT body.level AS severity FROM events WHERE body.service.tier = 'edge'",
    );
    assert_eq!(doc_path.result.columns, vec!["severity"]);
    assert_eq!(doc_path.result.records.len(), 1);
    assert_eq!(
        doc_path.result.records[0].get("severity"),
        Some(&Value::text("warn"))
    );

    // 4. RLS must still filter hidden rows when aliases and rid use an index.
    exec(&rt, "CREATE TABLE scoped (id INT, owner TEXT, note TEXT)");
    exec(&rt, "CREATE INDEX idx_scoped_id ON scoped (id) USING BTREE");
    exec(
        &rt,
        "INSERT INTO scoped (id, owner, note) VALUES (1, 'alice', 'ok'), (2, 'bob', 'secret')",
    );
    exec(
        &rt,
        "CREATE POLICY only_alice ON scoped FOR SELECT USING (owner = 'alice')",
    );
    exec(&rt, "ALTER TABLE scoped ENABLE ROW LEVEL SECURITY");
    let rls_rows = exec(
        &rt,
        "SELECT rid AS rowid, note AS visible_note FROM scoped WHERE id >= 1 AND id <= 2 ORDER BY id",
    );
    assert_eq!(rls_rows.result.records.len(), 1);
    assert_eq!(
        rls_rows.result.records[0].get("visible_note"),
        Some(&Value::text("ok"))
    );

    // 5. Masking must remain active on aliased indexed reads and disable raw index EXPLAIN.
    exec(
        &rt,
        "CREATE TABLE secrets_tbl (id INT, email TEXT MASKED WITH EMAIL)",
    );
    exec(&rt, "CREATE INDEX idx_secrets_email ON secrets_tbl (email)");
    exec(
        &rt,
        "INSERT INTO secrets_tbl (id, email) VALUES (1, 'alice@example.com')",
    );
    let _reader = AuthIdentityGuard::install("reader", Role::Read);
    let masked_explain = exec_params(
        &rt,
        "EXPLAIN SELECT id AS user_id, email AS masked_email FROM secrets_tbl WHERE email = $1",
        &[Value::text("alice@example.com")],
    );
    assert!(
        !explain_ops(&masked_explain)
            .iter()
            .any(|op| op == "index_seek"),
        "predicate on masked column must not claim index_seek: {:?}",
        explain_ops(&masked_explain)
    );
    let masked_rows = exec(
        &rt,
        "SELECT id AS user_id, email AS masked_email FROM secrets_tbl WHERE id = 1",
    );
    assert_eq!(masked_rows.result.records.len(), 1);
    assert_ne!(
        masked_rows.result.records[0].get("masked_email"),
        Some(&Value::text("alice@example.com"))
    );
}

#[test]
fn explain_binds_parameters_reports_index_name_and_is_truthful_on_guards() {
    let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
    exec(&rt, "CREATE TABLE users (id INT, email TEXT, bio TEXT)");
    exec(&rt, "CREATE INDEX idx_users_email ON users (email)");
    exec(
        &rt,
        "CREATE INDEX idx_users_id_btree ON users (id) USING BTREE",
    );
    exec(
        &rt,
        "INSERT INTO users (id, email, bio) VALUES (1, 'a@x', 'first'), (2, 'b@x', 'second')",
    );

    // 1. Direct `execute_query_with_params` with `$1` must NOT fail with arity 0 vs 1.
    let explain = exec_params(
        &rt,
        "EXPLAIN SELECT id AS user_id FROM users WHERE email = $1",
        &[Value::text("a@x")],
    );
    assert!(
        explain_ops(&explain).iter().any(|op| op == "index_seek"),
        "expected index_seek, got {:?}",
        explain_ops(&explain)
    );
    assert_eq!(
        explain_seek_index(&explain).as_deref(),
        Some("idx_users_email")
    );

    // 2. Direct Rust `explain_query_with_params` and PreparedRegistry both work with `$1`.
    let raw_explain = rt
        .explain_query_with_params(
            "SELECT id AS user_id FROM users WHERE email = $1",
            &[Value::text("a@x")],
        )
        .expect("explain_query_with_params");
    assert_eq!(raw_explain.statement, "table");

    let prepared = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&rt, &prepared);
    let prep = prepared
        .prepare(&rt, "EXPLAIN SELECT id FROM users WHERE email = $1")
        .expect("prepare EXPLAIN with $1");
    assert_eq!(prep.parameter_count, 1);
    let prep_explain = executor
        .execute(QueryRequest::prepared(
            prep.id,
            vec![ParamValue::Text("a@x".to_string())],
        ))
        .expect("execute prepared EXPLAIN with $1");
    assert_eq!(
        prep_explain.result.records.iter().find_map(|rec| {
            (rec.get("op").and_then(Value::as_text) == Some("index_seek"))
                .then(|| rec.get("index").and_then(Value::as_text))
                .flatten()
        }),
        Some("idx_users_email")
    );

    // 3. Wrong arity on parameterized EXPLAIN must still fail cleanly.
    let bad_arity = rt.execute_query_with_params(
        "EXPLAIN SELECT id FROM users WHERE email = $1",
        &[Value::text("a@x"), Value::text("extra")],
    );
    assert!(
        bad_arity.is_err(),
        "extra parameter on EXPLAIN must return an arity error"
    );

    // 4. Runtime projection (`UPPER(...)`) forces a full table scan -> EXPLAIN must NOT
    //    report `index_seek` even though `idx_users_email` and `idx_users_id_btree` exist.
    let computed_explain = exec_params(
        &rt,
        "EXPLAIN SELECT UPPER(email) AS upper_email FROM users WHERE email = $1",
        &[Value::text("a@x")],
    );
    let computed_ops = explain_ops(&computed_explain);
    assert!(
        computed_ops.iter().any(|op| op == "table_scan"),
        "runtime projection must plan table_scan, got {computed_ops:?}"
    );
    assert!(
        !computed_ops.iter().any(|op| op == "index_seek"),
        "runtime projection must NOT falsely report index_seek, got {computed_ops:?}"
    );
    assert_eq!(explain_seek_index(&computed_explain), None);

    // 5. Unindexed predicate on a table with a BTREE index on another column must report
    //    `table_scan`, NOT `index_seek`.
    let unindexed_explain = exec_params(
        &rt,
        "EXPLAIN SELECT id FROM users WHERE bio = $1",
        &[Value::text("first")],
    );
    let unindexed_ops = explain_ops(&unindexed_explain);
    assert!(
        unindexed_ops.iter().any(|op| op == "table_scan"),
        "unindexed predicate must report table_scan, got {unindexed_ops:?}"
    );
    assert!(
        !unindexed_ops.iter().any(|op| op == "index_seek"),
        "unindexed predicate must not report index_seek, got {unindexed_ops:?}"
    );

    // 6. Plain table without any matching index keeps exact 5-column EXPLAIN contract.
    exec(&rt, "CREATE TABLE plain_hosts (id INT, os TEXT)");
    exec(&rt, "INSERT INTO plain_hosts (id, os) VALUES (1, 'Linux')");
    let plain_explain = exec(&rt, "EXPLAIN SELECT * FROM plain_hosts WHERE os = 'Linux'");
    assert_eq!(
        plain_explain.result.columns,
        vec!["op", "source", "estimated_rows", "estimated_cost", "depth"]
    );
}
