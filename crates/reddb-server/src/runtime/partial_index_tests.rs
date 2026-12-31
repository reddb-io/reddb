//! End-to-end integration tests for Wave 3: Partial Indexes (`CREATE INDEX ... WHERE <predicate>`).

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::Arc;

use reddb_types::{value_to_canonical_key, Value};
use sha2::{Digest, Sha256};

use super::execution_context::{clear_current_connection_id, set_current_connection_id};
use super::index_store::{IndexMethodKind, RegisteredIndex};
use super::masking::tests::{as_user, setup_auth_runtime};
use super::paged_btree_index::ordered_identity;
use super::paged_hash_index::projection_identity;
use super::partial_index::CompiledIndexPredicate;
use super::RedDBRuntime;
use crate::auth::enforcement_mode::PolicyEnforcementMode;
use crate::auth::policies::Policy;
use crate::auth::store::PrincipalRef;
use crate::auth::{Role, UserId};
use crate::replication::logical::ReplicatedIndexSpec;
use crate::storage::EntityId;
use crate::RedDBOptions;

struct ConnGuard;
impl Drop for ConnGuard {
    fn drop(&mut self) {
        clear_current_connection_id();
    }
}

fn open_persistent(path: PathBuf) -> RedDBRuntime {
    let mut rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open persistent");
    rt.stop_background_tasks_for_test();
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    rt
}

fn open_memory() -> RedDBRuntime {
    let mut rt = RedDBRuntime::mem();
    rt.stop_background_tasks_for_test();
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    rt
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("expected success for `{sql}`, got: {err}"));
}

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    match rt.execute_query(sql) {
        Ok(res) => panic!(
            "expected error for `{sql}`, but succeeded with {} rows",
            res.result.records.len()
        ),
        Err(err) => err.to_string(),
    }
}

fn query_ids(rt: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let res = rt
        .execute_query(sql)
        .unwrap_or_else(|err| panic!("query `{sql}` failed: {err}"));
    let mut ids: Vec<i64> = res
        .result
        .records
        .iter()
        .map(|rec| match rec.get("id") {
            Some(Value::Integer(id)) => *id,
            other => panic!("expected integer id in `{sql}`, got {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn query_scalar_i64(rt: &RedDBRuntime, sql: &str) -> i64 {
    let res = rt
        .execute_query(sql)
        .unwrap_or_else(|err| panic!("scalar query `{sql}` failed: {err}"));
    assert_eq!(res.result.records.len(), 1, "expected 1 row for `{sql}`");
    let (_, value) = res.result.records[0]
        .iter_fields()
        .next()
        .expect("at least one column");
    match value {
        Value::Integer(n) | Value::BigInt(n) => *n,
        Value::UnsignedInteger(n) => i64::try_from(*n).expect("u64 fits i64"),
        other => panic!("expected integer scalar for `{sql}`, got {other:?}"),
    }
}

fn parse_table_filter(rt: &RedDBRuntime, sql: &str) -> reddb_rql::ast::Filter {
    let parsed = reddb_rql::parser::parse(sql).expect("parse select");
    let reddb_rql::ast::QueryExpr::Table(tq) = parsed.query else {
        panic!("expected table query: {sql}");
    };
    super::query_exec::bound_table_filter(&rt.db(), &tq).expect("expected WHERE filter")
}

// ============================================================================
// Suite 1: DDL Validation, Security/Masking, Schema Evolution, Identity & Rendering
// ============================================================================

#[test]
fn ddl_validation_rejects_impure_virtual_system_strict_and_unsupported_methods() {
    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE items (
            id INTEGER PRIMARY KEY,
            status TEXT,
            deleted_at INTEGER,
            price INTEGER,
            vcol INTEGER GENERATED ALWAYS AS (price * 2) VIRTUAL,
            scol INTEGER GENERATED ALWAYS AS (price * 2) STORED
        ) STRICT",
    );

    let invalid_cases = [
        // Volatile functions
        "CREATE INDEX idx_now ON items (price) WHERE deleted_at < NOW()",
        "CREATE INDEX idx_ts ON items (price) WHERE deleted_at < CURRENT_TIMESTAMP()",
        "CREATE INDEX idx_rand ON items (price) WHERE RANDOM() > 0.5",
        "CREATE INDEX idx_uuid ON items (price) WHERE status = UUID_V4()",
        // Subquery
        "CREATE INDEX idx_sub ON items (price) WHERE id IN (SELECT id FROM items)",
        // Parameters
        "CREATE INDEX idx_param ON items (price) WHERE price > $1",
        // Aggregates & window functions
        "CREATE INDEX idx_agg ON items (price) WHERE COUNT(id) > 0",
        "CREATE INDEX idx_win ON items (price) WHERE ROW_NUMBER() OVER () = 1",
        // Virtual generated column
        "CREATE INDEX idx_virt ON items (price) WHERE vcol > 10",
        // System envelope columns
        "CREATE INDEX idx_rid ON items (price) WHERE rid > 0",
        "CREATE INDEX idx_rtenant ON items (price) WHERE rtenant = 't1'",
        "CREATE INDEX idx_xmin ON items (price) WHERE _xmin > 0",
        // Undeclared column on strict table
        "CREATE INDEX idx_missing ON items (price) WHERE nonexistent_col IS NULL",
        // Unsupported index methods for partial indexes
        "CREATE INDEX idx_bmp ON items (status) USING BITMAP WHERE deleted_at IS NULL",
        "CREATE INDEX idx_cron ON items (status) USING CRON WHERE deleted_at IS NULL",
        "CREATE INDEX idx_h3 ON items (status) USING H3 WHERE deleted_at IS NULL",
    ];
    for sql in invalid_cases {
        let err = exec_err(&rt, sql);
        assert!(!err.is_empty(), "expected non-empty error for `{sql}`");
    }

    // Valid partial indexes: BTREE, HASH, UNIQUE, IF NOT EXISTS, STORED generated col, pure fn.
    exec(
        &rt,
        "CREATE INDEX idx_valid_btree ON items (price) WHERE deleted_at IS NULL",
    );
    exec(
        &rt,
        "CREATE INDEX IF NOT EXISTS idx_valid_btree ON items (price) WHERE deleted_at IS NULL",
    );
    exec(
        &rt,
        "CREATE INDEX idx_valid_hash ON items (status) USING HASH WHERE LOWER(status) = 'active'",
    );
    exec(
        &rt,
        "CREATE UNIQUE INDEX idx_valid_stored ON items (price) WHERE scol > 10",
    );
}

#[test]
fn show_create_table_and_dump_definition_render_partial_where_and_round_trip() {
    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE threads (
            id INTEGER PRIMARY KEY,
            email TEXT,
            updated_at INTEGER,
            deleted_at INTEGER,
            archived_at INTEGER
        )",
    );
    exec(
        &rt,
        "CREATE INDEX idx_active_threads ON threads (updated_at, id) WHERE deleted_at IS NULL AND archived_at IS NULL",
    );
    exec(
        &rt,
        "CREATE UNIQUE INDEX uq_active_email ON threads (email) USING HASH WHERE deleted_at IS NULL",
    );

    let def = rt
        .dump_definition("threads")
        .expect("dump_definition")
        .expect("table exists");
    let script = def.to_script();
    assert!(
        script.contains("WHERE deleted_at IS NULL AND archived_at IS NULL"),
        "dump script missing btree partial predicate: {script}"
    );
    assert!(
        script.contains("WHERE deleted_at IS NULL"),
        "dump script missing hash unique partial predicate: {script}"
    );

    let show = rt
        .execute_query("SHOW CREATE TABLE threads")
        .expect("SHOW CREATE TABLE");
    let rendered = format!("{:?}", show.result.records);
    assert!(
        rendered.contains("WHERE deleted_at IS NULL AND archived_at IS NULL"),
        "SHOW CREATE TABLE missing predicate: {rendered}"
    );

    // Round-trip every dumped statement onto a fresh runtime.
    let rt2 = open_memory();
    for stmt in &def.statements {
        exec(&rt2, stmt);
    }
    let idx_list = rt2.index_store_ref().list_indices("threads");
    let active = idx_list
        .iter()
        .find(|i| i.name == "idx_active_threads")
        .expect("round-tripped btree partial index");
    assert_eq!(
        active.predicate_sql(),
        Some("deleted_at IS NULL AND archived_at IS NULL")
    );
    let uq = idx_list
        .iter()
        .find(|i| i.name == "uq_active_email")
        .expect("round-tripped hash unique partial index");
    assert!(uq.unique);
    assert_eq!(uq.predicate_sql(), Some("deleted_at IS NULL"));
}

#[test]
fn rbac_and_masking_reject_partial_index_on_masked_predicate_column() {
    let (rt, auth) = setup_auth_runtime();
    as_user("admin", Role::Admin, || {
        exec(
            &rt,
            "CREATE TABLE accounts (
                id INTEGER PRIMARY KEY,
                label TEXT,
                ssn TEXT MASKED WITH REDACT,
                secret_flag INTEGER
            )",
        );
    });
    let policy_json = r#"{
        "id": "writer-policy",
        "version": 1,
        "statements": [
            {"effect": "allow", "actions": ["*"], "resources": ["*"]},
            {"effect": "deny", "actions": ["select"], "resources": ["column:accounts.secret_flag"]}
        ]
    }"#;
    auth.put_policy(Policy::from_json_str(policy_json).expect("policy json"))
        .expect("put_policy");
    auth.attach_policy(
        PrincipalRef::User(UserId::platform("writer")),
        "writer-policy",
    )
    .expect("attach_policy");
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);

    // Masked predicate column MUST be rejected for BOTH non-unique and unique partial indexes!
    let err_non_unique = as_user("writer", Role::Write, || {
        exec_err(
            &rt,
            "CREATE INDEX idx_leak_non_uniq ON accounts (label) WHERE ssn IS NOT NULL",
        )
    });
    assert!(
        err_non_unique.contains("masked") || err_non_unique.contains("permission denied"),
        "unexpected error for non-unique masked predicate: {err_non_unique}"
    );

    let err_unique = as_user("writer", Role::Write, || {
        exec_err(
            &rt,
            "CREATE UNIQUE INDEX idx_leak_uniq ON accounts (label) WHERE ssn IS NOT NULL",
        )
    });
    assert!(
        err_unique.contains("masked") || err_unique.contains("permission denied"),
        "unexpected error for unique masked predicate: {err_unique}"
    );

    // Denied column (column:accounts.secret_flag) MUST also be rejected in predicate!
    let err_unreadable = as_user("writer", Role::Write, || {
        exec_err(
            &rt,
            "CREATE INDEX idx_leak_unreadable ON accounts (label) WHERE secret_flag = 1",
        )
    });
    assert!(
        err_unreadable.contains("permission denied")
            || err_unreadable.contains("denied")
            || err_unreadable.contains("secret_flag"),
        "unexpected error for unreadable predicate column: {err_unreadable}"
    );

    // Admin (unmasked, full rights) can create the partial index cleanly.
    as_user("admin", Role::Admin, || {
        exec(
            &rt,
            "CREATE INDEX idx_admin_ok ON accounts (label) WHERE ssn IS NOT NULL",
        );
    });
}

#[test]
fn alter_table_drop_and_rename_column_reject_when_referenced_by_partial_predicate() {
    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, deleted_at INTEGER)",
    );
    exec(
        &rt,
        "CREATE INDEX idx_live_docs ON docs (title) WHERE deleted_at IS NULL",
    );

    let drop_err = exec_err(&rt, "ALTER TABLE docs DROP COLUMN deleted_at");
    assert!(
        drop_err.contains("idx_live_docs") && drop_err.contains("deleted_at"),
        "unexpected drop column error: {drop_err}"
    );

    let rename_err = exec_err(
        &rt,
        "ALTER TABLE docs RENAME COLUMN deleted_at TO removed_at",
    );
    assert!(
        rename_err.contains("idx_live_docs") && rename_err.contains("deleted_at"),
        "unexpected rename column error: {rename_err}"
    );

    // Once the partial index is dropped, schema evolution succeeds.
    exec(&rt, "DROP INDEX idx_live_docs ON docs");
    exec(
        &rt,
        "ALTER TABLE docs RENAME COLUMN deleted_at TO removed_at",
    );
    exec(&rt, "ALTER TABLE docs DROP COLUMN removed_at");
}

#[test]
fn secondary_index_identity_preserves_non_partial_hash_and_distinguishes_predicates() {
    let pred_a = Arc::new(
        CompiledIndexPredicate::compile_from_sql("deleted_at IS NULL", "t", None)
            .expect("compile pred_a"),
    );
    let pred_b = Arc::new(
        CompiledIndexPredicate::compile_from_sql("deleted_at IS NOT NULL", "t", None)
            .expect("compile pred_b"),
    );
    let schema = vec![
        "id".to_string(),
        "email".to_string(),
        "deleted_at".to_string(),
    ];
    let cols = vec!["email".to_string()];

    // B-tree identity
    let reg_none = RegisteredIndex {
        name: "idx_email".to_string(),
        collection: "t".to_string(),
        columns: cols.clone(),
        method: IndexMethodKind::BTree,
        unique: false,
        predicate: None,
    };
    let reg_a = RegisteredIndex {
        predicate: Some(Arc::clone(&pred_a)),
        ..reg_none.clone()
    };
    let reg_b = RegisteredIndex {
        predicate: Some(Arc::clone(&pred_b)),
        ..reg_none.clone()
    };
    let bt_none = ordered_identity(&reg_none, Some(&schema), &[], false, true);
    let bt_a = ordered_identity(&reg_a, Some(&schema), &[], false, true);
    let bt_b = ordered_identity(&reg_b, Some(&schema), &[], false, true);
    // Exact pre-partial-index Sha256 digest MUST stay byte-identical when predicate is None!
    let mut expected_bt = Sha256::new();
    let codec_v =
        crate::storage::unified::store::secondary_index::runtime_secondary_index_codec_version();
    expected_bt.update(match codec_v {
        2 => b"runtime-btree-current-ordered-v2".as_slice(),
        _ => b"runtime-btree-current-ordered-v3".as_slice(),
    });
    expected_bt.update(b"every-row-v1");
    expected_bt.update([0u8, 1u8]);
    for names in [cols.as_slice(), schema.as_slice()] {
        expected_bt.update((names.len() as u64).to_le_bytes());
        for name in names {
            expected_bt.update((name.len() as u64).to_le_bytes());
            expected_bt.update(name.as_bytes());
        }
    }
    let expected_bt_bytes: [u8; 32] = expected_bt.finalize().into();
    assert_eq!(
        bt_none.definition, expected_bt_bytes,
        "non-partial btree identity hash changed; would force rebuild on upgrade!"
    );
    assert_ne!(bt_none.definition, bt_a.definition);
    assert_ne!(bt_none.definition, bt_b.definition);
    assert_ne!(bt_a.definition, bt_b.definition);

    // Hash identity
    let h_none = projection_identity(&cols, Some(&schema), false, &[], &[], false, None);
    let mut expected_h = Sha256::new();
    expected_h.update(match codec_v {
        2 => b"runtime-current-hash-sha256-v2".as_slice(),
        _ => b"runtime-current-hash-sha256-v3".as_slice(),
    });
    expected_h.update([1u8]);
    for names in [cols.as_slice(), schema.as_slice()] {
        expected_h.update((names.len() as u64).to_le_bytes());
        for name in names {
            expected_h.update((name.len() as u64).to_le_bytes());
            expected_h.update(name.as_bytes());
        }
    }
    let expected_h_bytes: [u8; 32] = expected_h.finalize().into();
    assert_eq!(
        h_none.definition, expected_h_bytes,
        "non-partial hash identity hash changed; would force rebuild on upgrade!"
    );
    let h_a = projection_identity(
        &cols,
        Some(&schema),
        false,
        &[],
        &[],
        false,
        Some(pred_a.as_ref()),
    );
    let h_b = projection_identity(
        &cols,
        Some(&schema),
        false,
        &[],
        &[],
        false,
        Some(pred_b.as_ref()),
    );
    assert_ne!(h_none.definition, h_a.definition);
    assert_ne!(h_none.definition, h_b.definition);
    assert_ne!(h_a.definition, h_b.definition);
}

#[test]
fn logical_replication_spec_round_trips_predicate_sql_and_preserves_wire_compat() {
    // Non-partial spec MUST omit `predicate_sql` in JSON for wire backward compatibility.
    let full_spec = ReplicatedIndexSpec {
        name: "idx_full".to_string(),
        table: "events".to_string(),
        columns: vec!["kind".to_string()],
        method: "btree".to_string(),
        unique: false,
        drop: false,
        predicate_sql: None,
    };
    let full_json = serde_json::to_string(&full_spec).expect("serialize full spec");
    assert!(
        !full_json.contains("predicate_sql"),
        "non-partial spec should omit predicate_sql: {full_json}"
    );
    let decoded_legacy: ReplicatedIndexSpec = serde_json::from_str(&full_json).expect("decode");
    assert_eq!(decoded_legacy.predicate_sql, None);

    // Partial spec round-trips and replays cleanly via `apply_replicated_create_index`.
    let partial_spec = ReplicatedIndexSpec {
        name: "idx_rep_partial".to_string(),
        table: "events".to_string(),
        columns: vec!["kind".to_string()],
        method: "btree".to_string(),
        unique: false,
        drop: false,
        predicate_sql: Some("archived = false".to_string()),
    };
    let partial_json = serde_json::to_string(&partial_spec).expect("serialize partial");
    let decoded: ReplicatedIndexSpec = serde_json::from_str(&partial_json).expect("decode");
    assert_eq!(decoded.predicate_sql.as_deref(), Some("archived = false"));

    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, kind TEXT, archived BOOLEAN)",
    );
    exec(
        &rt,
        "INSERT INTO events (id, kind, archived) VALUES (1, 'a', false), (2, 'a', true)",
    );
    rt.apply_replicated_create_index(&decoded)
        .expect("replay partial index");
    let reg = rt
        .index_store_ref()
        .list_indices("events")
        .into_iter()
        .find(|i| i.name == "idx_rep_partial")
        .expect("replayed index registered");
    assert_eq!(reg.predicate_sql(), Some("archived = false"));
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM events WHERE kind = 'a' AND archived = false"
        ),
        vec![1]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM events WHERE kind = 'a'"),
        vec![1, 2]
    );
}

// ============================================================================
// Suite 2: Backfill, All 4 DML Transitions, Batch Insert, Rollback, Checkpoint & Reopen
// ============================================================================

fn verify_dml_lifecycle(persistent: bool, method: &str) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(format!("partial_dml_{method}.rdb"));
    let mut rt = if persistent {
        open_persistent(path.clone())
    } else {
        open_memory()
    };

    exec(
        &rt,
        "CREATE TABLE jobs (
            id INTEGER PRIMARY KEY,
            lane TEXT,
            weight INTEGER,
            deleted_at INTEGER
        )",
    );
    // Pre-populate rows BEFORE creating the partial index to exercise backfill.
    exec(
        &rt,
        "INSERT INTO jobs (id, lane, weight, deleted_at) VALUES
         (1, 'alpha', 10, NULL),
         (2, 'alpha', 20, 100),
         (3, 'beta',  30, NULL),
         (4, 'beta',  40, 200)",
    );

    exec(
        &rt,
        &format!(
            "CREATE INDEX idx_active_lane ON jobs (lane) USING {method} WHERE deleted_at IS NULL"
        ),
    );

    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![1]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM jobs WHERE lane = 'alpha'"),
        vec![1, 2]
    );

    // Multi-row batch INSERT (exercises columnar insert path Trap 2!)
    exec(
        &rt,
        "INSERT INTO jobs (id, lane, weight, deleted_at) VALUES
         (5, 'alpha', 50, NULL),
         (6, 'alpha', 60, 300),
         (7, 'gamma', 70, NULL),
         (8, 'gamma', 80, 400)",
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![1, 5]
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'gamma' AND deleted_at IS NULL"
        ),
        vec![7]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM jobs WHERE lane = 'gamma'"),
        vec![7, 8]
    );

    // Trap 1: ALL 4 UPDATE transitions!
    // 1) F -> F (non-matching remains non-matching)
    exec(
        &rt,
        "UPDATE jobs SET lane = 'alpha', deleted_at = 999 WHERE id = 4",
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![1, 5]
    );

    // 2) T -> F updating ONLY the predicate column (key column `lane` is UNCHANGED!)
    exec(&rt, "UPDATE jobs SET deleted_at = 500 WHERE id = 1");
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![5]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM jobs WHERE lane = 'alpha'"),
        vec![1, 2, 4, 5, 6]
    );

    // 3) F -> T updating ONLY the predicate column (key column `lane` is UNCHANGED!)
    exec(&rt, "UPDATE jobs SET deleted_at = NULL WHERE id = 2");
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![2, 5]
    );

    // 4) T -> T with key column changed, and T -> T with key column unchanged!
    exec(&rt, "UPDATE jobs SET lane = 'beta' WHERE id = 5");
    exec(&rt, "UPDATE jobs SET weight = 99 WHERE id = 2");
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![2]
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'beta' AND deleted_at IS NULL"
        ),
        vec![3, 5]
    );

    // DELETE matching and non-matching rows
    exec(&rt, "DELETE FROM jobs WHERE id = 3");
    exec(&rt, "DELETE FROM jobs WHERE id = 6");
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'beta' AND deleted_at IS NULL"
        ),
        vec![5]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM jobs WHERE lane = 'alpha'"),
        vec![1, 2, 4]
    );

    // Trap 4: MVCC ROLLBACK across INSERT, UPDATE (T->F, F->T), and DELETE
    {
        let _conn = ConnGuard;
        set_current_connection_id(77);
        exec(&rt, "BEGIN");
        exec(
            &rt,
            "INSERT INTO jobs (id, lane, weight, deleted_at) VALUES (99, 'alpha', 1, NULL)",
        );
        exec(&rt, "UPDATE jobs SET deleted_at = 777 WHERE id = 2");
        exec(&rt, "UPDATE jobs SET deleted_at = NULL WHERE id = 1");
        exec(&rt, "DELETE FROM jobs WHERE id = 5");
        exec(&rt, "ROLLBACK");
    }
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
        ),
        vec![2]
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM jobs WHERE lane = 'beta' AND deleted_at IS NULL"
        ),
        vec![5]
    );

    // Checkpoint + reopen persistence test
    if persistent {
        rt.flush().expect("checkpoint flush");
        drop(rt);
        rt = open_persistent(path);

        let reg = rt
            .index_store_ref()
            .list_indices("jobs")
            .into_iter()
            .find(|i| i.name == "idx_active_lane")
            .expect("partial index survived reopen");
        assert_eq!(reg.predicate_sql(), Some("deleted_at IS NULL"));

        assert_eq!(
            query_ids(
                &rt,
                "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
            ),
            vec![2]
        );
        assert_eq!(
            query_ids(
                &rt,
                "SELECT id FROM jobs WHERE lane = 'beta' AND deleted_at IS NULL"
            ),
            vec![5]
        );
        assert_eq!(
            query_ids(&rt, "SELECT id FROM jobs WHERE lane = 'alpha'"),
            vec![1, 2, 4]
        );

        // Post-reopen DML T->F & F->T!
        exec(&rt, "UPDATE jobs SET deleted_at = 888 WHERE id = 2");
        exec(&rt, "UPDATE jobs SET deleted_at = NULL WHERE id = 1");
        assert_eq!(
            query_ids(
                &rt,
                "SELECT id FROM jobs WHERE lane = 'alpha' AND deleted_at IS NULL"
            ),
            vec![1]
        );
    }
}

#[test]
fn backfill_and_all_four_update_transitions_resident_and_persistent_btree_and_hash() {
    verify_dml_lifecycle(false, "BTREE");
    verify_dml_lifecycle(false, "HASH");
    verify_dml_lifecycle(true, "BTREE");
    verify_dml_lifecycle(true, "HASH");
}

#[test]
fn direct_index_entity_update_respects_partial_predicate_when_only_predicate_column_changes() {
    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, tag TEXT, deleted_at INTEGER)",
    );
    exec(
        &rt,
        "CREATE INDEX idx_live_tag ON notes (tag) USING BTREE WHERE deleted_at IS NULL",
    );
    let idx_store = rt.index_store_ref();
    let eid = EntityId::new(1001);
    let active = vec![
        ("id".to_string(), Value::Integer(1)),
        ("tag".to_string(), Value::text("urgent")),
        ("deleted_at".to_string(), Value::Null),
    ];
    let deleted = vec![
        ("id".to_string(), Value::Integer(1)),
        ("tag".to_string(), Value::text("urgent")),
        ("deleted_at".to_string(), Value::Integer(555)),
    ];
    let key = value_to_canonical_key(&Value::text("urgent")).expect("canonical key");
    let bounds = || (Bound::Included(key.clone()), Bound::Included(key.clone()));

    idx_store
        .index_entity_insert("notes", eid, &active)
        .expect("insert");
    let hits = idx_store
        .partial_sorted_range_candidates("notes", "idx_live_tag", bounds(), 100, true, None)
        .expect("query")
        .expect("matching candidate");
    assert_eq!(hits.iter().copied().collect::<Vec<_>>(), vec![eid]);

    // T -> F with ONLY deleted_at changed (tag untouched)
    idx_store
        .index_entity_update("notes", eid, &active, &deleted)
        .expect("update T->F");
    let hits = idx_store
        .partial_sorted_range_candidates("notes", "idx_live_tag", bounds(), 100, true, None)
        .expect("query")
        .expect("empty after T->F");
    assert!(hits.is_empty(), "stale posting remained after T->F update");

    // F -> T with ONLY deleted_at changed back to NULL
    idx_store
        .index_entity_update("notes", eid, &deleted, &active)
        .expect("update F->T");
    let hits = idx_store
        .partial_sorted_range_candidates("notes", "idx_live_tag", bounds(), 100, true, None)
        .expect("query")
        .expect("restored after F->T");
    assert_eq!(hits.iter().copied().collect::<Vec<_>>(), vec![eid]);
}

#[test]
fn concurrent_create_index_with_where_predicate_and_same_column_coexistence() {
    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, status TEXT)",
    );
    exec(
        &rt,
        "INSERT INTO users (id, email, status) VALUES
         (1, 'a@x.io', 'active'),
         (2, 'a@x.io', 'pending'),
         (3, 'a@x.io', 'deleted'),
         (4, 'b@x.io', 'active')",
    );

    // Full index + two partial indexes on the EXACT SAME column `(email)`!
    exec(
        &rt,
        "CREATE INDEX idx_email_full ON users (email) USING BTREE",
    );
    exec(
        &rt,
        "CREATE INDEX CONCURRENTLY idx_email_active ON users (email) USING BTREE WHERE status = 'active'",
    );
    exec(
        &rt,
        "CREATE INDEX idx_email_pending ON users (email) USING BTREE WHERE status = 'pending'",
    );

    assert_eq!(
        query_ids(&rt, "SELECT id FROM users WHERE email = 'a@x.io'"),
        vec![1, 2, 3]
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM users WHERE email = 'a@x.io' AND status = 'active'"
        ),
        vec![1]
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM users WHERE email = 'a@x.io' AND status = 'pending'"
        ),
        vec![2]
    );

    // Drop one partial index and verify full + remaining partial still work cleanly!
    exec(&rt, "DROP INDEX idx_email_pending ON users");
    exec(&rt, "UPDATE users SET status = 'active' WHERE id = 2");
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM users WHERE email = 'a@x.io' AND status = 'active'"
        ),
        vec![1, 2]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM users WHERE email = 'a@x.io'"),
        vec![1, 2, 3]
    );
}

// ============================================================================
// Suite 3: Partial UNIQUE Indexes & ON CONFLICT (PostgreSQL Semantics)
// ============================================================================

#[test]
fn partial_unique_index_enforces_uniqueness_only_for_matching_rows_across_ddl_dml_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("partial_unique.rdb");
    let rt = open_persistent(path.clone());

    exec(
        &rt,
        "CREATE TABLE members (
            id INTEGER PRIMARY KEY,
            email TEXT,
            deleted_at INTEGER
        )",
    );
    // Two soft-deleted rows share 'dup@x.io' AND one active row has 'dup@x.io'.
    exec(
        &rt,
        "INSERT INTO members (id, email, deleted_at) VALUES
         (1, 'dup@x.io', 100),
         (2, 'dup@x.io', 200),
         (3, 'dup@x.io', NULL),
         (4, 'bob@x.io', NULL)",
    );

    // CREATE UNIQUE INDEX ... WHERE deleted_at IS NULL MUST succeed!
    exec(
        &rt,
        "CREATE UNIQUE INDEX uq_active_member_email ON members (email) WHERE deleted_at IS NULL",
    );

    // Multiple soft-deleted inserts with same email MUST succeed (single + batch).
    exec(
        &rt,
        "INSERT INTO members (id, email, deleted_at) VALUES (5, 'dup@x.io', 300)",
    );
    exec(
        &rt,
        "INSERT INTO members (id, email, deleted_at) VALUES
         (6, 'dup@x.io', 400),
         (7, 'bob@x.io', 500)",
    );

    // Active duplicate insert MUST fail (single & within a multi-row batch).
    let err = exec_err(
        &rt,
        "INSERT INTO members (id, email, deleted_at) VALUES (8, 'dup@x.io', NULL)",
    );
    assert!(
        err.to_ascii_lowercase().contains("unique")
            || err.to_ascii_lowercase().contains("duplicate")
            || err.to_ascii_lowercase().contains("conflict"),
        "expected unique violation error, got: {err}"
    );
    let batch_err = exec_err(
        &rt,
        "INSERT INTO members (id, email, deleted_at) VALUES
         (9, 'fresh@x.io', NULL),
         (10, 'fresh@x.io', NULL)",
    );
    assert!(
        batch_err.to_ascii_lowercase().contains("unique")
            || batch_err.to_ascii_lowercase().contains("duplicate")
            || batch_err.to_ascii_lowercase().contains("conflict"),
        "expected intra-batch unique violation, got: {batch_err}"
    );

    // UPDATE F -> T restoring soft-deleted row with colliding active email MUST fail!
    let restore_err = exec_err(&rt, "UPDATE members SET deleted_at = NULL WHERE id = 1");
    assert!(
        restore_err.to_ascii_lowercase().contains("unique")
            || restore_err.to_ascii_lowercase().contains("duplicate")
            || restore_err.to_ascii_lowercase().contains("conflict"),
        "expected unique violation on F->T update, got: {restore_err}"
    );

    // UPDATE T -> F soft-deletes row 3 -> frees 'dup@x.io' for a new active row!
    exec(&rt, "UPDATE members SET deleted_at = 999 WHERE id = 3");
    exec(
        &rt,
        "INSERT INTO members (id, email, deleted_at) VALUES (11, 'dup@x.io', NULL)",
    );

    // UPDATE T -> T keeping same key succeeds, colliding with another active row fails!
    exec(&rt, "UPDATE members SET email = 'dup@x.io' WHERE id = 11");
    let move_err = exec_err(&rt, "UPDATE members SET email = 'bob@x.io' WHERE id = 11");
    assert!(
        move_err.to_ascii_lowercase().contains("unique")
            || move_err.to_ascii_lowercase().contains("duplicate")
            || move_err.to_ascii_lowercase().contains("conflict"),
        "expected unique violation on T->T move, got: {move_err}"
    );

    // Flush + reopen and verify partial unique constraint still enforced!
    rt.flush().expect("flush");
    drop(rt);
    let reopened = open_persistent(path);
    exec(
        &reopened,
        "INSERT INTO members (id, email, deleted_at) VALUES (12, 'dup@x.io', 1200)",
    );
    let reopen_err = exec_err(
        &reopened,
        "INSERT INTO members (id, email, deleted_at) VALUES (13, 'dup@x.io', NULL)",
    );
    assert!(
        reopen_err.to_ascii_lowercase().contains("unique")
            || reopen_err.to_ascii_lowercase().contains("duplicate")
            || reopen_err.to_ascii_lowercase().contains("conflict"),
        "expected unique violation after reopen, got: {reopen_err}"
    );

    // CREATE UNIQUE INDEX fails when existing matching rows ALREADY duplicate!
    let rt2 = open_memory();
    exec(
        &rt2,
        "CREATE TABLE dups (id INTEGER PRIMARY KEY, email TEXT, deleted_at INTEGER)",
    );
    exec(
        &rt2,
        "INSERT INTO dups (id, email, deleted_at) VALUES
         (1, 'same@x.io', NULL),
         (2, 'same@x.io', NULL)",
    );
    let create_err = exec_err(
        &rt2,
        "CREATE UNIQUE INDEX uq_fail ON dups (email) WHERE deleted_at IS NULL",
    );
    assert!(
        create_err.to_ascii_lowercase().contains("unique")
            || create_err.to_ascii_lowercase().contains("duplicate"),
        "expected duplicate error on CREATE UNIQUE INDEX, got: {create_err}"
    );
}

#[test]
fn on_conflict_inference_follows_postgresql_partial_unique_semantics() {
    let rt = open_memory();
    exec(
        &rt,
        "CREATE TABLE accounts (
            id INTEGER PRIMARY KEY,
            email TEXT,
            name TEXT,
            deleted_at INTEGER
        )",
    );
    exec(
        &rt,
        "CREATE UNIQUE INDEX uq_live_email ON accounts (email) WHERE deleted_at IS NULL",
    );
    exec(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at) VALUES (1, 'a@x.io', 'Alice', NULL)",
    );

    // 1) ON CONFLICT (email) WITHOUT WHERE MUST be rejected (no full unique index on email!).
    let no_where_err = exec_err(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (2, 'a@x.io', 'Dup', NULL)
         ON CONFLICT (email) DO NOTHING",
    );
    assert!(
        no_where_err.to_ascii_lowercase().contains("conflict")
            || no_where_err.to_ascii_lowercase().contains("unique"),
        "expected conflict target error without WHERE, got: {no_where_err}"
    );

    // 2) ON CONFLICT (email) WITH non-implying WHERE MUST also be rejected!
    let wrong_where_err = exec_err(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (2, 'a@x.io', 'Dup', NULL)
         ON CONFLICT (email) WHERE deleted_at IS NOT NULL DO NOTHING",
    );
    assert!(
        wrong_where_err.to_ascii_lowercase().contains("conflict")
            || wrong_where_err.to_ascii_lowercase().contains("unique"),
        "expected conflict target error for non-implying WHERE, got: {wrong_where_err}"
    );

    // 3) ON CONFLICT (email) WHERE deleted_at IS NULL DO NOTHING skips active conflict
    //    AND inserts non-matching soft-deleted row with same email!
    exec(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (2, 'a@x.io', 'Skipped', NULL)
         ON CONFLICT (email) WHERE deleted_at IS NULL DO NOTHING",
    );
    exec(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (3, 'a@x.io', 'ArchivedAlice', 500)
         ON CONFLICT (email) WHERE deleted_at IS NULL DO NOTHING",
    );
    assert_eq!(query_ids(&rt, "SELECT id FROM accounts"), vec![1, 3]);

    // 4) ON CONFLICT (email) WHERE deleted_at IS NULL DO UPDATE updates the active row!
    exec(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (4, 'a@x.io', 'Alice Updated', NULL)
         ON CONFLICT (email) WHERE deleted_at IS NULL
         DO UPDATE SET name = EXCLUDED.name",
    );
    let active_res = rt
        .execute_query("SELECT id, name FROM accounts WHERE deleted_at IS NULL")
        .expect("select active");
    assert_eq!(active_res.result.records.len(), 1);
    assert_eq!(
        active_res.result.records[0].get("name"),
        Some(&Value::text("Alice Updated"))
    );

    // 5) ON CONFLICT (email) WHERE deleted_at IS NULL DO SELECT RETURNING id, name!
    let do_sel = rt
        .execute_query(
            "INSERT INTO accounts (id, email, name, deleted_at)
             VALUES (5, 'a@x.io', 'Ignored', NULL)
             ON CONFLICT (email) WHERE deleted_at IS NULL
             DO SELECT RETURNING id, name",
        )
        .expect("DO SELECT");
    assert_eq!(do_sel.result.records.len(), 1);
    assert_eq!(do_sel.result.records[0].get("id"), Some(&Value::Integer(1)));
    assert_eq!(
        do_sel.result.records[0].get("name"),
        Some(&Value::text("Alice Updated"))
    );

    // 6) Targetless ON CONFLICT DO NOTHING catches partial unique conflicts on matching rows
    //    and allows non-matching rows!
    exec(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (6, 'a@x.io', 'SkippedAgain', NULL)
         ON CONFLICT DO NOTHING",
    );
    exec(
        &rt,
        "INSERT INTO accounts (id, email, name, deleted_at)
         VALUES (7, 'a@x.io', 'Archived2', 600)
         ON CONFLICT DO NOTHING",
    );
    assert_eq!(query_ids(&rt, "SELECT id FROM accounts"), vec![1, 3, 7]);
}

// ============================================================================
// Suite 4: Planner Safety (ALL 8 Sites — Zero Dropped Rows!) & Range/Set Implication
// ============================================================================

#[test]
fn planner_never_drops_rows_for_unfiltered_count_agg_max_groupby_join_and_fast_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("planner_safety.rdb");
    let rt = open_persistent(path.clone());

    exec(
        &rt,
        "CREATE TABLE orders (
            id INTEGER,
            customer_id INTEGER,
            status TEXT,
            amount INTEGER,
            deleted_at INTEGER,
            archived_at INTEGER
        )",
    );
    exec(
        &rt,
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, label TEXT)",
    );
    exec(
        &rt,
        "CREATE INDEX idx_orders_id_active ON orders (id) USING BTREE WHERE deleted_at IS NULL AND archived_at IS NULL",
    );
    exec(
        &rt,
        "CREATE INDEX idx_orders_cust_active ON orders (customer_id) USING HASH WHERE status = 'active'",
    );
    exec(
        &rt,
        "CREATE INDEX idx_orders_amt_active ON orders (amount) USING BTREE WHERE deleted_at IS NULL",
    );

    exec(
        &rt,
        "INSERT INTO customers (id, label) VALUES (10, 'C10'), (20, 'C20'), (30, 'C30')",
    );
    exec(
        &rt,
        "INSERT INTO orders (id, customer_id, status, amount, deleted_at, archived_at) VALUES
         (1, 10, 'active',   100, NULL, NULL),
         (2, 10, 'inactive', 200, 1000, NULL),
         (3, 20, 'active',   300, NULL, 2000),
         (4, 20, 'inactive', 400, 1000, 2000),
         (5, 30, 'active',   500, NULL, NULL),
         (6, 30, 'inactive', 900, 3000, NULL)",
    );
    rt.flush().expect("flush");
    drop(rt);

    let rt = open_persistent(path);

    // 1) Unfiltered SELECT * MUST return all 6 rows!
    assert_eq!(
        query_ids(&rt, "SELECT id FROM orders"),
        vec![1, 2, 3, 4, 5, 6]
    );

    // 2) Negated or weaker WHERE predicates MUST return all matching rows!
    assert_eq!(
        query_ids(&rt, "SELECT id FROM orders WHERE deleted_at IS NOT NULL"),
        vec![2, 4, 6]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM orders WHERE deleted_at IS NULL"),
        vec![1, 3, 5]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM orders WHERE customer_id = 10"),
        vec![1, 2]
    );

    // 3) COUNT(*) and unfiltered aggregates MUST NOT use partial index!
    assert_eq!(query_scalar_i64(&rt, "SELECT COUNT(*) FROM orders"), 6);
    assert_eq!(
        query_scalar_i64(&rt, "SELECT COUNT(*) FROM orders WHERE status = 'inactive'"),
        3
    );
    assert_eq!(query_scalar_i64(&rt, "SELECT MAX(id) FROM orders"), 6);
    assert_eq!(query_scalar_i64(&rt, "SELECT MAX(amount) FROM orders"), 900);
    assert_eq!(
        query_scalar_i64(&rt, "SELECT SUM(amount) FROM orders"),
        2400
    );

    // 4) GROUP BY MUST see all rows!
    let grp = rt
        .execute_query("SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status")
        .expect("group by");
    assert_eq!(grp.result.records.len(), 2);
    for rec in &grp.result.records {
        assert_eq!(rec.get("cnt"), Some(&Value::Integer(3)));
    }

    // 5) JOIN MUST NOT use partial index on inner side and drop non-matching rows!
    let join_res = rt
        .execute_query("SELECT o.id AS id FROM customers c JOIN orders o ON c.id = o.customer_id")
        .expect("join");
    let mut join_ids: Vec<i64> = join_res
        .result
        .records
        .iter()
        .map(|r| match r.get("id") {
            Some(Value::Integer(v)) => *v,
            other => panic!("unexpected join id: {other:?}"),
        })
        .collect();
    join_ids.sort_unstable();
    assert_eq!(join_ids, vec![1, 2, 3, 4, 5, 6]);

    // 6) Parameterized fast-path point lookup & update for non-matching row!
    let p_res = rt.exec_params("SELECT id FROM orders WHERE id = $1", &[Value::Integer(6)]);
    assert_eq!(p_res.result.records.len(), 1);
    assert_eq!(p_res.result.records[0].get("id"), Some(&Value::Integer(6)));

    rt.exec_params(
        "UPDATE orders SET deleted_at = NULL, archived_at = NULL WHERE id = $1",
        &[Value::Integer(4)],
    );
    assert_eq!(
        query_ids(
            &rt,
            "SELECT id FROM orders WHERE deleted_at IS NULL AND archived_at IS NULL"
        ),
        vec![1, 4, 5]
    );

    // 7) Stats provider MUST NOT expose partial index stats as full-table index stats.
    assert!(
        rt.index_store_ref()
            .highest_whole_number(&rt.db().store(), "orders", "id")
            .is_none(),
        "highest_whole_number MUST exclude partial indexes"
    );
}

#[test]
fn planner_range_and_set_implication_selects_partial_index_only_when_sound() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("planner_implication.rdb");
    let rt = open_persistent(path.clone());

    exec(
        &rt,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, x INTEGER, status TEXT)",
    );
    exec(
        &rt,
        "CREATE INDEX idx_gt5 ON items (x) USING BTREE WHERE x > 5",
    );
    exec(
        &rt,
        "CREATE INDEX idx_in_abc ON items (status) USING HASH WHERE status IN ('a', 'b', 'c')",
    );
    exec(
        &rt,
        "INSERT INTO items (id, x, status) VALUES
         (1, 2,  'z'),
         (2, 4,  'a'),
         (3, 5,  'b'),
         (4, 6,  'c'),
         (5, 8,  'a'),
         (6, 12, 'b'),
         (7, 20, 'z')",
    );
    rt.flush().expect("flush");
    drop(rt);
    let rt = open_persistent(path);
    let idx_store = rt.index_store_ref();

    // x > 10 implies x > 5 -> MUST select idx_gt5!
    let f_gt10 = parse_table_filter(&rt, "SELECT id FROM items WHERE x > 10");
    let cand_gt10 = idx_store.paged_btree_candidate_names("items", &f_gt10);
    assert!(
        cand_gt10.iter().any(|name| name == "idx_gt5"),
        "expected idx_gt5 for x > 10"
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM items WHERE x > 10"),
        vec![6, 7]
    );

    // x BETWEEN 6 AND 8 implies x > 5 -> MUST select idx_gt5!
    let f_btw = parse_table_filter(&rt, "SELECT id FROM items WHERE x BETWEEN 6 AND 8");
    let cand_btw = idx_store.paged_btree_candidate_names("items", &f_btw);
    assert!(
        cand_btw.iter().any(|name| name == "idx_gt5"),
        "expected idx_gt5 for x BETWEEN 6 AND 8"
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM items WHERE x BETWEEN 6 AND 8"),
        vec![4, 5]
    );

    // x > 3 and x >= 5 do NOT imply x > 5 -> MUST NOT select idx_gt5 & MUST NOT drop rows!
    for (sql, expected) in [
        ("SELECT id FROM items WHERE x > 3", vec![2, 3, 4, 5, 6, 7]),
        ("SELECT id FROM items WHERE x >= 5", vec![3, 4, 5, 6, 7]),
    ] {
        let filter = parse_table_filter(&rt, sql);
        let cands = idx_store.paged_btree_candidate_names("items", &filter);
        assert!(
            !cands.iter().any(|name| name == "idx_gt5"),
            "idx_gt5 MUST NOT be selected for `{sql}`"
        );
        assert_eq!(query_ids(&rt, sql), expected, "dropped rows for `{sql}`");
    }

    // Set membership implication on partial HASH index `WHERE status IN ('a', 'b', 'c')`:
    let f_eq_a = parse_table_filter(&rt, "SELECT id FROM items WHERE status = 'a'");
    assert_eq!(
        idx_store
            .find_hash_index_for_column_matching("items", "status", &f_eq_a)
            .map(|r| r.name)
            .as_deref(),
        Some("idx_in_abc")
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM items WHERE status = 'a'"),
        vec![2, 5]
    );

    let f_in_ab = parse_table_filter(&rt, "SELECT id FROM items WHERE status IN ('a', 'b')");
    assert_eq!(
        idx_store
            .find_hash_index_for_column_matching("items", "status", &f_in_ab)
            .map(|r| r.name)
            .as_deref(),
        Some("idx_in_abc")
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM items WHERE status IN ('a', 'b')"),
        vec![2, 3, 5, 6]
    );

    // status IN ('a', 'z') and status = 'z' do NOT imply status IN ('a', 'b', 'c')!
    let f_in_az = parse_table_filter(&rt, "SELECT id FROM items WHERE status IN ('a', 'z')");
    assert!(
        idx_store
            .find_hash_index_for_column_matching("items", "status", &f_in_az)
            .is_none(),
        "idx_in_abc MUST NOT match status IN ('a', 'z')"
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM items WHERE status IN ('a', 'z')"),
        vec![1, 2, 5, 7]
    );
    assert_eq!(
        query_ids(&rt, "SELECT id FROM items WHERE status = 'z'"),
        vec![1, 7]
    );

    // OrderedEnd MUST exclude partial index when query does not imply predicate, and accept when it does!
    let store = rt.db().store();
    let mgr = store.get_collection("items").expect("items collection");
    let empty_cols = BTreeSet::new();
    assert!(
        idx_store
            .ordered_end(
                &mgr,
                &store,
                "items",
                ("x", false, false),
                None,
                &empty_cols
            )
            .is_none(),
        "ordered_end MUST reject partial index for unfiltered query"
    );
    let mut x_cols = BTreeSet::new();
    x_cols.insert("x".to_string());
    assert!(
        idx_store
            .ordered_end(
                &mgr,
                &store,
                "items",
                ("x", false, false),
                Some(&f_gt10),
                &x_cols,
            )
            .is_some(),
        "ordered_end SHOULD accept partial index when x > 10 implies x > 5"
    );
}
