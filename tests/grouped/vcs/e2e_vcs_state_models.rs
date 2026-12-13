use std::path::Path;

use reddb::application::{
    Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput, DiffInput,
    MergeInput, MergeOpts, MergeOutcome, ResetInput, ResetMode,
};
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{exec, in_memory_runtime as rt, prometheus};

fn author() -> Author {
    Author {
        name: "test".into(),
        email: "test@reddb.io".into(),
    }
}

fn persistent_opts(path: &Path, paged: bool) -> RedDBOptions {
    let opts = RedDBOptions::persistent(path);
    if paged {
        opts.with_storage_profile(reddb::StorageDeployPreset::Serverless.selection())
            .expect("profile")
    } else {
        opts
    }
}

fn commit(r: &RedDBRuntime) -> String {
    r.vcs_commit(CreateCommitInput {
        connection_id: 9101,
        message: "state".into(),
        author: author(),
        committer: None,
        amend: false,
        allow_empty: true,
    })
    .expect("commit")
    .hash
}

fn fork(r: &RedDBRuntime, name: &str) {
    r.vcs_branch_create(CreateBranchInput {
        connection_id: 9101,
        name: name.into(),
        from: None,
    })
    .expect("fork");
}

fn checkout(r: &RedDBRuntime, branch: &str) {
    r.vcs_checkout(CheckoutInput {
        connection_id: 9101,
        target: CheckoutTarget::Branch(branch.into()),
        force: false,
    })
    .expect("checkout");
}

fn merge(r: &RedDBRuntime, from: &str) -> reddb::RedDBResult<MergeOutcome> {
    r.vcs_merge(MergeInput {
        connection_id: 9101,
        from: from.into(),
        opts: MergeOpts::default(),
        author: author(),
    })
}

fn value(r: &RedDBRuntime, query: &str, field: &str) -> Value {
    let res = exec(r, query);
    assert_eq!(res.result.records.len(), 1, "{query}: {res:?}");
    res.result.records[0].get(field).expect("field").clone()
}

#[test]
fn config_native_branches_merge_rollback_and_recovery() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("config.rdb");
        set_current_connection_id(9101);
        let base;
        {
            let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("runtime");
            exec(&r, "PUT CONFIG items theme = 'old'");
            exec(&r, "PUT CONFIG items theme = 'base'");
            r.vcs_set_versioned("items", true).expect("versioned");
            base = commit(&r);
            fork(&r, "agent");
            checkout(&r, "agent");
            exec(&r, "ROTATE CONFIG items theme = 'agent'");
            assert_eq!(
                value(&r, "GET CONFIG items theme", "value"),
                Value::text("agent")
            );
            commit(&r);
            assert_eq!(
                exec(&r, "HISTORY CONFIG items theme").result.records.len(),
                3
            );

            checkout(&r, "main");
            assert_eq!(
                value(&r, "GET CONFIG items theme", "value"),
                Value::text("base")
            );
            assert_eq!(
                exec(&r, "HISTORY CONFIG items theme").result.records.len(),
                2
            );
            exec(&r, "BEGIN");
            exec(&r, "PUT CONFIG items theme = 'discard'");
            assert_eq!(
                value(&r, "GET CONFIG items theme", "value"),
                Value::text("discard")
            );
            exec(&r, "ROLLBACK");
            assert_eq!(
                value(&r, "GET CONFIG items theme", "value"),
                Value::text("base")
            );

            exec(&r, "PUT CONFIG items locale = 'pt-BR'");
            commit(&r);
            assert!(merge(&r, "agent").expect("merge").merge_commit.is_some());
            assert_eq!(
                value(&r, "GET CONFIG items theme", "value"),
                Value::text("agent")
            );
            assert_eq!(
                value(&r, "GET CONFIG items locale", "value"),
                Value::text("pt-BR")
            );
            exec(&r, "DELETE CONFIG items theme");
            assert_eq!(
                value(&r, "GET CONFIG items theme", "tombstone"),
                Value::Boolean(true)
            );
            commit(&r);
            checkout(&r, "agent");
            assert_eq!(
                value(&r, "GET CONFIG items theme", "value"),
                Value::text("agent")
            );
            r.checkpoint().expect("checkpoint");
        }
        let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("reopen");
        checkout(&r, "agent");
        assert_eq!(
            value(&r, "GET CONFIG items theme", "value"),
            Value::text("agent")
        );
        checkout(&r, "main");
        assert_eq!(
            value(&r, "GET CONFIG items theme", "tombstone"),
            Value::Boolean(true)
        );
        assert_eq!(
            value(&r, "GET CONFIG items locale", "value"),
            Value::text("pt-BR")
        );
        assert_eq!(value(&r, &format!("SELECT value FROM items AS OF COMMIT '{base}' WHERE key = 'theme' AND version = 2"), "value"), Value::text("base"));
        clear_current_connection_id();
    }
}

#[test]
fn probabilistic_branches_use_native_state_and_recover_resolved_merges() {
    let cases = [
        (
            "CREATE HLL items",
            "HLL ADD items 'base'",
            "HLL ADD items 'agent'",
            "HLL ADD items 'main' 'extra'",
            "HLL ADD items 'discard'",
            "HLL COUNT items",
            "count",
            "CARDINALITY",
            "cardinality",
            Value::UnsignedInteger(1),
            Value::UnsignedInteger(2),
            Value::UnsignedInteger(3),
        ),
        (
            "CREATE SKETCH items",
            "SKETCH ADD items 'agent' 2",
            "SKETCH ADD items 'agent' 3",
            "SKETCH ADD items 'agent' 7",
            "SKETCH ADD items 'agent' 11",
            "SKETCH COUNT items 'agent'",
            "estimate",
            "FREQ('agent')",
            "freq",
            Value::UnsignedInteger(2),
            Value::UnsignedInteger(5),
            Value::UnsignedInteger(9),
        ),
        (
            "CREATE FILTER items",
            "FILTER ADD items 'base'",
            "FILTER ADD items 'agent'",
            "FILTER ADD items 'main'",
            "FILTER DELETE items 'agent'",
            "FILTER CHECK items 'agent'",
            "exists",
            "CONTAINS('agent')",
            "contains",
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Boolean(false),
        ),
    ];
    for (
        create,
        seed,
        src_w,
        tgt_w,
        rolled_back,
        read,
        field,
        proj,
        proj_f,
        base_v,
        src_v,
        tgt_v,
    ) in cases
    {
        for paged in [false, true] {
            let dir = tempfile::tempdir().expect("dir");
            let path = dir.path().join("state.rdb");
            set_current_connection_id(9101);
            let (base, source, target, merged);
            {
                let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("runtime");
                exec(&r, create);
                exec(&r, seed);
                r.vcs_set_versioned("items", true).expect("versioned");
                assert_eq!(value(&r, read, field), base_v);
                base = commit(&r);
                fork(&r, "agent");
                checkout(&r, "agent");
                exec(&r, src_w);
                assert_eq!(value(&r, read, field), src_v);
                exec(&r, "BEGIN");
                exec(&r, rolled_back);
                exec(&r, "ROLLBACK");
                assert_eq!(value(&r, read, field), src_v);
                source = commit(&r);

                checkout(&r, "main");
                assert_eq!(value(&r, read, field), base_v);
                exec(&r, tgt_w);
                assert_eq!(value(&r, read, field), tgt_v);
                target = commit(&r);
                let outcome = merge(&r, "agent").expect("merge conflict");
                assert_eq!(outcome.conflicts.len(), 1);
                let conflicts = r
                    .vcs_conflicts_list(outcome.merge_state_id.as_deref().expect("pending"))
                    .expect("conflicts");
                assert_eq!(conflicts.len(), 1);
                r.vcs_conflict_resolve(
                    &conflicts[0].id,
                    reddb::json::Value::String("theirs".into()),
                )
                .expect("resolve");
                assert_eq!(value(&r, read, field), tgt_v);
                merged = commit(&r);
                assert_eq!(value(&r, read, field), src_v);
                r.checkpoint().expect("checkpoint");
            }
            let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("reopen");
            for branch in ["main", "agent"] {
                checkout(&r, branch);
                assert_eq!(value(&r, read, field), src_v);
            }
            for (hash, expected) in [
                (base, &base_v),
                (source, &src_v),
                (target, &tgt_v),
                (merged, &src_v),
            ] {
                assert_eq!(
                    &value(
                        &r,
                        &format!("SELECT {proj} FROM items AS OF COMMIT '{hash}'"),
                        proj_f
                    ),
                    expected
                );
            }
            clear_current_connection_id();
        }
    }
}

#[test]
fn metrics_remote_write_branches_and_queries_recover_history() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("metrics.rdb");
        let select_branch = |r: &RedDBRuntime, branch: &str| {
            checkout(r, branch);
            r.vcs_checkout(CheckoutInput {
                connection_id: 0,
                target: CheckoutTarget::Branch(branch.into()),
                force: false,
            })
            .expect("HTTP branch");
        };
        let insert = |r: &RedDBRuntime, sample: f64, ts: i64| {
            let req = prometheus::WriteRequest {
                timeseries: vec![prometheus::TimeSeries {
                    labels: vec![prometheus::label("__name__", "requests_total")],
                    samples: vec![prometheus::sample(sample, ts)],
                }],
            };
            let (st, body) = prometheus::post_remote_write(r.clone(), "items", &req);
            assert_eq!(st, 204, "remote write: {body}");
        };
        let query = |r: &RedDBRuntime, expected: &str| {
            let (st, body) = prometheus::get(r.clone(), "/api/v1/query?query=requests_total");
            assert_eq!(st, 200, "Prometheus query: {body}");
            let json: serde_json::Value = serde_json::from_str(&body).expect("response");
            assert_eq!(
                json["data"]["result"][0]["value"][1].as_str(),
                Some(expected)
            );
        };
        let (base, source, target, merged);
        set_current_connection_id(9101);
        {
            let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("runtime");
            exec(
                &r,
                "CREATE METRICS items RETENTION 1 d DOWNSAMPLE 60s:raw:avg",
            );
            insert(&r, 1.0, 1_704_067_200_000);
            r.vcs_set_versioned("items", true).expect("versioned");
            base = commit(&r);
            fork(&r, "agent");
            select_branch(&r, "agent");
            insert(&r, 2.0, 1_704_067_201_000);
            source = commit(&r);
            query(&r, "2");
            select_branch(&r, "main");
            query(&r, "1");
            insert(&r, 3.0, 1_704_067_202_000);
            target = commit(&r);
            query(&r, "3");
            merged = merge(&r, "agent")
                .expect("merge")
                .merge_commit
                .expect("merge commit")
                .hash;
            assert_eq!(
                r.scan_collection("items", None, 10).expect("samples").total,
                3
            );
            r.apply_retention_policy()
                .expect("preserve pinned raw samples");
            r.checkpoint().expect("checkpoint");
        }
        let r = RedDBRuntime::with_options(persistent_opts(&path, paged)).expect("reopen");
        select_branch(&r, "main");
        query(&r, "3");
        select_branch(&r, "agent");
        query(&r, "2");
        for (hash, expected) in [
            (base, vec![1.0]),
            (source, vec![1.0, 2.0]),
            (target, vec![1.0, 3.0]),
            (merged, vec![1.0, 2.0, 3.0]),
        ] {
            let vals: Vec<_> = exec(
                &r,
                &format!("SELECT value FROM items AS OF COMMIT '{hash}' ORDER BY value"),
            )
            .result
            .records
            .iter()
            .map(|row| row.get("value").expect("val").clone())
            .collect();
            assert_eq!(
                vals,
                expected.into_iter().map(Value::Float).collect::<Vec<_>>()
            );
        }
        clear_current_connection_id();
    }
}

#[test]
fn independently_created_keys_conflict_instead_of_duplicating_state() {
    for (create, src_w, tgt_w, read) in [
        (
            "CREATE KV items",
            "KV PUT items.shared = 'agent'",
            "KV PUT items.shared = 'main'",
            "KV GET items.shared",
        ),
        (
            "CREATE CONFIG items",
            "PUT CONFIG items shared = 'agent'",
            "PUT CONFIG items shared = 'main'",
            "GET CONFIG items shared",
        ),
    ] {
        let r = rt();
        set_current_connection_id(9101);
        exec(&r, create);
        r.vcs_set_versioned("items", true).expect("versioned");
        commit(&r);
        fork(&r, "agent");
        checkout(&r, "agent");
        exec(&r, src_w);
        commit(&r);
        checkout(&r, "main");
        exec(&r, tgt_w);
        commit(&r);
        let outcome = merge(&r, "agent").expect("merge");
        assert_eq!(outcome.conflicts.len(), 1);
        assert_eq!(value(&r, read, "value"), Value::text("main"));
        r.vcs_conflict_resolve(
            &outcome.conflicts[0].id,
            reddb::json::Value::String("theirs".into()),
        )
        .expect("resolve");
        commit(&r);
        assert_eq!(value(&r, read, "value"), Value::text("agent"));
        assert_eq!(
            r.scan_collection("items", None, 10).expect("unique").total,
            1
        );
        checkout(&r, "agent");
        assert_eq!(value(&r, read, "value"), Value::text("agent"));
        clear_current_connection_id();
    }
}

#[test]
fn vault_rotations_keep_branch_history_and_sealed_merge_payloads() {
    for operational in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("vault.rdb");
        let open = || {
            let profile = if operational {
                reddb::storage::StorageProfileSelection {
                    deploy_profile: reddb::storage::DeployProfile::Embedded,
                    packaging: reddb::storage::StoragePackaging::OperationalDirectory,
                    replica_count: 0,
                    managed_backup: false,
                    wal_retention: false,
                }
            } else {
                reddb::StorageDeployPreset::Serverless.selection()
            };
            let r = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_storage_profile(profile)
                    .expect("profile"),
            )
            .expect("runtime");
            let auth = reddb::auth::AuthStore::with_vault_certificate(
                reddb::auth::AuthConfig::default(),
                r.db().store().pager().expect("pager").clone(),
                "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            )
            .expect("cert");
            auth.ensure_vault_secret_key();
            r.set_auth_store(std::sync::Arc::new(auth));
            r
        };
        set_current_connection_id(9101);
        let (base, source);
        {
            let r = open();
            exec(&r, "CREATE VAULT items");
            r.vcs_set_versioned("items", true).expect("versioned");
            exec(&r, "VAULT PUT items.token = 'synthetic-base'");
            base = commit(&r);
            fork(&r, "agent");
            checkout(&r, "agent");
            exec(&r, "VAULT ROTATE items.token = 'synthetic-agent'");
            source = commit(&r);
            assert_eq!(
                value(&r, "VAULT REVEAL items.token", "value"),
                Value::text("synthetic-agent")
            );
            assert_eq!(
                value(&r, "VAULT REVEAL items.token VERSION 1", "value"),
                Value::text("synthetic-base")
            );

            checkout(&r, "main");
            assert_eq!(
                value(&r, "VAULT REVEAL items.token", "value"),
                Value::text("synthetic-base")
            );
            exec(&r, "BEGIN");
            exec(&r, "VAULT ROTATE items.token = 'synthetic-discard'");
            exec(&r, "ROLLBACK");
            assert_eq!(
                value(&r, "VAULT REVEAL items.token", "value"),
                Value::text("synthetic-base")
            );

            exec(&r, "VAULT PUT items.second = 'synthetic-second'");
            commit(&r);
            let diff = r
                .vcs_diff(DiffInput {
                    from: base.clone(),
                    to: source.clone(),
                    collection: Some("items".into()),
                    summary_only: false,
                })
                .expect("sealed diff");
            let rendered = format!("{diff:?}");
            assert!(!rendered.contains("synthetic-base") && !rendered.contains("synthetic-agent"));
            assert_eq!(diff.modified, 1);
            assert!(merge(&r, "agent").expect("merge").is_clean());
            assert_eq!(
                value(&r, "VAULT REVEAL items.token", "value"),
                Value::text("synthetic-agent")
            );
            assert_eq!(
                value(&r, "VAULT REVEAL items.second", "value"),
                Value::text("synthetic-second")
            );

            exec(&r, "BEGIN");
            exec(&r, "VAULT ROTATE items.token = 'synthetic-third'");
            exec(&r, "VAULT ROTATE items.token = 'synthetic-fourth'");
            exec(&r, "COMMIT");
            commit(&r);
            assert_eq!(
                value(&r, "VAULT REVEAL items.token", "value"),
                Value::text("synthetic-fourth")
            );
            assert!(r
                .execute_query("VAULT PURGE items.token")
                .expect_err("retained")
                .to_string()
                .contains("retained by VCS"));
            r.checkpoint().expect("checkpoint");
        }
        let r = open();
        checkout(&r, "main");
        assert_eq!(
            value(&r, "VAULT REVEAL items.token", "value"),
            Value::text("synthetic-fourth")
        );
        checkout(&r, "agent");
        assert_eq!(
            value(&r, "VAULT REVEAL items.token", "value"),
            Value::text("synthetic-agent")
        );
        assert_eq!(
            value(&r, "VAULT REVEAL items.token VERSION 1", "value"),
            Value::text("synthetic-base")
        );
        clear_current_connection_id();
    }
}

#[test]
fn history_opt_in_refuses_pending_writers() {
    let r = rt();
    set_current_connection_id(9101);
    exec(&r, "CREATE TABLE items (value INT)");
    exec(&r, "BEGIN");
    exec(&r, "INSERT INTO items (value) VALUES (1)");
    set_current_connection_id(9102);
    assert!(r
        .vcs_set_versioned("items", true)
        .expect_err("active writer")
        .to_string()
        .contains("active transactions"));
    assert!(!r.vcs_is_versioned("items").expect("unchanged"));
    set_current_connection_id(9101);
    exec(&r, "ROLLBACK");
    r.vcs_set_versioned("items", true)
        .expect("enable after rollback");
    clear_current_connection_id();
}

#[test]
fn merge_reset_and_diff_enforce_tenant_policies() {
    use reddb::runtime::mvcc::{
        clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
        set_current_tenant,
    };
    for divergent in [false, true] {
        let r = rt();
        set_current_connection_id(9101);
        exec(
            &r,
            "CREATE TABLE items (value INT, tenant_id TEXT) TENANT BY (tenant_id)",
        );
        r.vcs_set_versioned("items", true).expect("versioned");
        let base = commit(&r);
        fork(&r, "agent");
        checkout(&r, "agent");
        exec(
            &r,
            "INSERT INTO items (value, tenant_id) VALUES (1, 'globex')",
        );
        let source = commit(&r);
        checkout(&r, "main");
        let head = if divergent {
            exec(
                &r,
                "INSERT INTO items (value, tenant_id) VALUES (2, 'acme')",
            );
            commit(&r)
        } else {
            base.clone()
        };
        set_current_tenant("acme".into());
        set_current_auth_identity("alice".into(), reddb::auth::Role::Write);
        assert!(merge(&r, "agent")
            .expect_err("foreign merge denied")
            .to_string()
            .contains("row-level security"));
        assert!(r
            .vcs_reset(ResetInput {
                connection_id: 9101,
                target: source.clone(),
                mode: ResetMode::Hard
            })
            .is_err());
        assert!(r
            .vcs_diff(DiffInput {
                from: base,
                to: source,
                collection: Some("items".into()),
                summary_only: false
            })
            .is_err());
        clear_current_auth_identity();
        clear_current_tenant();
        assert_eq!(r.vcs_resolve_commitish("main").expect("head"), head);
        assert_eq!(
            r.scan_collection("items", None, 10).expect("data").total,
            usize::from(divergent)
        );
        clear_current_connection_id();
    }
}
