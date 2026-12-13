//! Cross-model policy resolution and policy-change regressions.

use reddb::auth::Role;
use reddb::json::{Map, Value as Json};
use reddb::runtime::mvcc::{clear_current_tenant, set_current_tenant};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{as_user, exec, in_memory_runtime};

fn capture(rt: &RedDBRuntime, name: &str, sql: &str, field: &str, expected: &[&str]) -> Json {
    let mut row = Map::new();
    row.insert("name".into(), Json::String(name.into()));
    row.insert("sql".into(), Json::String(sql.into()));
    row.insert(
        "expected".into(),
        Json::Array(expected.iter().map(|s| Json::String((*s).into())).collect()),
    );
    match rt.execute_query(sql) {
        Ok(res) => {
            let mut actual: Vec<String> = res
                .result
                .records
                .iter()
                .map(|r| match r.get(field) {
                    Some(Value::Text(v)) => v.to_string(),
                    other => format!("unexpected field: {other:?}"),
                })
                .collect();
            actual.sort();
            let mut wanted: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
            wanted.sort();
            row.insert("valid".into(), Json::Bool(actual == wanted));
            row.insert(
                "actual".into(),
                Json::Array(actual.into_iter().map(Json::String).collect()),
            );
        }
        Err(err) => {
            row.insert("valid".into(), Json::Bool(false));
            row.insert("error".into(), Json::String(err.to_string()));
        }
    }
    Json::Object(row)
}

fn node_rid(rt: &RedDBRuntime, name: &str) -> Result<u64, Box<dyn std::error::Error>> {
    let res = rt.execute_query(&format!("SELECT rid FROM links WHERE label='{name}'"))?;
    match res.result.records.first().and_then(|r| r.get("rid")) {
        Some(Value::UnsignedInteger(v)) => Ok(*v),
        Some(Value::Integer(v)) => Ok(u64::try_from(*v)?),
        other => Err(format!("expected node RID for {name}, got {other:?}").into()),
    }
}

#[test]
fn restart_restores_owner_policy_and_preserves_revocation() -> Result<(), Box<dyn std::error::Error>>
{
    use reddb::storage::backend::LocalBackend;
    use std::sync::Arc;
    let dir = tempfile::tempdir()?;
    let remote = dir.path().join("objects").join("owned.rdb");
    let open = |worker: &str| {
        let backend = Arc::new(LocalBackend);
        RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join(worker).join("owned.rdb"))
                .with_remote_backend(backend.clone(), remote.to_string_lossy())
                .with_atomic_remote_backend(backend),
        )
    };
    {
        let rt = open("creator")?;
        rt.execute_query("CREATE TABLE notes (id INT, org TEXT, owner TEXT) TENANT BY (org)")?;
        rt.execute_query("INSERT INTO notes (id,org,owner) VALUES (1,'a','writer'),(2,'a','peer'),(3,'b','writer')")?;
        rt.execute_query("CREATE POLICY own ON notes USING (owner=CURRENT_USER())")?;
        rt.checkpoint()?;
    }
    let ids = |rt: &RedDBRuntime, user: &str| {
        set_current_tenant("a".into());
        let res = as_user(user, Role::Write, || {
            rt.execute_query("SELECT id FROM notes ORDER BY id")
        });
        clear_current_tenant();
        res.map(|r| {
            r.result
                .records
                .into_iter()
                .filter_map(|row| row.get("id").cloned())
                .collect::<Vec<_>>()
        })
    };
    {
        let rt = open("replacement")?;
        assert_eq!(ids(&rt, "writer")?, [Value::Integer(1)]);
        assert_eq!(ids(&rt, "peer")?, [Value::Integer(2)]);
        rt.execute_query("BEGIN")?;
        assert!(rt.execute_query("DROP POLICY own ON notes").is_err());
        rt.execute_query("ROLLBACK")?;
        assert_eq!(ids(&rt, "writer")?, [Value::Integer(1)]);
        rt.execute_query(
            "CREATE POLICY own ON notes FOR SELECT TO write USING (owner=CURRENT_USER() AND id=2)",
        )?;
        rt.checkpoint()?;
    }
    {
        let rt = open("revoker")?;
        assert!(ids(&rt, "writer")?.is_empty());
        assert_eq!(ids(&rt, "peer")?, [Value::Integer(2)]);
        rt.execute_query("DROP POLICY own ON notes")?;
        rt.checkpoint()?;
    }
    let rt = open("observer")?;
    assert!(ids(&rt, "writer")?.is_empty());
    assert!(ids(&rt, "peer")?.is_empty());
    rt.execute_query("DROP POLICY IF EXISTS own ON notes")?;
    Ok(())
}

#[test]
fn cold_catalog_validates_policy_kind_and_keeps_legacy_gates_closed(
) -> Result<(), Box<dyn std::error::Error>> {
    use reddb_rql::ast::{PolicyAction, PolicyTargetKind};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("models.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(path.clone()));
    {
        let rt = open()?;
        for sql in [
            "CREATE GRAPH links",
            "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
            "  CREATE POLICY visible ON NODES OF links FOR SELECT TO read USING (label='ação')",
            "CREATE TABLE legacy (id INT)",
            "ALTER TABLE legacy ENABLE ROW LEVEL SECURITY",
        ] {
            rt.execute_query(sql)?;
        }
        rt.checkpoint()?;
    }
    {
        let rt = open()?;
        assert_eq!(
            rt.matching_rls_policies_for_kind(
                "links",
                Some("read"),
                PolicyAction::Select,
                PolicyTargetKind::Nodes
            )
            .len(),
            1
        );
        assert!(rt
            .matching_rls_policies_for_kind(
                "links",
                Some("read"),
                PolicyAction::Select,
                PolicyTargetKind::Edges
            )
            .is_empty());
        assert!(rt.is_rls_enabled("legacy"));
        assert!(rt
            .matching_rls_policies("legacy", Some("read"), PolicyAction::Select)
            .is_empty());
        rt.db().store().try_set_storage_metadata(
            "rls.policies.v1.links",
            &Json::String(
                r#"{"visible":"CREATE POLICY visible ON wrong_table USING (id=1)"}"#.into(),
            ),
        )?;
        rt.checkpoint()?;
    }
    assert!(open()
        .err()
        .is_some_and(|e| e.to_string().contains("invalid stored row policy")));
    Ok(())
}

#[test]
fn recreated_tenant_table_starts_with_its_own_policies() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("recreated.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(path.clone()));
    let create = "CREATE TABLE notes (id INT, org TEXT) TENANT BY (org)";
    {
        let rt = open()?;
        for sql in [
            create,
            "CREATE POLICY first_table ON notes USING (id=7)",
            "DROP TABLE notes",
            create,
            "INSERT INTO notes (id,org) VALUES (1,'a'),(2,'b')",
        ] {
            rt.execute_query(sql)?;
        }
        rt.checkpoint()?;
    }
    let rt = open()?;
    set_current_tenant("a".into());
    let rows = rt.execute_query("SELECT id FROM notes")?.result.records;
    clear_current_tenant();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
    Ok(())
}

#[test]
fn document_graph_vector_policy_corpus() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("db.rdb")))?;
    for sql in [
        "CREATE VECTOR embeddings DIM 2 METRIC cosine",
        "INSERT INTO embeddings VECTOR (dense,content) VALUES ([1.0,0.0],'bob') WITH METADATA (owner='bob')",
        "INSERT INTO embeddings VECTOR (dense,content) VALUES ([0.8,0.6],'alice') WITH METADATA (owner='alice')",
        "CREATE DOCUMENT papers",
        "INSERT INTO papers DOCUMENT VALUES ({name:'alice',owner:'alice'})",
        "INSERT INTO papers DOCUMENT VALUES ({name:'bob',owner:'bob'})",
        "CREATE DOCUMENT public_papers",
        "INSERT INTO public_papers DOCUMENT VALUES ({name:'alice'})",
        "INSERT INTO public_papers DOCUMENT VALUES ({name:'bob'})",
        "CREATE GRAPH links",
        "INSERT INTO links NODE (label,node_type,owner) VALUES ('alice','Paper','alice')",
        "INSERT INTO links NODE (label,node_type,owner) VALUES ('bob','Paper','bob')",
        "CREATE POLICY own_docs ON DOCUMENTS OF papers USING (owner=CURRENT_USER())",
        "CREATE POLICY own_nodes ON NODES OF links USING (properties.owner=CURRENT_USER())",
        "CREATE POLICY visible_edges ON EDGES OF links USING (properties.visible=true)",
    ] {
        rt.execute_query(sql).map_err(|e| format!("{sql}: {e}"))?;
    }
    let (alice_rid, bob_rid) = (node_rid(&rt, "alice")?, node_rid(&rt, "bob")?);
    for (from, to) in [
        (alice_rid, alice_rid),
        (bob_rid, bob_rid),
        (alice_rid, bob_rid),
    ] {
        rt.execute_query(&format!("INSERT INTO links EDGE (label,from,to,visible) VALUES ('provided_by',{from},{to},true)"))?;
    }
    let traversal = "MATCH (p:Paper)-[:provided_by]->(n:Paper) RETURN n.label";
    let mut cases = vec![
        capture(
            &rt,
            "document_fixture_without_rls",
            "SELECT name FROM papers",
            "name",
            &["alice", "bob"],
        ),
        capture(
            &rt,
            "graph_fixture_without_rls",
            "MATCH (n:Paper) RETURN n.label",
            "n.label",
            &["alice", "bob"],
        ),
        capture(
            &rt,
            "vector_fixture_without_rls",
            "VECTOR SEARCH embeddings SIMILAR TO [1.0,0.0] LIMIT 10",
            "content",
            &["alice", "bob"],
        ),
        capture(
            &rt,
            "graph_traversal_without_rls",
            traversal,
            "n.label",
            &["alice", "bob", "bob"],
        ),
    ];
    rt.execute_query("ALTER TABLE papers ENABLE ROW LEVEL SECURITY")?;
    rt.execute_query("ALTER TABLE links ENABLE ROW LEVEL SECURITY")?;
    let syntax =
        "CREATE POLICY own_vectors ON VECTORS OF embeddings USING (metadata.owner=CURRENT_USER())";
    let res = rt.execute_query(syntax);
    let mut rec = Map::new();
    rec.insert(
        "name".into(),
        Json::String("vector_policy_documented_syntax".into()),
    );
    rec.insert("sql".into(), Json::String(syntax.into()));
    rec.insert("valid".into(), Json::Bool(res.is_ok()));
    if let Err(err) = res {
        rec.insert("error".into(), Json::String(err.to_string()));
        rt.execute_query(
            "CREATE POLICY own_vectors ON embeddings USING (metadata.owner=CURRENT_USER())",
        )?;
    }
    rt.execute_query("ALTER TABLE embeddings ENABLE ROW LEVEL SECURITY")?;
    cases.push(Json::Object(rec));

    let search = "VECTOR SEARCH embeddings SIMILAR TO [1.0,0.0] LIMIT 1";
    for (i, user) in ["alice", "bob", "alice", "nobody"].into_iter().enumerate() {
        let expected: &[&str] = if user == "nobody" {
            &[]
        } else {
            std::slice::from_ref(&user)
        };
        as_user(user, Role::Read, || {
            for (name, sql, field, exp) in [
                (format!("identity_{user}_{i}"), "SELECT CURRENT_USER() AS principal", "principal", std::slice::from_ref(&user)),
                (format!("vector_rls_{user}_{}", cases.len()), search, "content", expected),
                (format!("document_rls_{user}_{i}"), "SELECT name FROM papers", "name", expected),
                (format!("graph_rls_{user}_{i}"), "MATCH (n:Paper) RETURN n.label", "n.label", expected),
                (format!("graph_traversal_rls_{user}_{i}"), traversal, "n.label", expected),
                (format!("join_rls_{user}_{i}"), "SELECT d.name FROM papers d JOIN VECTOR SEARCH embeddings SIMILAR TO [1.0,0.0] LIMIT 10 AS v ON d.name=v.content", "d.name", expected),
                (format!("vector_leaf_join_rls_{user}_{i}"), "SELECT v.content FROM public_papers d JOIN VECTOR SEARCH embeddings SIMILAR TO [1.0,0.0] LIMIT 10 AS v ON d.name=v.content", "v.content", expected),
            ] {
                cases.push(capture(&rt, &name, sql, field, exp));
            }
        });
    }
    rt.execute_query("DROP POLICY own_vectors ON embeddings")?;
    cases.push(as_user("alice", Role::Read, || {
        capture(&rt, "vector_no_matching_policy", search, "content", &[])
    }));
    rt.execute_query("DROP POLICY own_docs ON papers")?;
    rt.execute_query("CREATE POLICY legacy_docs ON papers USING (owner=CURRENT_USER())")?;
    cases.push(as_user("alice", Role::Read, || {
        capture(
            &rt,
            "document_legacy_policy_alice",
            "SELECT name FROM papers",
            "name",
            &["alice"],
        )
    }));
    rt.execute_query("DROP POLICY visible_edges ON links")?;
    rt.execute_query("CREATE POLICY all_edges ON EDGES OF links USING (true)")?;
    cases.push(as_user("alice", Role::Read, || {
        capture(
            &rt,
            "graph_traversal_unconditional_edge_policy_alice",
            traversal,
            "n.label",
            &["alice"],
        )
    }));

    let failures: Vec<_> = cases
        .iter()
        .filter(|c| c.get("valid") != Some(&Json::Bool(true)))
        .collect();
    assert!(failures.is_empty(), "policy corpus failures: {failures:?}");
    Ok(())
}

#[test]
fn graph_policy_changes_invalidate_cached_paths() {
    let dir = tempfile::tempdir().expect("tempdir");
    for options in [
        RedDBOptions::in_memory(),
        RedDBOptions::persistent(dir.path().join("policy.rdb")),
    ] {
        let rt = RedDBRuntime::with_options(options).expect("runtime");
        exec(&rt, "CREATE GRAPH links");
        exec(
            &rt,
            "INSERT INTO links NODE (label,node_type) VALUES ('alice','Paper')",
        );
        let id = node_rid(&rt, "alice").expect("node rid");
        exec(&rt, &format!("INSERT INTO links EDGE (label,from,to,visible) VALUES ('provided_by',{id},{id},true)"));
        for sql in [
            "CREATE POLICY nodes ON NODES OF links USING (true)",
            "CREATE POLICY edges ON EDGES OF links USING (true)",
            "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
        ] {
            exec(&rt, sql);
        }
        let query = "MATCH (p:Paper)-[:provided_by]->(n:Paper) RETURN n.label";
        for _ in 0..2 {
            assert_eq!(exec(&rt, query).result.records.len(), 1);
        }
        exec(&rt, "DROP POLICY edges ON links");
        assert!(exec(&rt, query).result.records.is_empty());
        exec(&rt, "CREATE POLICY edges ON EDGES OF links USING (false)");
        assert!(exec(&rt, query).result.records.is_empty());
        exec(&rt, "DROP POLICY edges ON links");
        exec(&rt, "CREATE POLICY edges ON EDGES OF links USING (true)");
        assert_eq!(exec(&rt, query).result.records.len(), 1);
    }
}

#[test]
fn typed_policy_targets_preserve_kind_and_role_boundaries() {
    let rt = in_memory_runtime();
    for target in [
        "NODES",
        "EDGES",
        "VECTORS",
        "MESSAGES",
        "POINTS",
        "DOCUMENTS",
    ] {
        exec(
            &rt,
            &format!("CREATE POLICY typed ON {target} OF fixture FOR SELECT TO read USING (true)"),
        );
        exec(&rt, "DROP POLICY typed ON fixture");
    }
    for sql in [
        "CREATE TABLE private_rows (name TEXT)",
        "INSERT INTO private_rows (name) VALUES ('private')",
        "CREATE POLICY docs_only ON DOCUMENTS OF private_rows USING (true)",
        "ALTER TABLE private_rows ENABLE ROW LEVEL SECURITY",
        "CREATE DOCUMENT docs",
        "INSERT INTO docs DOCUMENT VALUES ({name:'private'})",
        "CREATE POLICY docs_admin ON DOCUMENTS OF docs FOR SELECT TO admin USING (true)",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
    ] {
        exec(&rt, sql);
    }
    let (table, docs) = as_user("alice", Role::Read, || {
        (
            rt.execute_query("SELECT name FROM private_rows"),
            rt.execute_query("SELECT name FROM docs"),
        )
    });
    assert!(table.expect("wrong model denied").result.records.is_empty());
    assert!(docs.expect("wrong role denied").result.records.is_empty());
}

#[test]
fn graph_property_namespace_matches_static_and_dynamic_predicates() {
    let rt = in_memory_runtime();
    for sql in [
        "CREATE GRAPH links",
        "INSERT INTO links NODE (label,node_type,owner,visible) VALUES ('alice','Paper','alice',true)",
        "INSERT INTO links NODE (label,node_type,owner,visible) VALUES ('bob','Paper','bob',false)",
        "CREATE POLICY nodes ON NODES OF links USING (properties.visible=true)",
    ] {
        exec(&rt, sql);
    }
    let id = node_rid(&rt, "alice").expect("visible endpoint");
    exec(&rt, "ALTER TABLE links ENABLE ROW LEVEL SECURITY");
    for visible in [true, false] {
        exec(&rt, &format!("INSERT INTO links EDGE (label,from,to,visible) VALUES ('provided_by',{id},{id},{visible})"));
    }
    exec(
        &rt,
        "CREATE POLICY edges ON EDGES OF links USING (properties.visible=true)",
    );
    for (name, sql) in [
        (
            "hidden edge",
            "MATCH (p:Paper)-[:provided_by]->(n:Paper) RETURN n.label",
        ),
        ("static node namespace", "MATCH (n:Paper) RETURN n.label"),
    ] {
        let res = capture(&rt, name, sql, "n.label", &["alice"]);
        assert_eq!(res.get("valid"), Some(&Json::Bool(true)), "{res:?}");
    }
    exec(&rt, "DROP POLICY nodes ON links");
    exec(
        &rt,
        "CREATE POLICY nodes ON NODES OF links USING (properties.owner=CURRENT_USER())",
    );
    let res = as_user("bob", Role::Read, || {
        capture(
            &rt,
            "dynamic node namespace",
            "MATCH (n:Paper) RETURN n.label",
            "n.label",
            &["bob"],
        )
    });
    assert_eq!(res.get("valid"), Some(&Json::Bool(true)), "{res:?}");
}
