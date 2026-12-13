use crate::support::{exec, in_memory_runtime};
use reddb::application::ports::RuntimeEntityPort;
use reddb::application::{
    Author, CheckoutInput, CheckoutTarget, CreateBranchInput, CreateCommitInput, DeleteEntityInput,
    MergeInput, MergeOpts, PatchEntityInput, ResetInput, ResetMode, StatusInput,
};
use reddb::catalog::{
    GraphContract, GraphEdgeContract, GraphPropertyContract, GraphVertexContract,
};
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

const CONNECTION: u64 = 9501;

fn contract() -> GraphContract {
    GraphContract {
        vertex_types: BTreeMap::from([
            (
                "Person".into(),
                GraphVertexContract {
                    properties: BTreeMap::from([(
                        "age".into(),
                        GraphPropertyContract {
                            data_type: "INT".into(),
                            required: true,
                        },
                    )]),
                },
            ),
            ("Company".into(), GraphVertexContract::default()),
        ]),
        edge_types: BTreeMap::from([(
            "WORKS_AT".into(),
            GraphEdgeContract {
                from_type: "Person".into(),
                to_type: "Company".into(),
                properties: BTreeMap::new(),
            },
        )]),
    }
}

fn setup(rt: &RedDBRuntime, versioned: bool) {
    set_current_connection_id(CONNECTION);
    exec(rt, "CREATE GRAPH people");
    if versioned {
        rt.vcs_set_versioned("people", true).expect("versioned");
    }
    rt.set_graph_contract("people", Some(contract()))
        .expect("set contract");
    exec(rt, "INSERT INTO people NODE (label,node_type,age) VALUES ('alice','Person',30),('acme','Company',NULL)");
}

fn edge(rt: &RedDBRuntime) {
    exec(
        rt,
        "INSERT INTO people EDGE (label,\"from\",\"to\") VALUES ('WORKS_AT','alice','acme')",
    );
}

fn scan_len(rt: &RedDBRuntime) -> usize {
    rt.scan_collection("people", None, 20)
        .expect("scan")
        .items
        .len()
}

fn head_commit(rt: &RedDBRuntime) -> Option<String> {
    rt.vcs_status(StatusInput {
        connection_id: CONNECTION,
    })
    .expect("status")
    .head_commit
}

fn author() -> Author {
    Author {
        name: "test".into(),
        email: "test@reddb.io".into(),
    }
}

fn commit(rt: &RedDBRuntime) -> String {
    rt.vcs_commit(CreateCommitInput {
        connection_id: CONNECTION,
        message: "checkpoint".into(),
        author: author(),
        committer: None,
        amend: false,
        allow_empty: true,
    })
    .expect("commit")
    .hash
}

fn branch(rt: &RedDBRuntime, name: &str) {
    rt.vcs_branch_create(CreateBranchInput {
        connection_id: CONNECTION,
        name: name.into(),
        from: None,
    })
    .expect("branch");
}

fn checkout(rt: &RedDBRuntime, branch: &str) {
    rt.vcs_checkout(CheckoutInput {
        connection_id: CONNECTION,
        target: CheckoutTarget::Branch(branch.into()),
        force: false,
    })
    .expect("checkout");
}

fn http(rt: &RedDBRuntime, method: &str, path: &str, body: &str) -> (u16, serde_json::Value) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("addr");
    let server = reddb::server::RedDBServer::new(rt.clone());
    let worker = std::thread::spawn(move || server.serve_one_on(listener));
    let mut stream = TcpStream::connect(address).expect("connect");
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .expect("timeout");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("write");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read");
    worker.join().expect("join").expect("serve");
    let (head, body) = response.split_once("\r\n\r\n").expect("http split");
    (
        head.split_whitespace()
            .nth(1)
            .expect("status")
            .parse()
            .expect("status u16"),
        serde_json::from_str(body).expect("json"),
    )
}

#[test]
fn optional_contract_validates_existing_data_and_rejects_invalid_batches() {
    let rt = in_memory_runtime();
    set_current_connection_id(CONNECTION);
    exec(&rt, "CREATE GRAPH people");
    exec(
        &rt,
        "INSERT INTO people NODE (label,node_type) VALUES ('legacy','Unknown')",
    );
    assert!(rt.set_graph_contract("people", Some(contract())).is_err());
    assert!(rt.graph_contract("people").expect("get").is_none());
    exec(&rt, "DELETE FROM people");
    rt.set_graph_contract("people", Some(contract()))
        .expect("set");
    for sql in [
        "INSERT INTO people NODE (label,node_type,age) VALUES ('valid','Person',30),('bad','Unknown',30)",
        "INSERT INTO people NODE (label,node_type) VALUES ('missing','Person')",
        "INSERT INTO people NODE (label,node_type,age) VALUES ('null','Person',NULL)",
        "INSERT INTO people NODE (label,node_type,age) VALUES ('wrong','Person','thirty')",
        "INSERT INTO people NODE (label,node_type,age) VALUES ('Person',['Person','Company'],30)",
    ] {
        assert!(rt.execute_query(sql).is_err(), "{sql}");
        assert_eq!(scan_len(&rt), 0, "atomic rejection: {sql}");
    }
    rt.set_graph_contract("people", None).expect("clear");
    exec(
        &rt,
        "INSERT INTO people NODE (label,node_type) VALUES ('legacy','Unknown')",
    );
    clear_current_connection_id();
}

#[test]
fn graph_contract_does_not_resolve_endpoints_from_another_tenant() {
    let rt = in_memory_runtime();
    set_current_connection_id(CONNECTION);
    exec(&rt, "CREATE GRAPH people");
    rt.register_tenant_table("people", "tenant_id");
    rt.set_graph_contract("people", Some(contract()))
        .expect("set");
    let alice = rt
        .db()
        .node("people", "alice")
        .node_type("Person")
        .property("age", 30i64)
        .property("tenant_id", "acme")
        .save()
        .expect("alice");
    let company = rt
        .db()
        .node("people", "company")
        .node_type("Company")
        .property("tenant_id", "globex")
        .save()
        .expect("company");
    assert!(rt
        .db()
        .edge("people", "WORKS_AT")
        .from(alice)
        .to(company)
        .property("tenant_id", "acme")
        .save()
        .is_err());
    let local = rt
        .db()
        .node("people", "company")
        .node_type("Company")
        .property("tenant_id", "acme")
        .save()
        .expect("local");
    rt.db()
        .edge("people", "WORKS_AT")
        .from(alice)
        .to(local)
        .property("tenant_id", "acme")
        .save()
        .expect("edge");
    clear_current_connection_id();
}

#[test]
fn graph_contract_rejects_invalid_history_as_new_head() {
    let rt = in_memory_runtime();
    set_current_connection_id(CONNECTION);
    exec(&rt, "CREATE GRAPH people");
    rt.vcs_set_versioned("people", true).expect("versioned");
    exec(
        &rt,
        "INSERT INTO people NODE (label,node_type) VALUES ('bad','Unknown')",
    );
    let invalid = commit(&rt);
    exec(&rt, "DELETE FROM people");
    let valid = commit(&rt);
    rt.set_graph_contract("people", Some(contract()))
        .expect("set");
    assert!(rt
        .vcs_reset(ResetInput {
            connection_id: CONNECTION,
            target: invalid.clone(),
            mode: ResetMode::Hard
        })
        .is_err());
    assert_eq!(head_commit(&rt), Some(valid));
    assert_eq!(
        exec(
            &rt,
            &format!("SELECT * FROM people AS OF COMMIT '{invalid}'")
        )
        .result
        .records
        .len(),
        1
    );
    clear_current_connection_id();
}

#[test]
fn graph_contract_definition_checks_types_endpoints_and_json_shape() {
    let expected = contract();
    assert_eq!(
        GraphContract::from_json(&expected.to_json().expect("json")).expect("parse"),
        expected
    );
    let mut invalid = expected.clone();
    invalid
        .edge_types
        .get_mut("WORKS_AT")
        .expect("edge")
        .to_type = "Missing".into();
    assert!(invalid.validate().is_err());
    let mut invalid = expected.clone();
    invalid
        .vertex_types
        .get_mut("Person")
        .expect("vertex")
        .properties
        .get_mut("age")
        .expect("prop")
        .data_type = "NOT_A_TYPE".into();
    assert!(invalid.validate().is_err());
    for json in [
        r#"{"vertex_types":{}}"#,
        r#"{"vertex_types":{"Person":{}},"inheritance":true}"#,
        r#"{"vertex_types":{"Person":{"properties":{"age":{"data_type":"INT","required":"yes"}}}}}"#,
    ] {
        assert!(GraphContract::from_json(json).is_err(), "{json}");
    }
}

#[test]
fn endpoints_and_native_mutations_enforce_one_concrete_type() {
    for versioned in [false, true] {
        let rt = in_memory_runtime();
        setup(&rt, versioned);
        edge(&rt);
        for sql in [
            "INSERT INTO people EDGE (label,\"from\",\"to\") VALUES ('WORKS_AT','acme','alice')",
            "INSERT INTO people EDGE (label,\"from\",\"to\") VALUES ('UNKNOWN','alice','acme')",
            "UPDATE people NODES SET node_type='Company' WHERE label='alice'",
            "UPDATE people NODES SET age='invalid' WHERE label='alice'",
            "DELETE FROM people WHERE label='acme'",
        ] {
            assert!(rt.execute_query(sql).is_err(), "{sql}");
        }
        let alice = rt.scan_collection("people", None, 20).expect("scan").items.into_iter()
            .find(|e| matches!(&e.kind, reddb::storage::EntityKind::GraphNode(n) if n.label == "alice"))
            .expect("alice");
        assert!(rt
            .delete_entity(DeleteEntityInput {
                collection: "people".into(),
                id: alice.logical_id()
            })
            .is_err());
        rt.patch_entity(PatchEntityInput {
            collection: "people".into(),
            id: alice.logical_id(),
            payload: reddb::json::from_str(r#"{"fields":{"age":31}}"#).expect("json"),
            operations: vec![],
        })
        .expect("valid patch");
        assert!(rt
            .patch_entity(PatchEntityInput {
                collection: "people".into(),
                id: alice.logical_id(),
                payload: reddb::json::from_str(r#"{"fields":{"age":"bad"}}"#).expect("json"),
                operations: vec![],
            })
            .is_err());
        assert!(rt
            .db()
            .node("people", "bad")
            .node_type("Person")
            .property("age", "wrong")
            .save()
            .is_err());
        assert!(rt
            .db()
            .node("people", "bob")
            .node_type("Person")
            .property("age", 25i64)
            .link_to(alice.logical_id(), "WORKS_AT")
            .save()
            .is_err());
        assert_eq!(scan_len(&rt), 3);
        exec(&rt, "BEGIN");
        exec(&rt, "DELETE FROM people");
        assert_eq!(scan_len(&rt), 0);
        exec(&rt, "ROLLBACK");
        assert_eq!(scan_len(&rt), 3);
        clear_current_connection_id();
    }
}

#[test]
fn graph_contract_rejects_commit_write_skew() {
    for edge_first in [false, true] {
        let rt = in_memory_runtime();
        setup(&rt, false);
        exec(&rt, "BEGIN");
        set_current_connection_id(CONNECTION + 1);
        exec(&rt, "BEGIN");
        exec(&rt, "DELETE FROM people WHERE label='acme'");
        set_current_connection_id(CONNECTION);
        edge(&rt);
        if edge_first {
            exec(&rt, "COMMIT");
            set_current_connection_id(CONNECTION + 1);
        } else {
            set_current_connection_id(CONNECTION + 1);
            exec(&rt, "COMMIT");
            set_current_connection_id(CONNECTION);
        }
        assert!(
            rt.execute_query("COMMIT").is_err(),
            "second commit must reject a dangling edge"
        );
        assert_eq!(scan_len(&rt), if edge_first { 3 } else { 1 });
        clear_current_connection_id();
    }
}

#[test]
fn graph_contract_is_durable_for_embedded_and_paged_storage() {
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("graph.rdb");
        let open = || {
            let opts = RedDBOptions::persistent(&path);
            let opts = if paged {
                opts.with_storage_profile(StorageDeployPreset::Serverless.selection())
                    .expect("profile")
            } else {
                opts
            };
            RedDBRuntime::with_options(opts).expect("open")
        };
        {
            let rt = open();
            setup(&rt, true);
            edge(&rt);
            rt.checkpoint().expect("checkpoint");
        }
        let rt = open();
        assert_eq!(rt.graph_contract("people").expect("get"), Some(contract()));
        assert!(rt
            .execute_query("DELETE FROM people WHERE label='acme'")
            .is_err());
        exec(&rt, "UPDATE people NODES SET age=32 WHERE label='alice'");
        clear_current_connection_id();
    }
}

#[test]
fn merge_revalidates_combined_graph_without_advancing_head() {
    let rt = in_memory_runtime();
    setup(&rt, true);
    commit(&rt);
    branch(&rt, "agent");
    checkout(&rt, "agent");
    edge(&rt);
    commit(&rt);
    checkout(&rt, "main");
    exec(&rt, "DELETE FROM people WHERE label='acme'");
    let head = commit(&rt);
    assert!(rt
        .vcs_merge(MergeInput {
            connection_id: CONNECTION,
            from: "agent".into(),
            opts: MergeOpts::default(),
            author: author(),
        })
        .is_err());
    assert_eq!(head_commit(&rt), Some(head));
    assert_eq!(scan_len(&rt), 1);
    clear_current_connection_id();
}

#[test]
fn enabling_contract_validates_all_live_branches() {
    let rt = in_memory_runtime();
    set_current_connection_id(CONNECTION);
    exec(&rt, "CREATE GRAPH people");
    rt.vcs_set_versioned("people", true).expect("versioned");
    commit(&rt);
    branch(&rt, "agent");
    checkout(&rt, "agent");
    exec(
        &rt,
        "INSERT INTO people NODE (label,node_type) VALUES ('bad','Unknown')",
    );
    checkout(&rt, "main");
    assert!(rt.set_graph_contract("people", Some(contract())).is_err());
    assert!(rt.graph_contract("people").expect("get").is_none());
    clear_current_connection_id();
}

#[test]
fn http_contract_round_trip_enforces_writes_and_single_type_payloads() {
    let rt = in_memory_runtime();
    set_current_connection_id(CONNECTION);
    exec(&rt, "CREATE GRAPH people");
    let route = "/v1/collections/people/graph/contract";
    let contract_json = contract().to_json().expect("json");
    assert_eq!(http(&rt, "GET", route, "").1, serde_json::Value::Null);
    assert_eq!(http(&rt, "PUT", route, &contract_json).0, 200);
    assert_eq!(
        http(&rt, "GET", route, "").1,
        serde_json::from_str::<serde_json::Value>(&contract_json).expect("val")
    );
    for bad in [
        r#"{"label":"Person","node_type":["Person","Company"],"properties":{"age":30}}"#,
        r#"{"label":"alice","node_type":"Person"}"#,
    ] {
        assert!(http(&rt, "POST", "/collections/people/nodes", bad).0 >= 400);
    }
    assert_eq!(
        http(
            &rt,
            "POST",
            "/collections/people/nodes",
            r#"{"label":"alice","node_type":"Person","properties":{"age":30}}"#
        )
        .0,
        200
    );
    exec(
        &rt,
        "INSERT INTO people NODE (label,node_type) VALUES ('database','Company')",
    );
    exec(
        &rt,
        "INSERT INTO people EDGE (label,from,to) VALUES ('WORKS_AT','alice','database')",
    );
    let (status, result) = http(
        &rt,
        "POST",
        "/hybrid/search",
        r#"{"collections":["people"],"query":"database","graph":{"edge_labels":["WORKS_AT"],"node_type":"Person"},"limit":10}"#,
    );
    assert_eq!(status, 200, "{result}");
    assert!(
        result.to_string().contains("alice"),
        "relation-only match: {result}"
    );
    assert!(
        result.to_string().contains("hop_distance"),
        "relation explanation: {result}"
    );
    assert_eq!(http(&rt, "PUT", route, "null").0, 200);
    assert!(rt.graph_contract("people").expect("get").is_none());
    clear_current_connection_id();
}
