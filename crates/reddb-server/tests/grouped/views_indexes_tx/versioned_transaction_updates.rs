use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const CHILD_PATH: &str = "REDDB_VERSIONED_TRANSACTION_CRASH_PATH";
const ENDS: [&str; 3] = ["rollback", "open", "commit"];

fn open(path: &Path, primary: bool) -> RedDBRuntime {
    let mut options = RedDBOptions::persistent(path).with_auto_checkpoint(0);
    if primary {
        options = options.with_replication(ReplicationConfig::primary());
    }
    RedDBRuntime::with_options(options).expect("")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb_server::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn insert(rt: &RedDBRuntime, sql: &str) -> Value {
    only(rt, &format!("{sql} RETURNING rid"), "rid")
}

fn seed(rt: &RedDBRuntime, end: &str) {
    exec(rt, &format!("CREATE GRAPH g_{end}"));
    exec(rt, &format!("CREATE CONFIG c_{end}"));
    let node = |label: &str| {
        insert(
            rt,
            &format!("INSERT INTO g_{end} NODE (label, score) VALUES ('{label}', 1)"),
        )
    };
    let (from, to) = (node("changed"), node("other"));
    insert(
        rt,
        &format!(
            "INSERT INTO g_{end} EDGE (label, from_rid, to_rid, weight)              VALUES ('knows', {from}, {to}, 1.0)"
        ),
    );
    exec(rt, &format!("PUT CONFIG c_{end} theme = 'old'"));
    exec(rt, &format!("PUT CONFIG c_{end} locale = 'old'"));
}

fn statements(end: &str) -> [String; 4] {
    [
        format!("UPDATE g_{end} NODES SET score = 2 WHERE label = 'changed'"),
        format!("UPDATE g_{end} EDGES SET weight = 2.0 WHERE label = 'knows'"),
        format!("PUT CONFIG c_{end} theme = 'new'"),
        format!("DELETE CONFIG c_{end} locale"),
    ]
}

fn change(rt: &RedDBRuntime, end: &str) {
    exec(rt, "BEGIN");
    for sql in statements(end) {
        exec(rt, &sql);
    }
    match end {
        "rollback" => {
            exec(rt, "ROLLBACK");
        }
        "commit" => {
            exec(rt, "COMMIT");
        }
        _ => {}
    }
}

fn only(rt: &RedDBRuntime, sql: &str, field: &str) -> Value {
    let result = exec(rt, sql);
    assert_eq!(result.result.records.len(), 1);
    result.result.records[0]
        .get(field)
        .unwrap_or_else(|| panic!("{sql}: no {field}"))
        .clone()
}

fn verify(rt: &RedDBRuntime, end: &str, when: &str) {
    let new = end == "commit";
    let graph = |field: &str, label: &str| {
        only(
            rt,
            &format!("SELECT {field} FROM g_{end} WHERE label = '{label}'"),
            field,
        )
    };
    let score = Value::Integer(if new { 2 } else { 1 });
    let weight = Value::Float(if new { 2.0 } else { 1.0 });
    assert_eq!(graph("score", "changed"), score);
    assert_eq!(graph("score", "other"), Value::Integer(1));
    assert_eq!(graph("weight", "knows"), weight);
    let config = |key: &str, field: &str| only(rt, &format!("GET CONFIG c_{end} {key}"), field);
    assert_eq!(
        config("theme", "value"),
        Value::text(if new { "new" } else { "old" })
    );
    assert_eq!(config("locale", "tombstone"), Value::Boolean(new));
}

fn child(path: &Path, primary: bool) -> ! {
    let rt = open(path, primary);
    for (number, end) in ENDS.into_iter().enumerate() {
        set_current_connection_id(8100 + number as u64);
        change(&rt, end);
    }
    std::fs::write(path.with_extension("ready"), b"committed").expect("");
    loop {
        std::thread::park();
    }
}

fn run_and_kill(test: &str, path: &Path) {
    let ready = path.with_extension("ready");
    let mut process = Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            &format!("versioned_transaction_updates::{test}"),
            "--nocapture",
        ])
        .env(CHILD_PATH, path)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ready.exists() {
        assert!(process.try_wait().expect("").is_none());
        if Instant::now() >= deadline {
            process.kill().expect("");
            panic!();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().expect("");
    assert!(!process.wait().expect("").success());
}

fn survives_a_kill(test: &str, primary: bool) {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        child(Path::new(&path), primary);
    }
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("versions.rdb");
    {
        let rt = open(&path, primary);
        for end in ENDS {
            seed(&rt, end);
            rt.vcs_set_versioned(&format!("g_{end}"), true).expect("");
            rt.vcs_set_versioned(&format!("c_{end}"), true).expect("");
        }
        rt.checkpoint().expect("");
        rt.graceful_shutdown(false).expect("");
    }
    run_and_kill(test, &path);
    for when in ["after the kill", "after a checkpoint and a second start"] {
        let rt = open(&path, primary);
        set_current_connection_id(9100);
        for end in ENDS {
            verify(&rt, end, when);
        }
        rt.checkpoint().expect("");
        clear_current_connection_id();
        rt.graceful_shutdown(false).expect("");
    }
}

#[test]
fn versioned_changes_follow_their_transaction_through_a_kill() {
    survives_a_kill(
        "versioned_changes_follow_their_transaction_through_a_kill",
        false,
    );
}

#[test]
fn versioned_changes_follow_their_transaction_through_a_kill_of_a_primary() {
    survives_a_kill(
        "versioned_changes_follow_their_transaction_through_a_kill_of_a_primary",
        true,
    );
}

#[test]
fn changes_without_old_versions_stay_refused_in_a_transaction() {
    let rt = RedDBRuntime::in_memory().expect("");
    seed(&rt, "plain");
    set_current_connection_id(8200);
    for sql in statements("plain") {
        exec(&rt, "BEGIN");
        let answer = rt.execute_query(&sql);
        exec(&rt, "ROLLBACK");
        match answer {
            Err(RedDBError::InvalidOperation(text)) => {
                assert!(text.contains("VERSIONED"))
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    verify(&rt, "plain", "after the refusals");
    clear_current_connection_id();
}
