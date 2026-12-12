//! #918 / ADR 0035 — leaderboard rank end-to-end tests.

use std::sync::{mpsc, Arc};
use std::thread;

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\n  -> {e}"))
}

fn get_u64(rec: &UnifiedRecord, col: &str) -> u64 {
    match rec.get(col) {
        Some(Value::UnsignedInteger(n)) => *n,
        Some(Value::Integer(n)) => *n as u64,
        other => panic!("{col} missing/typed wrong: {other:?}"),
    }
}

fn get_text(rec: &UnifiedRecord, col: &str) -> String {
    match rec.get(col) {
        Some(Value::Text(t)) => t.to_string(),
        other => panic!("{col} missing/typed wrong: {other:?}"),
    }
}

fn rank_of(rt: &RedDBRuntime, sql: &str) -> Option<u64> {
    exec(rt, sql)
        .result
        .records
        .first()
        .and_then(|rec| match rec.get("rank") {
            Some(Value::UnsignedInteger(n)) => Some(*n),
            Some(Value::Integer(n)) => Some(*n as u64),
            _ => None,
        })
}

fn rank_range_rows(rt: &RedDBRuntime, sql: &str) -> Vec<(u64, u64, String)> {
    exec(rt, sql)
        .result
        .records
        .iter()
        .map(|rec| {
            (
                get_u64(rec, "rank"),
                get_u64(rec, "rid"),
                get_text(rec, "name"),
            )
        })
        .collect()
}

fn query_snapshot(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let res = exec(rt, sql).result;
    let rows = res
        .records
        .iter()
        .map(|r| {
            res.columns
                .iter()
                .map(|c| r.get(c).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    (res.columns, rows)
}

struct ApproxRow {
    rank: u64,
    percentile: f64,
    approximate: bool,
}

fn approx_rank_of(rt: &RedDBRuntime, sql: &str) -> Option<ApproxRow> {
    let res = exec(rt, sql);
    let rec = res.result.records.first()?;
    let percentile = match rec.get("percentile") {
        Some(Value::Float(f)) => *f,
        Some(Value::Integer(n)) => *n as f64,
        Some(Value::UnsignedInteger(n)) => *n as f64,
        other => panic!("percentile missing: {other:?}"),
    };
    let Some(Value::Boolean(approximate)) = rec.get("approximate") else {
        panic!("approximate missing: {:?}", rec.get("approximate"));
    };
    Some(ApproxRow {
        rank: get_u64(rec, "rank"),
        percentile,
        approximate: *approximate,
    })
}

fn rid_of(rt: &RedDBRuntime, table: &str, name: &str) -> u64 {
    exec(rt, &format!("SELECT * FROM {table}"))
        .result
        .records
        .iter()
        .find(|r| matches!(r.get("name"), Some(Value::Text(t)) if t.as_ref() == name))
        .map(|r| get_u64(r, "rid"))
        .unwrap_or_else(|| panic!("no row named {name} in {table}"))
}

fn seed_players(rt: &RedDBRuntime, rows: &[(&str, i64)]) {
    exec(rt, "CREATE TABLE players (name TEXT, score INT)");
    for (name, score) in rows {
        exec(
            rt,
            &format!("INSERT INTO players (name, score) VALUES ('{name}', {score})"),
        );
    }
}

fn seed_uniform(rt: &RedDBRuntime, n: u64) {
    exec(rt, "CREATE TABLE players (name TEXT, score INT)");
    for v in 1..=n {
        exec(
            rt,
            &format!("INSERT INTO players (name, score) VALUES ('p{v}', {v})"),
        );
    }
}

#[test]
fn ranking_is_declared_as_a_catalog_capability() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE players (name TEXT, score INT)");
    exec(
        &rt,
        "CREATE RANKING top_players ON players (score DESC) TOP 100",
    );
    let shown = exec(&rt, "SHOW RANKINGS");
    assert_eq!(shown.result.records.len(), 1);
    let rec = &shown.result.records[0];
    assert_eq!(get_text(rec, "name"), "top_players");
    assert_eq!(get_text(rec, "table"), "players");
    assert_eq!(get_text(rec, "column"), "score");
    assert_eq!(get_text(rec, "direction"), "DESC");
    assert_eq!(rec.get("top_k"), Some(&Value::UnsignedInteger(100)));
    assert!(rt.execute_query("SELECT * FROM top_players").is_err());
    assert!(rt
        .execute_query("CREATE RANKING top_players ON players (score)")
        .is_err());
}

#[test]
fn rank_of_row_agrees_with_order_by_and_window_rank() {
    let rt = runtime();
    seed_players(
        &rt,
        &[
            ("alice", 100),
            ("bob", 80),
            ("eve", 80),
            ("carol", 60),
            ("dave", 40),
        ],
    );
    exec(&rt, "CREATE RANKING r ON players (score DESC)");

    for (name, want) in [
        ("alice", 1),
        ("bob", 2),
        ("eve", 2),
        ("carol", 4),
        ("dave", 5),
    ] {
        let id = rid_of(&rt, "players", name);
        assert_eq!(rank_of(&rt, &format!("RANK OF {id} IN r")), Some(want));
    }
    let mut by_name: Vec<_> = exec(
        &rt,
        "SELECT name, RANK() OVER (ORDER BY score DESC) AS rnk FROM players",
    )
    .result
    .records
    .iter()
    .map(|r| (get_text(r, "name"), get_u64(r, "rnk") as i64))
    .collect();
    by_name.sort();
    assert_eq!(
        by_name,
        vec![
            ("alice".into(), 1),
            ("bob".into(), 2),
            ("carol".into(), 4),
            ("dave".into(), 5),
            ("eve".into(), 2),
        ]
    );
    assert_eq!(rank_of(&rt, "RANK OF 999999 IN r"), None);
}

#[test]
fn rows_beyond_the_top_k_head_return_no_exact_rank() {
    let rt = runtime();
    seed_players(&rt, &[("a", 100), ("b", 90), ("c", 80), ("d", 70)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 2");
    for (name, want) in [("a", Some(1)), ("b", Some(2)), ("c", None), ("d", None)] {
        let id = rid_of(&rt, "players", name);
        assert_eq!(rank_of(&rt, &format!("RANK OF {id} IN r")), want);
    }
}

#[test]
fn uncommitted_row_in_another_transaction_does_not_shift_rank() {
    let rt = Arc::new(runtime());
    seed_players(&rt, &[("alice", 100), ("carol", 60)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC)");
    let carol = rid_of(&rt, "players", "carol");
    assert_eq!(rank_of(&rt, &format!("RANK OF {carol} IN r")), Some(2));

    let (inserted_tx, inserted_rx) = mpsc::channel::<()>();
    let (commit_tx, commit_rx) = mpsc::channel::<()>();
    let writer = rt.clone();
    let handle = thread::spawn(move || {
        set_current_connection_id(2);
        exec(&writer, "BEGIN");
        exec(
            &writer,
            "INSERT INTO players (name, score) VALUES ('dave', 90)",
        );
        inserted_tx.send(()).unwrap();
        commit_rx.recv().unwrap();
        exec(&writer, "COMMIT");
        clear_current_connection_id();
    });

    inserted_rx.recv().unwrap();
    assert_eq!(rank_of(&rt, &format!("RANK OF {carol} IN r")), Some(2));
    commit_tx.send(()).unwrap();
    handle.join().unwrap();
    assert_eq!(rank_of(&rt, &format!("RANK OF {carol} IN r")), Some(3));
}

#[test]
fn rank_reads_honor_tenant_rls() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE TABLE players (name TEXT, tenant_id TEXT, score INT)",
    );
    exec(
        &rt,
        "INSERT INTO players (name, tenant_id, score) VALUES ('alice', 'acme', 100)",
    );
    exec(
        &rt,
        "INSERT INTO players (name, tenant_id, score) VALUES ('zoe', 'globex', 200)",
    );
    let alice = rid_of(&rt, "players", "alice");
    exec(
        &rt,
        "CREATE POLICY tenant_only ON players FOR SELECT USING (tenant_id = CURRENT_TENANT())",
    );
    exec(&rt, "ALTER TABLE players ENABLE ROW LEVEL SECURITY");
    exec(&rt, "CREATE RANKING r ON players (score DESC)");

    assert_eq!(
        rank_of(&rt, &format!("WITHIN TENANT 'acme' RANK OF {alice} IN r")),
        Some(1)
    );
    assert_eq!(
        rank_of(&rt, &format!("WITHIN TENANT 'globex' RANK OF {alice} IN r")),
        None
    );
}

#[test]
fn rank_range_returns_entries_in_rank_order() {
    let rt = runtime();
    seed_players(
        &rt,
        &[
            ("alice", 100),
            ("bob", 80),
            ("eve", 80),
            ("carol", 60),
            ("dave", 40),
        ],
    );
    exec(&rt, "CREATE RANKING r ON players (score DESC)");
    let projected: Vec<_> = rank_range_rows(&rt, "RANK RANGE 2 TO 4 IN r")
        .into_iter()
        .map(|(rank, _, name)| (rank, name))
        .collect();
    assert_eq!(
        projected,
        vec![(2, "bob".into()), (2, "eve".into()), (4, "carol".into())]
    );
}

#[test]
fn rank_range_pages_are_gap_free_on_a_stable_snapshot() {
    let rt = runtime();
    seed_uniform(&rt, 6);
    exec(&rt, "CREATE RANKING r ON players (score DESC)");

    set_current_connection_id(1);
    exec(&rt, "BEGIN");
    let page1 = rank_range_rows(&rt, "RANK RANGE 1 TO 2 IN r");

    set_current_connection_id(2);
    exec(&rt, "BEGIN");
    exec(
        &rt,
        "INSERT INTO players (name, score) VALUES ('late_winner', 1000)",
    );
    exec(&rt, "COMMIT");

    set_current_connection_id(1);
    let page2 = rank_range_rows(&rt, "RANK RANGE 3 TO 4 IN r");
    let page3 = rank_range_rows(&rt, "RANK RANGE 5 TO 6 IN r");
    exec(&rt, "COMMIT");
    clear_current_connection_id();

    let names: Vec<_> = page1
        .into_iter()
        .chain(page2)
        .chain(page3)
        .map(|(_, _, n)| n)
        .collect();
    assert_eq!(names, ["p6", "p5", "p4", "p3", "p2", "p1"]);
}

#[test]
fn rank_range_ties_are_deterministic_and_match_rank_of() {
    let rt = runtime();
    seed_players(&rt, &[("a", 100), ("b", 100), ("c", 100), ("d", 90)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 2");
    let (a, b, c) = (
        rid_of(&rt, "players", "a"),
        rid_of(&rt, "players", "b"),
        rid_of(&rt, "players", "c"),
    );
    assert_eq!(
        rank_range_rows(&rt, "RANK RANGE 1 TO 1 IN r"),
        vec![(1, a, "a".into()), (1, b, "b".into())]
    );
    assert_eq!(rank_of(&rt, &format!("RANK OF {a} IN r")), Some(1));
    assert_eq!(rank_of(&rt, &format!("RANK OF {b} IN r")), Some(1));
    assert_eq!(rank_of(&rt, &format!("RANK OF {c} IN r")), None);
}

#[test]
fn zrank_returns_the_same_rows_as_rank_of() {
    let rt = runtime();
    seed_players(&rt, &[("alice", 100), ("bob", 80), ("eve", 80)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC)");
    let bob = rid_of(&rt, "players", "bob");
    assert_eq!(
        query_snapshot(&rt, &format!("ZRANK r {bob}")),
        query_snapshot(&rt, &format!("RANK OF {bob} IN r"))
    );
    assert_eq!(
        query_snapshot(&rt, "ZRANK r 999999"),
        query_snapshot(&rt, "RANK OF 999999 IN r")
    );
}

#[test]
fn zrange_withscores_returns_the_same_rows_as_rank_range_for_ties_and_empty_pages() {
    let rt = runtime();
    seed_players(
        &rt,
        &[
            ("alice", 100),
            ("bob", 80),
            ("eve", 80),
            ("carol", 60),
            ("dave", 40),
        ],
    );
    exec(&rt, "CREATE RANKING r ON players (score DESC)");
    assert_eq!(
        query_snapshot(&rt, "ZRANGE r 1 3 WITHSCORES"),
        query_snapshot(&rt, "RANK RANGE 2 TO 4 IN r")
    );
    assert_eq!(
        query_snapshot(&rt, "ZRANGE r 20 30 WITHSCORES"),
        query_snapshot(&rt, "RANK RANGE 21 TO 31 IN r")
    );
}

#[test]
fn tail_entry_below_head_gets_a_labeled_approximate_rank() {
    let rt = runtime();
    seed_uniform(&rt, 100);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 5");
    let p50 = rid_of(&rt, "players", "p50");
    assert_eq!(rank_of(&rt, &format!("RANK OF {p50} IN r")), None);
    let approx = approx_rank_of(&rt, &format!("APPROX RANK OF {p50} IN r")).expect("approx rank");
    assert!(approx.approximate);
    assert!((49..=53).contains(&approx.rank), "rank={}", approx.rank);
    assert!(
        (40.0..=60.0).contains(&approx.percentile),
        "pct={}",
        approx.percentile
    );
    assert!(approx_rank_of(&rt, "APPROX RANK OF 999999 IN r").is_none());
}

#[test]
fn approx_rank_stays_within_documented_error_band() {
    let rt = runtime();
    let n = 500u64;
    seed_uniform(&rt, n);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 10");
    let band = (n / 256) + 3;
    for v in (20..=n).step_by(37) {
        let exact = n - v + 1;
        let id = rid_of(&rt, "players", &format!("p{v}"));
        let approx = approx_rank_of(&rt, &format!("APPROX RANK OF {id} IN r"))
            .unwrap()
            .rank;
        assert!(
            exact.abs_diff(approx) <= band,
            "score {v}: approx {approx} vs exact {exact}"
        );
    }
}

#[test]
fn approx_rank_tracks_score_changes() {
    let rt = runtime();
    seed_uniform(&rt, 100);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 5");
    let p50 = rid_of(&rt, "players", "p50");
    let before = approx_rank_of(&rt, &format!("APPROX RANK OF {p50} IN r"))
        .unwrap()
        .rank;
    assert!((49..=53).contains(&before));
    for k in 1..=100 {
        exec(
            &rt,
            &format!("INSERT INTO players (name, score) VALUES ('hi{k}', 1000)"),
        );
    }
    let after = approx_rank_of(&rt, &format!("APPROX RANK OF {p50} IN r"))
        .unwrap()
        .rank;
    assert!(after >= before + 80, "{before} -> {after}");
}

#[test]
fn top_n_order_by_limit_is_unchanged() {
    let rt = runtime();
    seed_players(
        &rt,
        &[("alice", 100), ("bob", 80), ("carol", 60), ("dave", 40)],
    );
    exec(&rt, "CREATE RANKING r ON players (score DESC)");
    let names: Vec<_> = exec(&rt, "SELECT name FROM players ORDER BY score DESC LIMIT 2")
        .result
        .records
        .iter()
        .map(|r| get_text(r, "name"))
        .collect();
    assert_eq!(names, vec!["alice", "bob"]);
}
