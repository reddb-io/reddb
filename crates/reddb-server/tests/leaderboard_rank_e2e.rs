use std::sync::mpsc;
use std::sync::Arc;
use std::thread;

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\n  -> {e}"));
}

fn rank_of(rt: &RedDBRuntime, sql: &str) -> Option<u64> {
    let result = rt
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\n  -> {e}"));
    result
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
    let result = rt
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\n  -> {e}"));
    result
        .result
        .records
        .iter()
        .map(|rec| {
            let rank = match rec.get("rank") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("rank missing/typed wrong: {other:?}"),
            };
            let rid = match rec.get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Integer(n)) => *n as u64,
                other => panic!("rid missing/typed wrong: {other:?}"),
            };
            let name = match rec.get("name") {
                Some(Value::Text(t)) => t.to_string(),
                other => panic!("name missing/typed wrong: {other:?}"),
            };
            (rank, rid, name)
        })
        .collect()
}

fn query_snapshot(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let result = rt
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\n  -> {e}"))
        .result;
    let rows = result
        .records
        .iter()
        .map(|record| {
            result
                .columns
                .iter()
                .map(|column| record.get(column).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    (result.columns, rows)
}

struct ApproxRow {
    rank: u64,
    percentile: f64,
    approximate: bool,
}

fn approx_rank_of(rt: &RedDBRuntime, sql: &str) -> Option<ApproxRow> {
    let result = rt
        .execute_query(sql)
        .unwrap_or_else(|e| panic!("query failed: {sql}\n  -> {e}"));
    let rec = result.result.records.first()?;
    let rank = match rec.get("rank") {
        Some(Value::UnsignedInteger(n)) => *n,
        Some(Value::Integer(n)) => *n as u64,
        other => panic!("rank missing/typed wrong: {other:?}"),
    };
    let percentile = match rec.get("percentile") {
        Some(Value::Float(f)) => *f,
        Some(Value::Integer(n)) => *n as f64,
        Some(Value::UnsignedInteger(n)) => *n as f64,
        other => panic!("percentile missing/typed wrong: {other:?}"),
    };
    let approximate = match rec.get("approximate") {
        Some(Value::Boolean(b)) => *b,
        other => panic!("approximate missing/typed wrong: {other:?}"),
    };
    Some(ApproxRow {
        rank,
        percentile,
        approximate,
    })
}

fn rid_of(rt: &RedDBRuntime, table: &str, name: &str) -> u64 {
    let result = rt
        .execute_query(&format!("SELECT * FROM {table}"))
        .expect("scan");
    for rec in &result.result.records {
        let matches = matches!(rec.get("name"), Some(Value::Text(t)) if t.as_ref() == name);
        if matches {
            return match rec.get("rid") {
                Some(Value::UnsignedInteger(n)) => *n,
                other => panic!("rid not an unsigned integer: {other:?}"),
            };
        }
    }
    panic!("no row named {name} in {table}");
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

#[test]
fn ranking_is_declared_as_a_catalog_capability() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE players (name TEXT, score INT)");
    exec(
        &rt,
        "CREATE RANKING top_players ON players (score DESC) TOP 100",
    );

    let shown = rt.execute_query("SHOW RANKINGS").expect("show rankings");
    assert_eq!(shown.result.records.len(), 1, "one ranking declared");
    let rec = &shown.result.records[0];
    assert!(matches!(rec.get("name"), Some(Value::Text(t)) if t.as_ref() == "top_players"));
    assert!(matches!(rec.get("table"), Some(Value::Text(t)) if t.as_ref() == "players"));
    assert!(matches!(rec.get("column"), Some(Value::Text(t)) if t.as_ref() == "score"));
    assert!(matches!(rec.get("direction"), Some(Value::Text(t)) if t.as_ref() == "DESC"));
    assert!(matches!(
        rec.get("top_k"),
        Some(Value::UnsignedInteger(100))
    ));

    assert!(
        rt.execute_query("SELECT * FROM top_players").is_err(),
        "ranking must not materialize a collection named after itself"
    );

    assert!(
        rt.execute_query("CREATE RANKING top_players ON players (score)")
            .is_err(),
        "duplicate ranking must be rejected"
    );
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

    let id = |name| rid_of(&rt, "players", name);
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {} IN r", id("alice"))),
        Some(1)
    );
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {} IN r", id("bob"))),
        Some(2)
    );
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {} IN r", id("eve"))),
        Some(2)
    );
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {} IN r", id("carol"))),
        Some(4)
    );
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {} IN r", id("dave"))),
        Some(5)
    );

    let windowed = rt
        .execute_query("SELECT name, RANK() OVER (ORDER BY score DESC) AS rnk FROM players")
        .expect("window rank");
    let mut by_name: Vec<(String, i64)> = windowed
        .result
        .records
        .iter()
        .map(|rec| {
            let name = match rec.get("name") {
                Some(Value::Text(t)) => t.to_string(),
                other => panic!("name missing: {other:?}"),
            };
            let rnk = match rec.get("rnk") {
                Some(Value::Integer(n)) => *n,
                Some(Value::UnsignedInteger(n)) => *n as i64,
                other => panic!("rnk missing: {other:?}"),
            };
            (name, rnk)
        })
        .collect();
    by_name.sort();
    assert_eq!(
        by_name,
        vec![
            ("alice".to_string(), 1),
            ("bob".to_string(), 2),
            ("carol".to_string(), 4),
            ("dave".to_string(), 5),
            ("eve".to_string(), 2),
        ],
        "window RANK() must agree with the rank-of-row read"
    );

    assert_eq!(rank_of(&rt, "RANK OF 999999 IN r"), None);
}

#[test]
fn rows_beyond_the_top_k_head_return_no_exact_rank() {
    let rt = runtime();
    seed_players(&rt, &[("a", 100), ("b", 90), ("c", 80), ("d", 70)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 2");

    let id = |name| rid_of(&rt, "players", name);
    assert_eq!(rank_of(&rt, &format!("RANK OF {} IN r", id("a"))), Some(1));
    assert_eq!(rank_of(&rt, &format!("RANK OF {} IN r", id("b"))), Some(2));
    assert_eq!(rank_of(&rt, &format!("RANK OF {} IN r", id("c"))), None);
    assert_eq!(rank_of(&rt, &format!("RANK OF {} IN r", id("d"))), None);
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
    let writer_thread = thread::spawn(move || {
        set_current_connection_id(2);
        writer.execute_query("BEGIN").expect("begin");
        writer
            .execute_query("INSERT INTO players (name, score) VALUES ('dave', 90)")
            .expect("insert dave");
        inserted_tx.send(()).expect("signal inserted");
        commit_rx.recv().expect("await commit signal");
        writer.execute_query("COMMIT").expect("commit");
        clear_current_connection_id();
    });

    inserted_rx.recv().expect("await insert");
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {carol} IN r")),
        Some(2),
        "an uncommitted row in another transaction must not shift the rank"
    );

    commit_tx.send(()).expect("signal commit");
    writer_thread.join().expect("writer thread");
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {carol} IN r")),
        Some(3),
        "once committed, the row counts and carol drops to 3rd"
    );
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
        Some(1),
        "RLS must hide the other tenant's higher-scoring row from the rank"
    );

    assert_eq!(
        rank_of(&rt, &format!("WITHIN TENANT 'globex' RANK OF {alice} IN r")),
        None,
        "a row hidden by RLS has no rank for that tenant"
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

    let rows = rank_range_rows(&rt, "RANK RANGE 2 TO 4 IN r");
    let projected: Vec<(u64, String)> = rows
        .into_iter()
        .map(|(rank, _rid, name)| (rank, name))
        .collect();
    assert_eq!(
        projected,
        vec![
            (2, "bob".to_string()),
            (2, "eve".to_string()),
            (4, "carol".to_string()),
        ],
        "range read must return entries in rank order, including tied rank rows"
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

    let names: Vec<String> = page1
        .into_iter()
        .chain(page2)
        .chain(page3)
        .map(|(_rank, _rid, name)| name)
        .collect();
    assert_eq!(
        names,
        vec![
            "p6".to_string(),
            "p5".to_string(),
            "p4".to_string(),
            "p3".to_string(),
            "p2".to_string(),
            "p1".to_string(),
        ],
        "stable-snapshot pages must not overlap, leave gaps, or shift after a later commit"
    );
}

#[test]
fn rank_range_ties_are_deterministic_and_match_rank_of() {
    let rt = runtime();
    seed_players(&rt, &[("a", 100), ("b", 100), ("c", 100), ("d", 90)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 2");

    let a = rid_of(&rt, "players", "a");
    let b = rid_of(&rt, "players", "b");
    let c = rid_of(&rt, "players", "c");

    let rows = rank_range_rows(&rt, "RANK RANGE 1 TO 1 IN r");
    let projected: Vec<(u64, u64, String)> = rows;
    assert_eq!(
        projected,
        vec![(1, a, "a".to_string()), (1, b, "b".to_string())],
        "equal scores inside the bounded head must be ordered by rid"
    );
    assert_eq!(rank_of(&rt, &format!("RANK OF {a} IN r")), Some(1));
    assert_eq!(rank_of(&rt, &format!("RANK OF {b} IN r")), Some(1));
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {c} IN r")),
        None,
        "the same deterministic TOP k boundary applies to RANK OF"
    );
}

#[test]
fn zrank_returns_the_same_rows_as_rank_of() {
    let rt = runtime();
    seed_players(&rt, &[("alice", 100), ("bob", 80), ("eve", 80)]);
    exec(&rt, "CREATE RANKING r ON players (score DESC)");
    let bob = rid_of(&rt, "players", "bob");

    assert_eq!(
        query_snapshot(&rt, &format!("ZRANK r {bob}")),
        query_snapshot(&rt, &format!("RANK OF {bob} IN r")),
        "ZRANK must be parser sugar for the canonical rank-of-row read"
    );
    assert_eq!(
        query_snapshot(&rt, "ZRANK r 999999"),
        query_snapshot(&rt, "RANK OF 999999 IN r"),
        "missing rows must desugar to the same empty result"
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
        query_snapshot(&rt, "RANK RANGE 2 TO 4 IN r"),
        "ZRANGE offsets must desugar to the canonical one-based rank range"
    );
    assert_eq!(
        query_snapshot(&rt, "ZRANGE r 20 30 WITHSCORES"),
        query_snapshot(&rt, "RANK RANGE 21 TO 31 IN r"),
        "out-of-range pages must desugar to the same empty result"
    );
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
fn tail_entry_below_head_gets_a_labeled_approximate_rank() {
    let rt = runtime();
    seed_uniform(&rt, 100);
    exec(&rt, "CREATE RANKING r ON players (score DESC) TOP 5");

    let p50 = rid_of(&rt, "players", "p50");
    assert_eq!(
        rank_of(&rt, &format!("RANK OF {p50} IN r")),
        None,
        "an entry below the top-K head has no exact rank"
    );

    let approx = approx_rank_of(&rt, &format!("APPROX RANK OF {p50} IN r"))
        .expect("approximate tail rank is served");
    assert!(
        approx.approximate,
        "tail result must be labeled approximate, not presented as exact"
    );
    assert!(
        approx.rank >= 49 && approx.rank <= 53,
        "approx rank {} should sit near the exact 51",
        approx.rank
    );
    assert!(
        (40.0..=60.0).contains(&approx.percentile),
        "percentile {} should sit near the middle",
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
            .expect("approx rank")
            .rank;
        let delta = exact.abs_diff(approx);
        assert!(
            delta <= band,
            "score {v}: approx {approx} vs exact {exact} exceeds band {band}"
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
        .expect("approx rank before")
        .rank;
    assert!(
        (49..=53).contains(&before),
        "baseline approx rank {before} near 51"
    );

    for k in 1..=100 {
        exec(
            &rt,
            &format!("INSERT INTO players (name, score) VALUES ('hi{k}', 1000)"),
        );
    }
    let after = approx_rank_of(&rt, &format!("APPROX RANK OF {p50} IN r"))
        .expect("approx rank after")
        .rank;
    assert!(
        after >= before + 80,
        "after adding 100 higher scores p50 must drop sharply: {before} -> {after}"
    );
}

#[test]
fn top_n_order_by_limit_is_unchanged() {
    let rt = runtime();
    seed_players(
        &rt,
        &[("alice", 100), ("bob", 80), ("carol", 60), ("dave", 40)],
    );
    exec(&rt, "CREATE RANKING r ON players (score DESC)");

    let top2 = rt
        .execute_query("SELECT name FROM players ORDER BY score DESC LIMIT 2")
        .expect("top-2");
    let names: Vec<String> = top2
        .result
        .records
        .iter()
        .map(|rec| match rec.get("name") {
            Some(Value::Text(t)) => t.to_string(),
            other => panic!("name missing: {other:?}"),
        })
        .collect();
    assert_eq!(names, vec!["alice".to_string(), "bob".to_string()]);
}
