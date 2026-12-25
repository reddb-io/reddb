//! A cached answer must not outlive a change to anything its statement read,
//! and it must outlive every other change.

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::time::{Duration, Instant};

const SETUP: &[&str] = &[
    "CREATE GRAPH g",
    "INSERT INTO g NODE (label, name) VALUES ('ana', 'ana')",
    "INSERT INTO g NODE (label, name) VALUES ('bia', 'bia')",
    "INSERT INTO g NODE (label, name, age) VALUES ('person', 'caio', 1)",
    "INSERT INTO g EDGE (label, from, to) VALUES ('knows', 'ana', 'bia')",
    "CREATE GRAPH h",
    "CREATE TABLE t (id INT, val INT)",
    "INSERT INTO t (id, val) VALUES (1, 1), (2, 2)",
    "CREATE TABLE other (o_id INT, note TEXT)",
    "INSERT INTO other (o_id, note) VALUES (1, 'alpha')",
    "CREATE VIEW filtered AS SELECT id FROM t WHERE id IN (SELECT o_id FROM other)",
    "CREATE VIEW ids AS SELECT o_id FROM other",
    "CREATE KV sess",
    "KV PUT sess.a = 'one'",
    "CREATE HLL visitors",
    "HLL ADD visitors 'a'",
];

const NODE: &str = "INSERT INTO g NODE (label, name, age) VALUES ('person', 'dora', 1)";
const EDGE: &str = "INSERT INTO g EDGE (label, from, to) VALUES ('knows', 'bia', 'person')";
const ROW: &str = "INSERT INTO other (o_id, note) VALUES (2, 'alpha two')";
const PEOPLE: &str = "MATCH (a:person) RETURN a.name";
const FRIENDS: &str = "MATCH (a)-[r:knows]->(b) RETURN a.name, b.name";

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn runtime() -> RedDBRuntime {
    runtime_with(RedDBOptions::in_memory())
}

fn runtime_with(options: RedDBOptions) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    for sql in SETUP {
        run(&runtime, sql);
    }
    runtime
}

fn answer(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut rows: Vec<String> = result
        .result
        .records
        .iter()
        .map(|record| {
            let mut fields: Vec<String> = record
                .iter_fields()
                .filter(|(name, _)| !name.ends_with("_ms"))
                .map(|(name, value)| format!("{name}={value:?}"))
                .collect();
            fields.sort();
            fields.join(", ")
        })
        .collect();
    rows.sort();
    rows
}

/// What the statement answers without the cache: other text, other entry.
fn computed(runtime: &RedDBRuntime, sql: &str, spaces: usize) -> Vec<String> {
    answer(runtime, &sql.replacen(' ', &" ".repeat(spaces), 1))
}

#[test]
fn a_cached_answer_never_misses_a_write() {
    let cases = [
        (PEOPLE, NODE),
        (
            PEOPLE,
            "UPDATE g NODES SET name = 'carla' WHERE name = 'caio'",
        ),
        (PEOPLE, "DELETE FROM g WHERE name = 'caio'"),
        (PEOPLE, "TRUNCATE GRAPH g"),
        (PEOPLE, "DROP GRAPH g"),
        (
            PEOPLE,
            "INSERT INTO h NODE (label, name) VALUES ('person', 'eva')",
        ),
        (FRIENDS, EDGE),
        (FRIENDS, "DELETE FROM g WHERE label = 'knows'"),
        ("GRAPH PROPERTIES", NODE),
        ("GRAPH NEIGHBORHOOD 'ana' DEPTH 2", EDGE),
        ("GRAPH SHORTEST_PATH FROM 'ana' TO 'person'", EDGE),
        ("GRAPH COMPONENTS MODE weakly_connected", EDGE),
        ("GRAPH CENTRALITY ALGORITHM pagerank", EDGE),
        ("SELECT * FROM louvain(g)", NODE),
        (
            "SELECT * FROM louvain(g)",
            "INSERT INTO h NODE (label, name) VALUES ('person', 'eva')",
        ),
        (
            "SELECT a.id, n.name FROM t a JOIN GRAPH (n:person) ON a.id = n.age",
            NODE,
        ),
        ("SELECT id FROM t WHERE id IN (SELECT o_id FROM other)", ROW),
        (
            "SELECT id FROM t WHERE id NOT IN (SELECT o_id FROM other)",
            ROW,
        ),
        (
            "SELECT id FROM t WHERE val < (SELECT COUNT(*) FROM other)",
            ROW,
        ),
        (
            "SELECT val FROM t GROUP BY val HAVING COUNT(*) < (SELECT COUNT(*) FROM other)",
            ROW,
        ),
        (
            "SELECT DISTINCT ON (CASE WHEN (SELECT COUNT(*) FROM other) > 1 THEN id ELSE 0 END) id FROM t",
            ROW,
        ),
        (
            "SELECT COUNT(*) FROM t GROUP BY GROUPING SETS ((CASE WHEN (SELECT COUNT(*) FROM other) > 1 THEN id ELSE 0 END))",
            ROW,
        ),
        (
            "SELECT id, val + (SELECT COUNT(*) FROM other) AS n FROM t",
            ROW,
        ),
        (
            "SELECT id, SUM(val + (SELECT COUNT(*) FROM other)) OVER (PARTITION BY val) AS n FROM t",
            ROW,
        ),
        (
            "SELECT COUNT(*) FROM t GROUP BY CASE WHEN (SELECT COUNT(*) FROM other) > 1 THEN id ELSE 0 END",
            ROW,
        ),
        (
            "SELECT id FROM t ORDER BY CASE WHEN (SELECT COUNT(*) FROM other) > 1 THEN id ELSE 0 - id END LIMIT 1",
            ROW,
        ),
        ("SELECT id FROM filtered", ROW),
        ("SELECT id FROM t WHERE id IN (SELECT o_id FROM ids)", ROW),
        ("SELECT * FROM any", ROW),
        ("SEARCH TEXT 'alpha'", ROW),
        ("SEARCH CONTEXT 'alpha'", ROW),
        ("SEARCH MULTIMODAL 'alpha'", ROW),
        ("SEARCH INDEX note VALUE 'alpha two'", ROW),
        (
            "SELECT id, KV('sess', 'a') AS x FROM t",
            "KV PUT sess.a = 'two'",
        ),
        ("HLL COUNT visitors", "HLL ADD visitors 'b' 'c'"),
    ];
    let mut old = Vec::new();
    for (read, write) in cases {
        let runtime = runtime();
        let before = answer(&runtime, read);
        assert_eq!(answer(&runtime, read), before, "{read}");
        run(&runtime, write);
        let after = answer(&runtime, read);
        let now = computed(&runtime, read, 2);
        assert_ne!(now, before, "`{write}` must change `{read}`");
        if after != now {
            old.push(format!("{read}  after  {write}"));
        }
    }
    assert!(old.is_empty(), "old answers:\n{}", old.join("\n"));
}

#[test]
fn a_cached_match_drops_an_expired_node() {
    let runtime = runtime();
    run(
        &runtime,
        "INSERT INTO g NODE (label, name) VALUES ('person', 'tmp') WITH TTL 1 s",
    );
    assert_eq!(answer(&runtime, PEOPLE).len(), 2);
    let deadline = Instant::now() + Duration::from_secs(20);
    for spaces in 2.. {
        assert!(Instant::now() < deadline, "the node must expire");
        if computed(&runtime, PEOPLE, spaces).len() == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(answer(&runtime, PEOPLE).len(), 1);
}

/// Nobody else may get an answer that was read inside an open transaction, and
/// nobody at all may get it after a rollback.
#[test]
fn an_answer_read_inside_a_transaction_is_not_cached() {
    let in_table = "SELECT id FROM t WHERE id IN (SELECT o_id FROM other)";
    for (read, write) in [(PEOPLE, NODE), (in_table, ROW)] {
        for end in ["ROLLBACK", "COMMIT"] {
            let runtime = runtime();
            let on = |connection: u64, sql: &str| {
                set_current_connection_id(connection);
                let rows = answer(&runtime, sql);
                clear_current_connection_id();
                rows
            };
            let first_read_inside = read.replacen(' ', "   ", 1);
            let before = on(2, read);
            on(1, "BEGIN");
            on(1, write);
            for sql in [read, &first_read_inside] {
                assert_ne!(on(1, sql), before, "{sql}: the writer sees its write");
                assert_eq!(on(2, sql), before, "{sql}: nobody else does");
            }
            on(1, end);
            let now = computed(&runtime, read, 2);
            assert_eq!(now == before, end == "ROLLBACK", "{read}: {end}");
            for sql in [read, &first_read_inside] {
                for connection in [1, 2] {
                    assert_eq!(on(connection, sql), now, "{sql}: after {end}");
                }
            }
        }
    }
}

#[test]
fn the_clock_does_not_stand_still() {
    let runtime = runtime();
    for read in [
        "SELECT NOW() AS n",
        "SELECT NOW () AS n",
        "SELECT now /* clock */ () AS n",
        "SELECT UUIDV7 () AS n",
        "SELECT CURRENT_TIME AS n",
        "SELECT id, CURRENT_TIMESTAMP AS n FROM t",
    ] {
        let first = answer(&runtime, read);
        std::thread::sleep(Duration::from_millis(20));
        assert_ne!(answer(&runtime, read), first, "{read}");
    }
}

/// Runs the statement until it comes from the cache. A read does not wait to
/// store its answer while another thread uses the cache.
fn warm(runtime: &RedDBRuntime, sql: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let hits = runtime.result_cache_metrics().0;
        run(runtime, sql);
        if runtime.result_cache_metrics().0 > hits {
            return;
        }
        assert!(Instant::now() < deadline, "never cached: {sql}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn answers_are_still_cached() {
    let directory = tempfile::tempdir().expect("temporary directory");
    // A database on disk also stores its cached answers, and those expire.
    for options in [
        RedDBOptions::in_memory(),
        RedDBOptions::persistent(directory.path().join("data.rdb")),
    ] {
        let runtime = runtime_with(options);
        for read in [
            "SELECT CURRENT_USER()",
            PEOPLE,
            "GRAPH PROPERTIES",
            "SELECT * FROM louvain(g)",
            "SEARCH CONTEXT 'alpha'",
            "SELECT id FROM t WHERE id IN (SELECT o_id FROM other)",
            "SELECT id FROM t WHERE id IN (SELECT o_id FROM ids)",
        ] {
            warm(&runtime, read);
        }
    }
}

#[test]
fn a_write_to_another_table_keeps_a_cached_read() {
    const WRITES: u64 = 50;
    let runtime = runtime();
    for read in [
        "SELECT id, val FROM t WHERE val = 2",
        "SELECT COUNT(*) AS n FROM t WHERE val > 1",
        "SELECT a.id FROM t a JOIN t b ON a.id = b.id WHERE a.val = 2",
        "SELECT name FROM g WHERE name = 'ana'",
    ] {
        warm(&runtime, read);
        let hits = runtime.result_cache_metrics().0;
        for id in 0..WRITES {
            run(
                &runtime,
                &format!("INSERT INTO other (o_id, note) VALUES ({}, 'x')", 100 + id),
            );
            run(&runtime, read);
        }
        let kept = runtime.result_cache_metrics().0 - hits;
        // Not exactly one hit per read: see `warm`.
        assert!(kept >= WRITES * 9 / 10, "{read}: {kept} of {WRITES}");
    }
}
