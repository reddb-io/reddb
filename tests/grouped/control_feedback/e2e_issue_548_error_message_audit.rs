use crate::runtime_ext::RuntimeTestExt;
#[path = "../../support/mod.rs"]
mod support;

use reddb::runtime::RedDBRuntime;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn err_text(rt: &RedDBRuntime, sql: &str) -> String {
    let err = rt
        .execute_query(sql)
        .err()
        .unwrap_or_else(|| panic!("expected `{sql}` to error, but it succeeded"));
    format!("{err:?}")
}

fn assert_contains_all(haystack: &str, needles: &[&str], context: &str) {
    for needle in needles {
        assert!(
            haystack.contains(needle),
            "{context}: expected error to contain {needle:?}, got: {haystack}"
        );
    }
}

#[test]
fn select_star_from_sketch_points_to_freq_read_form() {
    let rt = runtime();
    rt.exec("CREATE SKETCH clicks");
    let message = err_text(&rt, "SELECT * FROM clicks");
    assert_contains_all(
        &message,
        &["clicks", "SELECT CARDINALITY", "FREQ(", "CONTAINS("],
        "SELECT * FROM <sketch>",
    );
}

#[test]
fn select_star_from_filter_points_to_contains_read_form() {
    let rt = runtime();
    rt.exec("CREATE FILTER sessions");
    let message = err_text(&rt, "SELECT * FROM sessions");
    assert_contains_all(
        &message,
        &["sessions", "SELECT CARDINALITY", "FREQ(", "CONTAINS("],
        "SELECT * FROM <filter>",
    );
}

#[test]
fn create_table_unsupported_option_points_to_ttl_syntax() {
    let rt = runtime();
    let message = err_text(
        &rt,
        "CREATE TABLE t (id INTEGER PRIMARY KEY) WITH RETENTION 7 d",
    );
    assert_contains_all(
        &message,
        &[
            "unsupported CREATE TABLE option",
            "TTL",
            "ms",
            "s",
            "m",
            "h",
            "d",
        ],
        "CREATE TABLE WITH <unknown>",
    );
}

#[test]
fn create_table_unsupported_ttl_unit_lists_supported_units() {
    let rt = runtime();
    let message = err_text(
        &rt,
        "CREATE TABLE t (id INTEGER PRIMARY KEY) WITH TTL 7 fortnights",
    );
    assert_contains_all(
        &message,
        &["unsupported TTL unit", "ms", "s", "m", "h", "d"],
        "CREATE TABLE WITH TTL <bad unit>",
    );
}

#[test]
fn insert_with_ttl_unsupported_unit_lists_supported_units() {
    let rt = runtime();
    rt.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    let message = err_text(
        &rt,
        "INSERT INTO t (id, body) VALUES (1, 'x') WITH TTL 5 fortnights",
    );
    assert_contains_all(
        &message,
        &["unsupported TTL unit", "ms", "s", "m", "h", "d"],
        "INSERT WITH TTL <bad unit>",
    );
}

#[test]
fn select_from_queue_unsupported_projection_points_to_queue_verbs() {
    let rt = runtime();
    rt.exec("CREATE QUEUE jobs");
    let message = err_text(&rt, "SELECT id + 1 FROM QUEUE jobs");
    assert_contains_all(
        &message,
        &[
            "unsupported SELECT FROM QUEUE projection",
            "SELECT *",
            "PUSH",
            "POP",
        ],
        "SELECT <expr> FROM QUEUE",
    );
}
