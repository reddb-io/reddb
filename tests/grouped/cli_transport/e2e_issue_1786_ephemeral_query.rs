//! End-to-end CLI tests for the ephemeral-store tracer (issues #1786, #1792).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

fn run_red(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(red_binary())
        .args(args)
        .output()
        .expect("spawn red");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn run_red_ok(args: &[&str]) -> String {
    let (code, stdout, stderr) = run_red(args);
    assert_eq!(code, 0, "red {args:?} failed; stderr: {stderr}");
    stdout
}

fn run_query_files(files: &[&str], sql: &str, extra: &[&str]) -> (i32, String, String) {
    let mut args = vec!["query"];
    args.extend_from_slice(files);
    args.push(sql);
    args.extend_from_slice(extra);
    run_red(&args)
}

fn run_query_ok(files: &[&str], sql: &str, extra: &[&str]) -> String {
    let (code, stdout, stderr) = run_query_files(files, sql, extra);
    assert_eq!(code, 0, "query `{sql}` failed; stderr: {stderr}");
    stdout
}

fn temp_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-cli-ephemeral-{label}-"))
        .tempdir()
        .expect("temp dir")
}

fn write_file(dir: &Path, name: &str, content: &str) -> String {
    let path = dir.join(name);
    fs::write(&path, content).expect("write fixture");
    path.display().to_string()
}

fn dir_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("read dir")
        .map(|e| {
            e.expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

#[test]
fn red_query_csv_file_no_server_no_store() {
    let dir = temp_dir("csv");
    let path = write_file(
        dir.path(),
        "people.csv",
        "id,name,age\n1,Alice,30\n2,Bob,9\n",
    );

    let stdout = run_query_ok(&[&path], "SELECT count(*) AS n FROM t", &["--json"]);
    assert!(
        stdout.contains("\"ok\":true") && stdout.contains("\"n\":2"),
        "stdout: {stdout}"
    );

    let stdout = run_query_ok(
        &[&path],
        "SELECT name FROM people WHERE age > 26",
        &["--json"],
    );
    assert!(
        stdout.contains("\"Alice\"") && !stdout.contains("\"Bob\""),
        "stdout: {stdout}"
    );
    assert_eq!(dir_names(dir.path()), vec!["people.csv"]);
}

#[test]
fn red_query_csv_write_save_reopen_embedded_store() {
    let dir = temp_dir("save");
    let fixture = write_file(
        dir.path(),
        "people.csv",
        "id,name,age\n1,Alice,30\n2,Bob,9\n",
    );
    let update_saved = dir.path().join("people-update.rdb");
    let insert_saved = dir.path().join("people-insert.rdb");
    let delete_saved = dir.path().join("people-delete.rdb");
    let (u_str, i_str, d_str) = (
        update_saved.display().to_string(),
        insert_saved.display().to_string(),
        delete_saved.display().to_string(),
    );

    run_query_ok(
        &[&fixture],
        "UPDATE people SET age = 31 WHERE name = 'Alice'",
        &["--save", &u_str],
    );
    assert!(
        update_saved.exists(),
        "--save should create an embedded store"
    );
    let stdout = run_red_ok(&[
        "query",
        "--path",
        &u_str,
        "SELECT name, age FROM people WHERE name = 'Alice'",
        "--json",
    ]);
    assert!(
        stdout.contains("\"Alice\"") && stdout.contains("\"age\":31"),
        "stdout: {stdout}"
    );

    run_query_ok(
        &[&fixture],
        "INSERT INTO people (id, name, age) VALUES (3, 'Cara', 44)",
        &["--save", &i_str],
    );
    let stdout = run_red_ok(&[
        "query",
        "--path",
        &i_str,
        "SELECT count(*) AS n FROM people",
        "--json",
    ]);
    assert!(stdout.contains("\"n\":3"), "stdout: {stdout}");

    run_query_ok(
        &[&fixture],
        "DELETE FROM people WHERE name = 'Bob'",
        &["--save", &d_str],
    );
    let stdout = run_red_ok(&[
        "query",
        "--path",
        &d_str,
        "SELECT count(*) AS n FROM people",
        "--json",
    ]);
    assert!(stdout.contains("\"n\":1"), "stdout: {stdout}");

    let (code, _, stderr) = run_query_files(
        &[&fixture],
        "INSERT INTO people (id, name, age) VALUES (3, 'Cara', 44)",
        &["--save", &u_str],
    );
    assert_ne!(code, 0, "existing save target must be refused");
    assert!(stderr.contains("already exists"), "stderr: {stderr}");
}

#[test]
fn red_query_csv_writes_without_save_leave_no_durable_artifact() {
    let dir = temp_dir("write-nosave");
    let path = write_file(
        dir.path(),
        "people.csv",
        "id,name,age\n1,Alice,30\n2,Bob,9\n",
    );
    run_query_ok(
        &[&path],
        "DELETE FROM people WHERE name = 'Bob'",
        &["--json"],
    );
    assert_eq!(dir_names(dir.path()), vec!["people.csv"]);
}

#[test]
fn red_query_dry_run_delete_prints_explain_and_keeps_rows() {
    let dir = temp_dir("dry-run-delete");
    let db = dir.path().join("people.rdb").display().to_string();
    run_red_ok(&[
        "query",
        "--path",
        &db,
        "CREATE TABLE people (id INT, name TEXT)",
        "--json",
    ]);
    run_red_ok(&[
        "query",
        "--path",
        &db,
        "INSERT INTO people (id, name) VALUES (1, 'Alice'), (2, 'Bob')",
        "--json",
    ]);

    let stdout = run_red_ok(&[
        "query",
        "--path",
        &db,
        "DELETE FROM people WHERE name = 'Bob'",
        "--dry-run",
        "--json",
    ]);
    for needle in [
        "\"ok\":true",
        "\"statement\":\"explain\"",
        "DELETE FROM people",
    ] {
        assert!(stdout.contains(needle), "missing {needle} in {stdout}");
    }
    let stdout = run_red_ok(&[
        "query",
        "--path",
        &db,
        "SELECT count(*) AS n FROM people",
        "--json",
    ]);
    assert!(
        stdout.contains("\"n\":2"),
        "dry-run deleted a row: {stdout}"
    );
}

#[test]
fn red_query_tsv_file_by_alias() {
    let dir = temp_dir("tsv");
    let path = write_file(dir.path(), "places.tsv", "id\tcity\n1\tLisbon\n2\tPorto\n");
    let stdout = run_query_ok(
        &[&path],
        "SELECT city FROM t WHERE city = 'Porto'",
        &["--json"],
    );
    assert!(
        stdout.contains("\"Porto\"") && !stdout.contains("\"Lisbon\""),
        "stdout: {stdout}"
    );
}

#[test]
fn red_query_multiple_files_join_by_alias_and_stem() {
    let dir = temp_dir("multi");
    let users = write_file(dir.path(), "users.csv", "id,name\n1,Alice\n2,Bob\n");
    let orders = write_file(
        dir.path(),
        "orders.csv",
        "id,user_id,total\n10,1,25\n11,2,7\n",
    );

    let stdout = run_query_ok(
        &[&users, &orders],
        "SELECT t1.name, t2.total FROM t1 JOIN t2 ON t1.id = t2.user_id WHERE t2.total > 10",
        &["--json"],
    );
    assert!(
        stdout.contains("\"Alice\"")
            && stdout.contains("\"t2.total\":25")
            && !stdout.contains("\"Bob\""),
        "stdout: {stdout}"
    );

    let stdout = run_query_ok(
        &[&users, &orders],
        "SELECT users.name, orders.total FROM users JOIN orders ON users.id = orders.user_id WHERE orders.total > 10",
        &["--json"],
    );
    assert!(
        stdout.contains("\"users.name\":\"Alice\"") && stdout.contains("\"orders.total\":25"),
        "stdout: {stdout}"
    );

    for (sql, col) in [("SHOW STATS t1", "t1"), ("SHOW STATS users", "users")] {
        let stdout = run_query_ok(&[&users, &orders], sql, &["--json"]);
        assert!(
            stdout.contains(&format!("\"collection\":\"{col}\""))
                && stdout.contains("\"metric\":\"row_count\""),
            "stdout: {stdout}"
        );
    }
}

#[test]
fn red_query_funnel_demo_load_stats_join_format_save_reopen() {
    let dir = temp_dir("funnel-demo");
    let users = write_file(dir.path(), "users.csv", "id,name\n1,Ada\n2,Linus\n");
    let orders = write_file(
        dir.path(),
        "orders.json",
        r#"[{"id":100,"user_id":1,"total":42},{"id":101,"user_id":2,"total":7}]"#,
    );
    let saved = dir.path().join("funnel.rdb");
    let saved_str = saved.display().to_string();

    let stdout = run_query_ok(&[&users, &orders], "SHOW STATS users", &["--json"]);
    for needle in [
        "\"ok\":true",
        "\"collection\":\"users\"",
        "\"entity\":null",
        "\"metric\":\"row_count\"",
        "\"entity\":\"name\"",
        "\"metric\":\"distinct_count\"",
    ] {
        assert!(stdout.contains(needle), "missing {needle}: {stdout}");
    }

    let stdout = run_query_ok(&[&users, &orders], "SHOW STATS orders", &["--json"]);
    for needle in [
        "\"collection\":\"orders\"",
        "\"entity\":null",
        "\"metric\":\"row_count\"",
        "\"entity\":\"user_id\"",
        "\"metric\":\"coverage\"",
    ] {
        assert!(stdout.contains(needle), "missing {needle}: {stdout}");
    }

    let join_sql = "SELECT users.name AS name, orders.total AS total \
        FROM users JOIN orders ON users.id = orders.user_id \
        WHERE orders.total > 20";
    assert_eq!(
        run_query_ok(&[&users, &orders], join_sql, &["--format", "csv"]),
        "name,total\nAda,42\n"
    );
    run_query_ok(
        &[&users, &orders],
        join_sql,
        &["--save", &saved_str, "--format", "json"],
    );
    assert!(saved.exists(), "--save should create the embedded store");

    assert_eq!(
        run_red_ok(&["query", "--path", &saved_str, join_sql, "--format", "json"]),
        "[{\"name\":\"Ada\",\"total\":42}]\n"
    );
    let stdout = run_red_ok(&["query", "--path", &saved_str, "SHOW STATS orders", "--json"]);
    assert!(
        stdout.contains("\"collection\":\"orders\"") && stdout.contains("\"metric\":\"row_count\""),
        "stdout: {stdout}"
    );
}

#[test]
fn red_query_multiple_files_collision_uses_deterministic_stems_and_aliases() {
    let dir = temp_dir("collision");
    let plain = write_file(dir.path(), "items.csv", "id,label\n1,first\n");
    let punctuated = write_file(dir.path(), "items!!.csv", "id,label\n1,second\n");

    let stdout = run_query_ok(
        &[&plain, &punctuated],
        "SELECT t1.label, t2.label FROM t1 JOIN t2 ON t1.id = t2.id",
        &["--json"],
    );
    assert!(
        stdout.contains("\"first\"") && stdout.contains("\"second\""),
        "stdout: {stdout}"
    );

    let stdout = run_query_ok(
        &[&plain, &punctuated],
        "SELECT items.label, items_2.label FROM items JOIN items_2 ON items.id = items_2.id",
        &["--json"],
    );
    assert!(
        stdout.contains("\"items.label\":\"first\"")
            && stdout.contains("\"items_2.label\":\"second\""),
        "stdout: {stdout}"
    );
}

#[test]
fn red_query_ndjson_file_as_documents() {
    let dir = temp_dir("ndjson");
    let path = write_file(
        dir.path(),
        "events.ndjson",
        "{\"UserId\":7,\"name\":\"Ada\"}\n{\"UserId\":8,\"name\":\"Linus\"}\n",
    );
    let stdout = run_query_ok(&[&path], "SELECT name FROM t WHERE UserId = 8", &["--json"]);
    assert!(
        stdout.contains("\"Linus\"") && !stdout.contains("\"Ada\""),
        "stdout: {stdout}"
    );
}

#[test]
fn red_query_json_array_file_as_documents() {
    let dir = temp_dir("json");
    let path = write_file(
        dir.path(),
        "products.json",
        r#"[{"sku":"A","qty":3},{"sku":"B","qty":10}]"#,
    );
    let stdout = run_query_ok(
        &[&path],
        "SELECT sku FROM products WHERE qty > 5",
        &["--json"],
    );
    assert!(
        stdout.contains("\"B\"") && !stdout.contains("\"A\""),
        "stdout: {stdout}"
    );
}

#[test]
fn red_query_missing_file_errors_didactically() {
    let dir = temp_dir("missing");
    let path = dir.path().join("nope.csv").display().to_string();
    let (code, _, stderr) = run_query_files(&[&path], "SELECT * FROM t", &[]);
    assert_ne!(code, 0, "missing file should fail");
    assert!(
        stderr.contains("no such file"),
        "expected didactic error; stderr: {stderr}"
    );
}
