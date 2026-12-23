//! `red dump` and `red restore` through the real binary. Every command is its
//! own process, so the rows are on disk when `red dump` opens the database.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

struct Fixture(tempfile::TempDir);

impl Fixture {
    fn new() -> Self {
        Self(tempfile::tempdir().expect("temp dir"))
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }
}

fn red(command: &str, database: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_red"))
        .args([command, "--path"])
        .arg(database)
        .args(args)
        .output()
        .expect("run red")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn red_ok(command: &str, database: &Path, args: &[&str]) -> Output {
    let output = red(command, database, args);
    assert!(
        output.status.success(),
        "red {command} {args:?}: {}",
        stderr(&output)
    );
    output
}

fn rows(database: &Path, sql: &str) -> Vec<Value> {
    let output = red_ok("query", database, &["--json", sql]);
    let answer: Value = serde_json::from_slice(&output.stdout).expect("JSON answer");
    answer["data"]["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("{sql}: {answer}"))
        .clone()
}

fn run(database: &Path, statements: &[&str]) {
    for sql in statements {
        red_ok("query", database, &[sql]);
    }
}

fn dump(database: &Path, output: &Path, args: &[&str]) -> Output {
    let output = output.to_str().expect("UTF-8 path");
    red("dump", database, &[&["-o", output][..], args].concat())
}

/// The exported lines, without the settings of the database.
fn lines(dump: &Path) -> Vec<Value> {
    fs::read_to_string(dump)
        .expect("dump")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("JSON line"))
        .filter(|line| line["collection"] != "red.config")
        .collect()
}

#[test]
fn b321_dump_and_restore_keep_the_current_rows_of_every_exported_model() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'one'), (2, 'two'), (3, 'three')",
            "UPDATE notes SET body = 'TWO' WHERE id = 2",
            "DELETE FROM notes WHERE id = 3",
            "CREATE DOCUMENT logs",
            r#"INSERT INTO logs DOCUMENT VALUES ({"level":"info","n":1,"deep":{"a":[1,2]}})"#,
            r#"INSERT INTO logs DOCUMENT VALUES ({"level":"warn","n":2})"#,
            "CREATE KV settings",
            "KV PUT settings.color = 'red'",
            "KV PUT settings.color = 'blue'",
            "KV PUT settings.size = 12",
        ],
    );
    let file = fixture.path("dump.jsonl");
    let output = dump(&source, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(lines(&file).len(), 6, "{:#?}", lines(&file));
    let text = fs::read_to_string(&file).expect("dump");
    assert!(!text.contains("three"), "a deleted row is in the dump");

    let restored = fixture.path("restored.rdb");
    red_ok("restore", &restored, &["-i", file.to_str().unwrap()]);
    for sql in [
        "SELECT id, body FROM notes ORDER BY id",
        "SELECT level, n, deep FROM logs ORDER BY n",
        "SELECT n FROM logs WHERE level = 'info'",
        "SELECT key, value FROM settings ORDER BY key",
    ] {
        let expected = rows(&source, sql);
        assert!(!expected.is_empty(), "{sql}");
        assert_eq!(rows(&restored, sql), expected, "{sql}");
    }
    for key in ["color", "size"] {
        let sql = format!("KV GET settings.{key}");
        let expected = &rows(&source, &sql)[0]["value"];
        assert!(!expected.is_null(), "{sql}");
        assert_eq!(&rows(&restored, &sql)[0]["value"], expected, "{sql}");
    }
}

#[test]
fn b321_dump_and_restore_keep_the_type_of_every_column() {
    let fixture = Fixture::new();
    let (source, restored) = (fixture.path("source.rdb"), fixture.path("restored.rdb"));
    let columns = [
        ("BIGINT", "9223372036854775807"),
        ("DECIMAL", "12.5"),
        ("FLOAT", "0.1"),
        ("FLOAT", "1e300"),
        ("BOOLEAN", "false"),
        ("TEXT", r#"'quote " backslash \ ação'"#),
        ("TEXT", "NULL"),
        ("TIMESTAMP", "'2026-01-02T03:04:05Z'"),
        ("DATE", "'2026-01-02'"),
        ("DATE", "'1960-01-02'"),
        ("TIME", "'03:04:05'"),
        ("UUID", "'550e8400-e29b-41d4-a716-446655440000'"),
        ("BLOB", "'abc'"),
        ("JSON", r#"{"a":[1,2]}"#),
        ("MONEY", "'USD 12.50'"),
        ("TEMPERATURE", "'20 C'"),
        ("ENUM('new','done')", "'done'"),
        // A 32-bit float can't hold 16777217.
        ("INTEGER[]", "[16777217, 2]"),
        ("TEXT[]", "['a', 'b']"),
        ("KEYREF", "'settings:color'"),
        ("ROWREF", "'notes:1'"),
        ("DOCREF", "'logs#1'"),
        ("VECTORREF", "'faces:1'"),
    ];
    let mut declared = vec!["id INTEGER".to_string()];
    let (mut names, mut values) = (vec!["id".to_string()], vec!["1".to_string()]);
    for (index, (kind, value)) in columns.iter().enumerate() {
        declared.push(format!("c{index} {kind}"));
        names.push(format!("c{index}"));
        values.push((*value).to_string());
    }
    let create = format!("CREATE TABLE typed ({})", declared.join(", "));
    let insert = format!(
        "INSERT INTO typed ({}) VALUES ({})",
        names.join(", "),
        values.join(", ")
    );
    run(&source, &[&create, &insert]);
    run(&restored, &[&create]);
    let file = fixture.path("dump.jsonl");
    let output = dump(&source, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    red_ok("restore", &restored, &["-i", file.to_str().unwrap()]);

    let select = format!("SELECT {} FROM typed", names.join(", "));
    let expected = rows(&source, &select);
    let found = rows(&restored, &select);
    assert_eq!((expected.len(), found.len()), (1, 1));
    for (name, (kind, value)) in names.iter().skip(1).zip(columns) {
        assert_eq!(found[0][name], expected[0][name], "{kind} {value}");
    }
}

#[test]
fn b321_dump_names_what_it_cannot_export_and_keeps_an_earlier_file() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'one')",
            "CREATE GRAPH people",
            "INSERT INTO people NODE (label, name) VALUES ('person', 'ana')",
            "CREATE VECTOR faces DIM 3 METRIC cosine",
            "INSERT INTO faces VECTOR (embedding, content) VALUES ([1.0, 0.0, 0.0], 'one')",
            "CREATE TIMESERIES cpu RETENTION 9000 d",
            "INSERT INTO cpu (timestamp, metric, value) VALUES (1790000000000000000, 'load', 1)",
            "CREATE QUEUE jobs",
            "QUEUE PUSH jobs 'job 1'",
            "CREATE QUEUE empty_queue",
        ],
    );
    let file = fixture.path("dump.jsonl");
    fs::write(&file, "yesterday's dump\n").expect("earlier dump");
    for args in [&[][..], &["--json"][..], &["--collection", "missing"][..]] {
        let output = dump(&source, &file, args);
        assert!(!output.status.success(), "{args:?} must fail");
        let error = stderr(&output);
        if args.contains(&"missing") {
            assert!(error.contains("'missing' doesn't exist"), "{error}");
        } else {
            for name in ["cpu", "faces", "jobs", "people", "--collection"] {
                assert!(error.contains(name), "{name}: {error}");
            }
            for name in ["notes", "empty_queue"] {
                assert!(!error.contains(name), "{name}: {error}");
            }
        }
        assert_eq!(
            fs::read_to_string(&file).expect("earlier dump"),
            "yesterday's dump\n"
        );
        assert!(!fixture.path("dump.jsonl.partial").exists());
    }

    let output = dump(&source, &file, &["--collection", "notes"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(lines(&file).len(), 1);
    assert_eq!(lines(&file)[0]["fields"]["body"], "one");
}

#[test]
fn b321_dump_of_a_missing_database_fails() {
    let fixture = Fixture::new();
    let file = fixture.path("dump.jsonl");
    let output = dump(&fixture.path("typo.rdb"), &file, &[]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("typo.rdb' doesn't exist"),
        "{}",
        stderr(&output)
    );
    assert_eq!(fs::read_dir(fixture.0.path()).expect("list").count(), 0);
}
