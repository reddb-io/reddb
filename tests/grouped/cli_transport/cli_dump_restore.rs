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

/// The exported rows, without the settings of the database.
fn lines(dump: &Path) -> Vec<Value> {
    fs::read_to_string(dump)
        .expect("dump")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("JSON line"))
        .filter(|line| line["kind"] != "reddb.definitions.v1")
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

/// An owner that got lost here would lock the tenant out of its own tables.
/// `red restore` makes `by_row` and `by_key` with their first row, after it has
/// read who made them.
#[test]
fn a_restored_collection_belongs_to_the_tenant_that_made_it() {
    use reddb::runtime::mvcc::{clear_current_tenant, set_current_tenant};
    use reddb::{RedDBOptions, RedDBRuntime};
    let fixture = Fixture::new();
    let (source, restored) = (fixture.path("source.rdb"), fixture.path("restored.rdb"));
    let open = |path: &Path| {
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open the database")
    };
    let names = ["notes", "logs", "settings", "by_row", "by_key"];
    {
        let runtime = open(&source);
        for sql in [
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'one')",
            "CREATE DOCUMENT logs",
            r#"INSERT INTO logs DOCUMENT VALUES ({"n":1})"#,
            "CREATE KV settings",
            "KV PUT settings.color = 'red'",
            "INSERT INTO by_row (id) VALUES (1)",
            "KV PUT by_key.a = 1",
        ] {
            set_current_tenant("acme".into());
            let made = runtime.execute_query(sql);
            clear_current_tenant();
            made.expect(sql);
        }
        runtime.checkpoint().expect("checkpoint");
    }
    let file = fixture.path("dump.jsonl");
    let output = dump(&source, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    red_ok("restore", &restored, &["-i", file.to_str().unwrap()]);

    let runtime = open(&restored);
    let db = runtime.db();
    for name in names {
        let stored = |key: String| {
            let value = db.store().get_config(&key);
            value.and_then(|value| value.as_text().map(str::to_string))
        };
        let contract = db.collection_contract(name).expect(name);
        // It counts only with the time of the restored collection.
        let record = format!("{} acme", contract.created_at_unix_ms);
        let created = format!("collection_tenants.red.created.{name}");
        assert_eq!(stored(created), Some(record), "{name}");
        let owner = stored(format!("collection_tenants.{name}"));
        assert_eq!(owner.as_deref(), Some("acme"), "{name}");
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

fn definitions(dump: &Path) -> Value {
    fs::read_to_string(dump)
        .expect("dump")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("JSON line"))
        .find_map(|line| line.get("definitions").cloned())
        .expect("definitions")
}

/// The same dump with other definitions, or with none.
fn with_definitions(dump: &Path, output: &Path, definitions: Option<&Value>) {
    let mut lines = String::new();
    for line in fs::read_to_string(dump).expect("dump").lines() {
        let mut line: Value = serde_json::from_str(line).expect("JSON line");
        let map = line.as_object_mut().expect("object");
        if map.remove("definitions").is_some() {
            if let Some(definitions) = definitions {
                map.insert("definitions".to_string(), definitions.clone());
            }
        }
        lines.push_str(&format!("{line}\n"));
    }
    fs::write(output, lines).expect("write dump");
}

fn restore(database: &Path, dump: &Path, args: &[&str]) -> Output {
    let dump = dump.to_str().expect("UTF-8 path");
    red("restore", database, &[&["-i", dump][..], args].concat())
}

#[test]
fn b510_restore_makes_the_tables_that_the_dump_describes() {
    let fixture = Fixture::new();
    let (source, restored) = (fixture.path("source.rdb"), fixture.path("restored.rdb"));
    run(
        &source,
        &[
            "CREATE TABLE parents (id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, up INT, \
             CONSTRAINT up_key FOREIGN KEY (up) REFERENCES parents (id))",
            "INSERT INTO parents (name) VALUES ('one'), ('two'), ('three')",
            "UPDATE parents SET up = 3 WHERE id = 1",
            "DELETE FROM parents WHERE id = 2",
            // Its name comes before the one of its parent.
            "CREATE TABLE children (id INT GENERATED ALWAYS AS IDENTITY, parent INT, made DATE \
             DEFAULT '2026-01-02', size INT CHECK (size > 0), code TEXT, \
             CONSTRAINT parent_key FOREIGN KEY (parent) REFERENCES parents (id) ON DELETE CASCADE)",
            "CREATE UNIQUE INDEX one_code ON children (code) USING HASH",
            "INSERT INTO children (parent, size, code) VALUES (3, 1, 'a'), (NULL, 2, 'b')",
            "CREATE TABLE times (id INT) WITH (timestamps = true)",
            "INSERT INTO times (id) VALUES (1)",
            "CREATE TABLE people (id INT, org TEXT, email TEXT MASKED WITH EMAIL) TENANT BY (org)",
            "CREATE POLICY low ON people FOR SELECT USING (id < 5)",
            "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
            "INSERT INTO people (id, org, email) VALUES (1, 'acme', 'ana@example.com')",
            "CREATE DOCUMENT logs",
            "INSERT INTO logs DOCUMENT VALUES ({\"level\": \"info\", \"org\": \"acme\"})",
            "INSERT INTO logs DOCUMENT VALUES ({\"level\": \"warn\"})",
            "CREATE UNIQUE INDEX one_level ON logs (level) USING HASH",
            "ALTER TABLE logs ENABLE TENANCY ON (org)",
            "ALTER TABLE logs ADD COLUMN mail TEXT MASKED WITH EMAIL",
            "CREATE KV settings",
            "KV PUT settings.color = 'red'",
            "INSERT INTO undeclared (a, b) VALUES (1, 'x')",
            "CREATE INDEX by_a ON undeclared (a) USING HASH",
            "CREATE TABLE no_rows (id INT PRIMARY KEY)",
            "CREATE MATERIALIZED VIEW seen AS SELECT id FROM times",
            "REFRESH MATERIALIZED VIEW seen",
            "CREATE QUEUE jobs",
        ],
    );
    let file = fixture.path("dump.jsonl");
    let output = dump(&source, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    for restored_or_dumped in [stderr(&output), {
        let output = restore(&restored, &file, &[]);
        assert!(output.status.success(), "{}", stderr(&output));
        stderr(&output)
    }] {
        for name in ["users and their rights", "view seen", "jobs"] {
            assert!(restored_or_dumped.contains(name), "{restored_or_dumped}");
        }
    }

    let again = fixture.path("again.jsonl");
    let output = dump(&restored, &again, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        definitions(&again)["collections"],
        definitions(&file)["collections"]
    );
    assert_eq!(lines(&again), lines(&file));

    run(
        &restored,
        &[
            "INSERT INTO parents (name) VALUES ('four')",
            "INSERT INTO children (size, code) VALUES (1, 'c')",
        ],
    );
    let last = |table: &str| rows(&restored, &format!("SELECT MAX(id) AS id FROM {table}"));
    assert_eq!(last("parents")[0]["id"], 4);
    assert_eq!(last("children")[0]["id"], 3);
    for refused in [
        "INSERT INTO parents (name) VALUES ('one')",
        "INSERT INTO children (parent, size) VALUES (99, 1)",
        "INSERT INTO children (size) VALUES (0)",
        "INSERT INTO children (size, code) VALUES (1, 'a')",
        "INSERT INTO logs DOCUMENT VALUES ({\"level\": \"info\"})",
    ] {
        assert!(
            !red("query", &restored, &[refused]).status.success(),
            "{refused}"
        );
    }
}

/// The guide removes the settings and the vault with `grep`.
#[test]
fn b510_a_dump_without_its_settings_still_has_the_definitions() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "SET CONFIG app.color = 'blue'",
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE)",
            "INSERT INTO users (id, email) VALUES (1, 'a@example.com')",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &[]).status.success());
    let text = fs::read_to_string(&file).expect("dump");
    let own: Vec<_> = text
        .lines()
        .filter(|line| !line.starts_with(r#"{"collection":"red."#))
        .collect();
    assert!(own.len() < text.lines().count(), "{text}");
    fs::write(&file, own.join("\n")).expect("write dump");

    let restored = fixture.path("restored.rdb");
    let output = restore(&restored, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let table = "SHOW CREATE TABLE users";
    assert_eq!(rows(&restored, table), rows(&source, table));
    assert_eq!(rows(&restored, "SELECT id FROM users").len(), 1);
}

#[test]
fn b510_restore_names_the_rows_without_a_parent() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE parents (id INT PRIMARY KEY)",
            "INSERT INTO parents (id) VALUES (1), (2)",
            "CREATE TABLE children (id INT, parent INT, \
             CONSTRAINT parent_key FOREIGN KEY (parent) REFERENCES parents (id))",
            "INSERT INTO children (id, parent) VALUES (10, 1), (11, 2), (12, NULL), (13, 2)",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &[]).status.success());
    let text = fs::read_to_string(&file).expect("dump");
    let shorter: String = text
        .lines()
        .filter(|line| !line.starts_with(r#"{"collection":"parents","fields":{"id":2}"#))
        .map(|line| format!("{line}\n"))
        .collect();
    assert_ne!(shorter.len(), text.len());
    fs::write(&file, shorter).expect("write dump");

    let target = fixture.path("target.rdb");
    let output = restore(&target, &file, &[]);
    assert!(!output.status.success());
    let error = stderr(&output);
    for part in [
        "2 row(s) of 'children'",
        "(id = 11, parent = 2)",
        "(id = 13, parent = 2)",
    ] {
        assert!(error.contains(part), "{part}: {error}");
    }
    let find = error
        .split_once("To find them: ")
        .and_then(|(_, rest)| rest.split_once(". Rows:"))
        .expect("a query")
        .0;
    assert_eq!(rows(&target, find).len(), 2);
    run(
        &target,
        &[
            &find.replacen("SELECT *", "DELETE", 1),
            "INSERT INTO children (id, parent) VALUES (14, 1)",
        ],
    );
    assert_eq!(rows(&target, "SELECT id FROM children").len(), 3);
}

#[test]
fn b510_rows_keep_their_expiry_time() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE sessions (id INT)",
            "INSERT INTO sessions (id) VALUES (1) WITH TTL 1 h",
            "INSERT INTO sessions (id) VALUES (2) WITH EXPIRES AT 4102444800000",
            "INSERT INTO sessions (id) VALUES (3)",
            "CREATE TABLE short (id INT) WITH TTL 1 h",
            "INSERT INTO short (id) VALUES (1)",
            "INSERT INTO short (id) VALUES (2)",
            "INSERT INTO short (id) VALUES (3)",
            "CREATE DOCUMENT logs",
            "INSERT INTO logs DOCUMENT VALUES ({\"n\": 1}) WITH TTL 1 h",
            "CREATE KV cache",
            "KV PUT cache.a = 'x' EXPIRE 1 h",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &[]).status.success());
    let of = |file: &Path, collection: &str| {
        let lines = lines(file).into_iter();
        lines
            .filter(|line| line["collection"] == collection)
            .map(|line| (line["expires_at_ms"].clone(), line["ttl_ms"].clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(of(&file, "sessions")[1].0, 4_102_444_800_000_u64);
    assert_eq!(of(&file, "sessions")[2], (Value::Null, Value::Null));
    let collections = ["sessions", "short", "logs", "cache"];
    for collection in collections {
        let first = &of(&file, collection)[0];
        assert!(first.0.is_u64(), "{collection}: {first:?}");
        assert_eq!(first.1, 3_600_000, "{collection}");
    }

    let restored = fixture.path("restored.rdb");
    let output = restore(&restored, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let again = fixture.path("again.jsonl");
    assert!(dump(&restored, &again, &[]).status.success());
    for collection in collections {
        assert_eq!(of(&again, collection), of(&file, collection));
    }

    // One row of `short` expired after the dump, one never expires, and one
    // expires soon.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time")
        .as_millis() as u64;
    let soon = now_ms + 5_000;
    let mut edited = String::new();
    for line in fs::read_to_string(&file).expect("dump").lines() {
        let mut line: Value = serde_json::from_str(line).expect("JSON line");
        if line["collection"] == "short" {
            line["expires_at_ms"] = match line["fields"]["id"].as_u64() {
                Some(1) => 1_000.into(),
                Some(2) => Value::Null,
                _ => soon.into(),
            };
            line.as_object_mut().expect("object").remove("ttl_ms");
        }
        edited.push_str(&format!("{line}\n"));
    }
    fs::write(&file, edited).expect("write dump");
    let later = fixture.path("later.rdb");
    let output = restore(&later, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let note = stderr(&output);
    assert!(note.contains("1 row(s) expired since the dump"), "{note}");
    let left = std::time::UNIX_EPOCH + std::time::Duration::from_millis(soon + 500);
    std::thread::sleep(
        left.duration_since(std::time::SystemTime::now())
            .unwrap_or_default(),
    );
    let ids = rows(&later, "SELECT id FROM short");
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert_eq!(ids[0]["id"], 2);
}

#[test]
fn b615_a_hypertable_keeps_its_kind_and_its_lifetime() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1h' RETENTION 2 h",
            "ALTER TABLE readings ADD COLUMN host TEXT",
            "INSERT INTO readings (ts, host, v) VALUES (5000000000, 'a', 1)",
            "INSERT INTO readings (ts, host, v) VALUES (9000000000000, 'b', 2)",
            "CREATE HYPERTABLE unused TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '90d'",
        ],
    );
    let file = fixture.path("dump.jsonl");
    let output = dump(&source, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let expiry = |file: &Path| {
        let lines = lines(file).into_iter();
        lines
            .filter(|line| line["collection"] == "readings")
            .map(|line| line["expires_at_ms"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(expiry(&file).len(), 2);
    assert!(
        expiry(&file).iter().all(Value::is_u64),
        "{:?}",
        expiry(&file)
    );

    let restored = fixture.path("restored.rdb");
    let output = restore(&restored, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    for sql in [
        "SELECT ts, host, v FROM readings ORDER BY ts",
        "SHOW CREATE TABLE readings",
        "SHOW CREATE TABLE unused",
    ] {
        assert_eq!(rows(&restored, sql), rows(&source, sql), "{sql}");
    }
    let again = fixture.path("again.jsonl");
    assert!(dump(&restored, &again, &[]).status.success());
    // The lifetime of a row doesn't start again.
    assert_eq!(expiry(&again), expiry(&file));

    // Under another name, and only the row that has not expired since the dump.
    let one = fixture.path("one.jsonl");
    let output = dump(&source, &one, &["--collection", "readings"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let mut edited = String::new();
    for line in fs::read_to_string(&one).expect("dump").lines() {
        let mut line: Value = serde_json::from_str(line).expect("JSON line");
        if line["collection"] == "readings" && line["fields"]["v"] == 1 {
            line["expires_at_ms"] = 1_000.into();
        }
        edited.push_str(&format!(
            "{line}
"
        ));
    }
    fs::write(&one, edited).expect("write dump");
    let renamed = fixture.path("renamed.rdb");
    let output = restore(&renamed, &one, &["--collection", "archive"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let left = rows(&renamed, "SELECT host FROM archive");
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(left[0]["host"], "b");
    let ddl = rows(&renamed, "SHOW CREATE TABLE archive")[0]["ddl"].to_string();
    assert!(
        ddl.contains("CREATE HYPERTABLE archive TIME_COLUMN ts"),
        "{ddl}"
    );
}

#[test]
fn b510_restore_writes_nothing_without_a_usable_definition() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE notes (id INT PRIMARY KEY, at DATE)",
            "INSERT INTO notes (id, at) VALUES (1, '2026-01-02')",
            "CREATE TABLE more (id INT)",
            "INSERT INTO more (id) VALUES (1)",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &[]).status.success());
    let good = definitions(&file);

    let mut broken = good.clone();
    broken["collections"][1]["statements"][0] = "CREATE TABLE notes (id NO_SUCH_TYPE)".into();
    let mut other = good.clone();
    other["collections"][1]["statements"][0] = "DELETE FROM more".into();
    let mut wrong_target = good.clone();
    wrong_target["collections"][1]["statements"][0] = "CREATE TABLE elsewhere (id INT)".into();
    let mut incomplete = good.clone();
    incomplete["collections"]
        .as_array_mut()
        .expect("collections")
        .retain(|definition| definition["collection"] != "more");
    let edited = fixture.path("edited.jsonl");
    for (number, (definitions, expected)) in [
        (&broken, "NO_SUCH_TYPE"),
        (&other, "DELETE FROM more"),
        (&wrong_target, "elsewhere"),
        (&incomplete, "more"),
    ]
    .into_iter()
    .enumerate()
    {
        with_definitions(&file, &edited, Some(definitions));
        let target = fixture.path(&format!("target{number}.rdb"));
        run(&target, &["CREATE TABLE before (id INT)"]);
        let output = restore(&target, &edited, &[]);
        assert!(!output.status.success(), "{expected}");
        let error = stderr(&output);
        assert!(error.contains(expected), "{error}");
        assert!(error.contains("No row was restored"), "{error}");
        let after = fixture.path("after.jsonl");
        assert!(dump(&target, &after, &[]).status.success());
        assert_eq!(lines(&after).len(), 0, "{expected}");
    }

    with_definitions(&file, &edited, None);
    // Earlier versions write no definitions. Such a dump is imported as before.
    for (number, flags) in [vec![], vec!["--without-definitions"]].iter().enumerate() {
        let target = fixture.path(&format!("untyped{number}.rdb"));
        let output = restore(&target, &edited, flags);
        let text = stderr(&output);
        assert!(output.status.success(), "{text}");
        assert_eq!(rows(&target, "SELECT id FROM notes").len(), 1);
        // The last line, so that nobody misses it.
        let last = text.lines().last().unwrap_or_default();
        assert_eq!(
            last.contains("has no table definitions")
                && last.contains("policies: more, notes. Add them before you give users access"),
            flags.is_empty(),
            "{text}"
        );
    }
}

#[test]
fn b510_restore_keeps_an_existing_table_and_asks_for_its_protections() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE people (id INT, org TEXT, email TEXT MASKED WITH EMAIL) TENANT BY (org)",
            "CREATE POLICY low ON people FOR SELECT USING (id < 5)",
            "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
            "INSERT INTO people (id, org, email) VALUES (1, 'acme', 'ana@example.com')",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &["--collection", "people"])
        .status
        .success());

    let target = fixture.path("target.rdb");
    run(
        &target,
        &["CREATE TABLE people (id INT, org TEXT, email TEXT)"],
    );
    let output = restore(&target, &file, &[]);
    assert!(!output.status.success());
    let error = stderr(&output);
    for missing in [
        "mask on email",
        "tenancy by org",
        "row policy low",
        "row level security",
    ] {
        assert!(error.contains(missing), "{missing}: {error}");
    }
    assert_eq!(rows(&target, "SELECT id FROM people").len(), 0);
    let output = restore(&target, &file, &["--without-definitions"]);
    assert!(output.status.success(), "{}", stderr(&output));

    // The protections are there, and the rest differs.
    let target = fixture.path("protected.rdb");
    run(
        &target,
        &[
            "CREATE TABLE people (id BIGINT, org TEXT, email TEXT MASKED WITH EMAIL) \
             TENANT BY (org)",
            "CREATE POLICY low ON people FOR SELECT USING (id < 5)",
            "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
        ],
    );
    let output = restore(&target, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let note = stderr(&output);
    assert!(
        note.contains("'people' exists and its definition differs"),
        "{note}"
    );
}

#[test]
fn b510_restore_can_rename_the_table_and_read_a_dump_without_rows() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT UNIQUE)",
            "CREATE INDEX by_body ON notes (body) USING HASH",
            "INSERT INTO notes (id, body) VALUES (1, 'one')",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &["--collection", "notes"])
        .status
        .success());
    let target = fixture.path("target.rdb");
    let output = restore(&target, &file, &["--collection", "copies"]);
    assert!(output.status.success(), "{}", stderr(&output));
    let twice = "INSERT INTO copies (id, body) VALUES (2, 'one')";
    assert!(!red("query", &target, &[twice]).status.success());

    run(
        &source,
        &["CREATE POLICY p ON notes FOR SELECT USING (id = 1)"],
    );
    assert!(dump(&source, &file, &["--collection", "notes"])
        .status
        .success());
    let output = restore(
        &fixture.path("other.rdb"),
        &file,
        &["--collection", "copies"],
    );
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("can't rename"),
        "{}",
        stderr(&output)
    );

    let only_definitions = fixture.path("only.jsonl");
    fs::write(
        &only_definitions,
        format!(
            "{}\n",
            serde_json::json!({"kind": "reddb.definitions.v1", "definitions": definitions(&file)})
        ),
    )
    .expect("write dump");
    let target = fixture.path("empty.rdb");
    let output = restore(&target, &only_definitions, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(rows(&target, "SELECT id FROM notes").len(), 0);
}

fn settings(database: &Path, output: &Path) -> std::collections::HashMap<String, Value> {
    let dumped = dump(database, output, &[]);
    assert!(dumped.status.success(), "{}", stderr(&dumped));
    fs::read_to_string(output)
        .expect("dump")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("JSON line"))
        .filter(|line| line["collection"] == "red.config")
        .map(|line| {
            let key = line["fields"]["key"].as_str().expect("key").to_string();
            (key, line["fields"]["value"].clone())
        })
        .collect()
}

#[test]
fn b510_restore_leaves_secrets_empty_and_names_them() {
    let fixture = Fixture::new();
    let new_dump = [
        r#"{"collection":"red.config","fields":{"key":"app.key","value":{"$secret":null}}}"#,
        r#"{"collection":"api","model":"kv","fields":{"key":"token","value":{"$secret":null}},"definitions":{"collections":[],"not_included":[]}}"#,
        r#"{"collection":"api","model":"kv","fields":{"key":"url","value":"***"}}"#,
        r#"{"collection":"people","fields":{"id":1,"pin":{"$secret":null},"login":{"$secret":null},"note":"***","tags":{"$array":["a",{"$secret":null}]}}}"#,
        r#"{"collection":"people","fields":{"id":2,"pin":null,"login":{"$secret":null},"note":"b","tags":null}}"#,
        r#"{"collection":"strict","fields":{"id":1,"pin":{"$secret":null}}}"#,
    ];
    let old_dump = new_dump
        .join("\n")
        .replace(r#"{"$secret":null}"#, r#""***""#)
        .replace(r#","definitions":{"collections":[],"not_included":[]}"#, "");
    let file = fixture.path("dump.jsonl");
    for (name, text) in [("new", new_dump.join("\n")), ("old", old_dump)] {
        fs::write(&file, text).expect("dump");
        let restored = fixture.path(&format!("{name}.rdb"));
        run(
            &restored,
            &[
                "CREATE TABLE people (id INT, pin SECRET, login PASSWORD, note TEXT, tags ARRAY)",
                "CREATE TABLE strict (id INT, pin SECRET NOT NULL)",
                "CREATE KV api",
            ],
        );
        let output = restore(&restored, &file, &[]);
        assert_eq!(output.status.code(), Some(1));
        let message = stderr(&output);
        for part in [
            "people.login (empty in 2 row(s))",
            "people.pin (empty in 1 row(s))",
            "setting app.key (not created)",
            "without its secret in strict.pin",
            "don't import this file a second time",
        ] {
            assert!(message.contains(part), "{name}: {part}: {message}");
        }
        let empty = "SELECT id, note FROM people WHERE pin IS NULL AND login IS NULL";
        assert_eq!(rows(&restored, empty).len(), 2, "{name}");
        assert!(rows(&restored, "SELECT id FROM strict").is_empty());
        let keys = rows(&restored, "SELECT key, value FROM api ORDER BY key");
        let again = fixture.path("again.jsonl");
        assert!(!settings(&restored, &again).contains_key("app.key"));
        if name == "new" {
            assert!(message.contains("people.tags (empty in 1 row(s))"));
            assert!(message.contains("api.token (not created)"), "{message}");
            assert!(!message.contains("are `***`"), "{message}");
            assert_eq!(keys.len(), 1);
        } else {
            // Nothing tells an old secret in these places from a text.
            assert!(message.contains("4 value(s) in this dump are `***`"));
            assert_eq!(keys.len(), 2);
        }
    }
}

/// Before v1.62.26, a `VECTOR(n)` column accepted vectors of every length. A
/// restore must not lose those rows.
#[test]
fn b545_restore_keeps_rows_with_a_vector_of_another_length() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE TABLE kb (id INT, note TEXT, e VECTOR(2))",
            "INSERT INTO kb (id, note) VALUES (1, 'first'), (2, 'second'), (3, 'third'), (4, 'no vector')",
        ],
    );
    let file = fixture.path("dump.jsonl");
    assert!(dump(&source, &file, &[]).status.success());
    let vectors = [
        serde_json::json!([0.5, 1.5]),
        serde_json::json!([0.5, 1.5, 2.5]),
        serde_json::json!([]),
        Value::Null,
    ];
    let old: String = fs::read_to_string(&file)
        .expect("dump")
        .lines()
        .map(|line| {
            let mut line: Value = serde_json::from_str(line).expect("JSON line");
            if line["collection"] == "kb" {
                let id = line["fields"]["id"].as_u64().expect("id") as usize;
                line["fields"]["e"] = vectors[id - 1].clone();
            }
            format!("{line}\n")
        })
        .collect();
    fs::write(&file, old).expect("write dump");

    let target = fixture.path("target.rdb");
    let output = restore(&target, &file, &[]);
    let text = stderr(&output);
    assert!(output.status.success(), "{text}");
    assert!(
        text.contains("warning: 2 row(s) of 'kb' have a vector in 'e'")
            && text.contains("VECTOR(2)"),
        "{text}"
    );
    // `red query` shows only the length of a vector, a dump has its values.
    let stored = |database: &Path, name: &str| -> Vec<(u64, String, Value)> {
        let file = fixture.path(name);
        assert!(dump(database, &file, &[]).status.success());
        let mut rows: Vec<_> = lines(&file)
            .iter()
            .filter(|line| line["collection"] == "kb")
            .map(|line| {
                let fields = &line["fields"];
                (
                    fields["id"].as_u64().expect("id"),
                    fields["note"].as_str().expect("note").to_string(),
                    fields["e"].clone(),
                )
            })
            .collect();
        rows.sort_by_key(|row| row.0);
        rows
    };
    let restored = stored(&target, "restored.jsonl");
    assert_eq!(restored.len(), 4);
    for (row, vector) in restored.iter().zip(&vectors) {
        assert_eq!(&row.2, vector, "{row:?}");
    }
    // These rows can still change, and can be dumped and restored again.
    run(&target, &["UPDATE kb SET note = 'changed' WHERE id = 2"]);
    let again = fixture.path("again.jsonl");
    assert!(dump(&target, &again, &[]).status.success());
    let third = fixture.path("third.rdb");
    assert!(restore(&third, &again, &[]).status.success());
    let changed = stored(&third, "third.jsonl");
    assert_eq!(changed[1], (2, "changed".to_string(), vectors[1].clone()));
}

/// Such a number is the object `{"$decimal": "..."}` in an answer. In a dump
/// that object would take its place (B-1199).
#[test]
fn b1199_numbers_with_many_digits_stay_numbers() {
    let fixture = Fixture::new();
    let source = fixture.path("source.rdb");
    run(
        &source,
        &[
            "CREATE DOCUMENT docs",
            r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"note":"a","n":18446744073709551615,"long":3.14159265358979323846,"own":{"$decimal":"18446744073709551615"}})"#,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT, n DECIMAL)",
            "INSERT INTO t (id, note, n) VALUES (1, 'a', '123456789012345.6789')",
        ],
    );
    let file = fixture.path("dump.jsonl");
    let output = dump(&source, &file, &[]);
    assert!(output.status.success(), "{}", stderr(&output));
    let restored = fixture.path("restored.rdb");
    red_ok("restore", &restored, &["-i", file.to_str().unwrap()]);

    for update in [false, true] {
        for table in ["docs", "t"] {
            let (columns, n) = if table == "docs" {
                ("n, long, own", "18446744073709551615")
            } else {
                ("n", "123456789012345.6789")
            };
            let sql = format!("SELECT {columns} FROM {table} WHERE n = '{n}'");
            for database in [&source, &restored] {
                if update {
                    let change = format!("UPDATE {table} SET note = 'b' WHERE id = 1");
                    run(database, &[change.as_str()]);
                }
                let found = rows(database, &sql);
                assert_eq!(found.len(), 1, "{sql}, after an UPDATE: {update}");
                assert_eq!(
                    found,
                    rows(&source, &sql),
                    "{sql}, after an UPDATE: {update}"
                );
            }
        }
    }
}
