//! A repeated statement must use its own values, also when the server reuses
//! the stored form of an earlier one (B-353, B-357).

use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::storage::query::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const SETUP: &[&str] = &[
    // Without this, a repeated read answers from the result cache.
    "SET CONFIG runtime.result_cache.enabled = false",
    "CREATE TABLE users (id INT, active BOOL, z INT, name TEXT)",
    "INSERT INTO users (id, active, z, name) VALUES (1, true, 1, 'ana'), (2, false, 2, 'bo'), (3, true, 1, NULL), (4, false, 3, 'di')",
    "CREATE TABLE sessions (s INT, who INT, n INT, tag TEXT)",
    "CREATE TABLE copied (s INT, who INT)",
    "CREATE VIEW small AS SELECT id, active, z, name FROM users WHERE z < 9",
    "CREATE VIEW nested AS SELECT id, active, z, name FROM small",
    "CREATE VIEW joined AS SELECT u.id AS id, s.n AS n FROM users u JOIN sessions s ON s.who = u.id",
    "CREATE GRAPH g",
    "INSERT INTO g NODE (label, name, age) VALUES ('person', 'Zeca', 10)",
    "INSERT INTO g NODE (label, name, age) VALUES ('person', 'Ana', 20)",
];
const SESSIONS: &str = "INSERT INTO sessions (s, who, n, tag) VALUES (1, 1, 10, 'a'), (2, 2, 20, 'b'), (3, 3, 30, NULL), (4, 4, 40, 'd'), (5, 1, 50, 'a')";

struct Server {
    runtime: RedDBRuntime,
    comments: usize,
}

impl Server {
    fn new() -> Self {
        let server = Self {
            runtime: RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"),
            comments: 0,
        };
        for sql in SETUP {
            server.answer(sql);
        }
        server.answer(SESSIONS);
        server
    }

    fn answer(&self, sql: &str) -> Vec<String> {
        self.with_params(sql, &[])
    }

    fn with_params(&self, sql: &str, params: &[Value]) -> Vec<String> {
        let result = if params.is_empty() {
            self.runtime.execute_query(sql)
        } else {
            self.runtime.execute_query_with_params(sql, params)
        };
        let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
        rows(&result.result.records)
    }

    /// The answer of the same statement with its own comment. The server never
    /// uses the stored form of another statement for it.
    fn own_answer(&mut self, sql: &str) -> Vec<String> {
        self.comments += 1;
        self.answer(&format!("{sql} -- {}", self.comments))
    }

    fn restore_sessions(&self) {
        self.answer("DELETE FROM sessions");
        self.answer("DELETE FROM copied");
        self.answer(SESSIONS);
    }

    /// Rows of both tables after `sql`, from the same rows each time.
    fn rows_after(&mut self, sql: &str) -> [Vec<String>; 2] {
        self.restore_sessions();
        self.answer(sql);
        self.tables()
    }

    fn tables(&mut self) -> [Vec<String>; 2] {
        [
            self.own_answer("SELECT s, who, n, tag FROM sessions"),
            self.own_answer("SELECT s, who FROM copied"),
        ]
    }
}

fn rows(records: &[UnifiedRecord]) -> Vec<String> {
    let mut rows: Vec<String> = records
        .iter()
        .map(|record| {
            let mut fields: Vec<String> = record
                .iter_fields()
                .filter(|(name, _)| &***name != "rid" && !name.ends_with("_at"))
                .map(|(name, value)| format!("{name}={value:?}"))
                .collect();
            fields.sort();
            fields.join(", ")
        })
        .collect();
    rows.sort();
    rows
}

fn fill(statement: &str, values: &[&str]) -> String {
    values.iter().fold(statement.to_string(), |sql, value| {
        sql.replacen('@', value, 1)
    })
}

/// Statements with two sets of values. Each value in `@` order.
const READS: &[(&str, &[&str], &[&str])] = &[
    ("SELECT s FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @)", &["false"], &["true"]),
    ("SELECT s FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @)", &["true"], &["false"]),
    ("SELECT s FROM sessions WHERE who NOT IN (SELECT id FROM users WHERE z = @)", &["1"], &["2"]),
    ("SELECT s FROM sessions WHERE n > @ AND who IN (SELECT id FROM users WHERE active = @)", &["0", "false"], &["10", "true"]),
    ("SELECT COUNT(*) FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @)", &["false"], &["true"]),
    ("SELECT s FROM sessions WHERE EXISTS (SELECT 1 FROM users WHERE users.id = sessions.who AND users.active = @)", &["false"], &["true"]),
    ("SELECT s FROM sessions WHERE who = (SELECT MAX(id) FROM users WHERE z = @)", &["1"], &["2"]),
    ("SELECT who, SUM(n) FROM sessions GROUP BY who HAVING SUM(n) > (SELECT MAX(z) FROM users WHERE z < @)", &["2"], &["9"]),
    ("SELECT who, SUM(n) FROM sessions GROUP BY who HAVING SUM(n) > @", &["25"], &["35"]),
    ("SELECT u.name, COUNT(*) FROM sessions s JOIN users u ON s.who = u.id WHERE s.s > @ GROUP BY u.name HAVING COUNT(*) > @", &["0", "1"], &["1", "0"]),
    ("SELECT s FROM sessions WHERE LOWER(tag) IS NULL AND n > @", &["0"], &["30"]),
    ("SELECT s FROM sessions WHERE n > @ AND tag IS NULL", &["0"], &["30"]),
    ("SELECT s FROM sessions WHERE tag IS NOT NULL AND n > @", &["0"], &["30"]),
    ("SELECT s FROM sessions WHERE tag IS DISTINCT FROM @ AND n > @", &["NULL", "0"], &["'a'", "0"]),
    ("SELECT s FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @) AND tag IS NOT NULL", &["false"], &["true"]),
    ("SELECT s FROM sessions WHERE LOWER(tag) IS NULL", &[], &[]),
    ("SELECT s FROM sessions WHERE COALESCE(tag, NULL) IS NULL", &[], &[]),
    ("SELECT s FROM sessions WHERE (n = @) IS NOT NULL", &["10"], &["20"]),
    ("SELECT s, @ AS v FROM (SELECT s FROM sessions WHERE who = @) q", &["7", "2"], &["8", "1"]),
    ("SELECT s, @ AS v FROM (SELECT s FROM sessions WHERE who = @) q", &["2", "2"], &["2", "1"]),
    ("SELECT DISTINCT ON (n % @) s FROM sessions WHERE n > @", &["20", "5"], &["30", "15"]),
    ("SELECT DISTINCT ON (n % @) s FROM sessions WHERE n > @", &["20", "20"], &["20", "10"]),
    ("WITH big AS (SELECT s, n FROM sessions WHERE n > @) SELECT s FROM big WHERE s < @", &["15", "5"], &["25", "9"]),
    ("SELECT s.s, u.name FROM sessions s JOIN users u ON s.who = u.id WHERE u.z = @", &["1"], &["2"]),
    ("SELECT s.s + @ AS v FROM sessions s JOIN users u ON s.who = u.id WHERE u.z = @", &["1", "1"], &["1", "2"]),
    ("SELECT s FROM sessions WHERE n = @ AND s = @", &["10", "10"], &["10", "1"]),
    ("SELECT s FROM sessions WHERE n BETWEEN @ AND @", &["5", "25"], &["25", "45"]),
    ("SELECT s FROM sessions WHERE n + 1 IN (@, @)", &["11", "21"], &["31", "41"]),
    ("SELECT s FROM sessions WHERE n NOT IN (@, @)", &["10", "20"], &["10", "NULL"]),
    ("SELECT s FROM sessions WHERE tag = @", &["'a'"], &["NULL"]),
    ("SELECT s FROM sessions WHERE n = @", &["10"], &["'20'"]),
    ("SELECT s FROM sessions WHERE tag LIKE @", &["'a%'"], &["'%b'"]),
    ("SELECT s FROM sessions WHERE n > @ ORDER BY s LIMIT @", &["5", "1"], &["5", "3"]),
    // The parser decodes a backslash in a string.
    ("SELECT s, @ AS v FROM sessions WHERE s = 1", &["'x'"], &[r"'a\nb'"]),
    ("SELECT s, @ AS v FROM sessions WHERE s = 1", &["'x'"], &[r"'C:\temp'"]),
    ("SELECT s, @ AS v FROM sessions WHERE s = 1", &["'x'"], &[r"'a\\b'"]),
    ("SELECT s, @ AS v FROM sessions WHERE s = 1", &[r"'a\nb'"], &[r"'a\tb'"]),
    ("SELECT * FROM small WHERE z = @", &["1"], &["2"]),
    ("SELECT * FROM nested WHERE active = @", &["true"], &["false"]),
    ("SELECT * FROM joined WHERE n = @", &["10"], &["20"]),
    ("MATCH (a:person) WHERE a.name STARTS WITH @ RETURN a.name", &["'Ze'"], &["'An'"]),
    ("MATCH (a:person) WHERE a.name ENDS WITH @ RETURN a.name", &["'ca'"], &["'na'"]),
    ("MATCH (a:person) WHERE a.name CONTAINS @ RETURN a.name", &["'ec'"], &["'n'"]),
    ("MATCH (a:person) WHERE a.age > @ RETURN a.name", &["5"], &["15"]),
];

const WRITES: &[(&str, &[&str], &[&str])] = &[
    ("DELETE FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @)", &["false"], &["true"]),
    ("DELETE FROM sessions WHERE who NOT IN (SELECT id FROM users WHERE z = @)", &["1"], &["2"]),
    ("DELETE FROM sessions WHERE who = (SELECT MAX(id) FROM users WHERE z = @)", &["1"], &["2"]),
    ("DELETE FROM sessions WHERE EXISTS (SELECT 1 FROM users WHERE users.id = sessions.who AND users.active = @)", &["false"], &["true"]),
    ("DELETE FROM sessions WHERE (n = @) IS NOT NULL", &["10"], &["20"]),
    ("DELETE FROM sessions WHERE LOWER(tag) IS NULL", &[], &[]),
    ("DELETE FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @) AND tag IS NOT NULL", &["false"], &["true"]),
    ("DELETE FROM sessions WHERE n = @", &["10"], &["20"]),
    ("UPDATE sessions SET tag = @ WHERE who IN (SELECT id FROM users WHERE active = @)", &["'x'", "false"], &["'y'", "true"]),
    ("UPDATE sessions SET n = n + @ WHERE who = (SELECT MAX(id) FROM users WHERE z = @)", &["1", "1"], &["1", "2"]),
    ("UPDATE sessions SET tag = @, n = @ WHERE s = @", &["'x'", "1", "1"], &["NULL", "2", "2"]),
    ("UPDATE sessions SET tag = @ WHERE s = @", &["'x'", "1"], &[r"'C:\temp'", "2"]),
    ("UPDATE sessions SET tag = users.name FROM users WHERE sessions.who = users.id AND users.active = @", &["false"], &["true"]),
    ("INSERT INTO copied (s, who) VALUES (@, @)", &["1", "1"], &["2", "NULL"]),
    ("INSERT INTO copied (s, who) SELECT s, who FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @)", &["false"], &["true"]),
    ("MERGE INTO sessions USING users ON sessions.who = users.id AND users.z = @ WHEN MATCHED THEN UPDATE SET tag = @ WHEN NOT MATCHED THEN INSERT (s, who) VALUES (@, users.id)", &["1", "'x'", "8"], &["2", "'y'", "9"]),
];

/// Statements prepared with the first values and executed with the others, and
/// how many values the server asks for. With 0, it must refuse any value.
const PREPARED: &[(&str, &[&str], &[&str], usize)] = &[
    ("SELECT s FROM sessions WHERE n = @", &["10"], &["20"], 1),
    ("SELECT s FROM sessions WHERE n - @ > @", &["5", "10"], &["10", "15"], 2),
    ("SELECT s FROM sessions WHERE n > @ AND tag IS NOT NULL", &["0"], &["30"], 1),
    ("SELECT s FROM sessions WHERE n > @ ORDER BY 1", &["0"], &["30"], 1),
    ("SELECT s FROM sessions WHERE n NOT IN (@, @)", &["10", "20"], &["10", "NULL"], 2),
    ("SELECT s FROM sessions WHERE n > @", &["-1"], &["15"], 0),
    ("SELECT s, @ AS v FROM (SELECT s FROM sessions WHERE who = @) q", &["7", "2"], &["8", "1"], 0),
    ("DELETE FROM sessions WHERE n = @", &["10"], &["20"], 1),
    ("DELETE FROM sessions WHERE n NOT IN (@, @)", &["10", "20"], &["10", "NULL"], 2),
    ("DELETE FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @)", &["false"], &["true"], 0),
    ("DELETE FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @) AND tag IS NULL", &["false"], &["true"], 0),
    ("DELETE FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @) AND tag IS NOT NULL", &["false"], &["true"], 0),
    ("DELETE FROM sessions WHERE who IN (SELECT id FROM users WHERE active = @) /* job 5 */", &["false"], &["true"], 0),
    ("UPDATE sessions SET tag = @ WHERE s = @", &["'x'", "1"], &["'y'", "2"], 2),
    ("INSERT INTO copied (s, who) VALUES (@, @)", &["1", "1"], &["2", "NULL"], 2),
];

/// The same statement three times, then with other values, then back again.
fn runs<'a>(first: &'a str, other: &'a str) -> [&'a str; 7] {
    [first, first, first, other, other, first, other]
}

#[test]
fn a_repeated_read_uses_its_own_values() {
    let mut server = Server::new();
    for (statement, first, other) in READS {
        let (first, other) = (fill(statement, first), fill(statement, other));
        for (run, sql) in runs(&first, &other).into_iter().enumerate() {
            assert_eq!(
                server.answer(sql),
                server.own_answer(sql),
                "run {run}: {sql}"
            );
        }
    }
}

#[test]
fn a_repeated_write_changes_only_its_own_rows() {
    let mut server = Server::new();
    for (statement, first, other) in WRITES {
        let (first, other) = (fill(statement, first), fill(statement, other));
        for (run, sql) in runs(&first, &other).into_iter().enumerate() {
            let rows = server.rows_after(sql);
            let own_rows = server.rows_after(&format!("{sql} -- own {run}"));
            assert_eq!(rows, own_rows, "run {run}: {sql}");
        }
    }
}

#[test]
fn a_quote_after_a_backslash_does_not_end_the_text() {
    let server = Server::new();
    server.answer("SELECT s FROM sessions WHERE tag = 'x' AND tag <> 'q'");
    let sql = r"SELECT s FROM sessions WHERE tag = 'x\' AND tag <> 'q'";
    assert!(server.runtime.execute_query(sql).is_err(), "{sql}");
}

#[test]
fn a_prepared_statement_uses_the_given_values_or_refuses_them() {
    let mut server = Server::new();
    let registry = PreparedRegistry::new();
    for (statement, first, other, count) in PREPARED {
        let sql = fill(statement, first);
        let prepared = registry
            .prepare_auto_parameterized(&server.runtime, &sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(prepared.parameter_count, *count, "{sql}");

        server.restore_sessions();
        let before = server.tables();
        let values = other.iter().map(|value| given(value)).collect();
        let result = QueryRequestExecutor::new(&server.runtime, &registry)
            .execute(QueryRequest::prepared(prepared.id, values));
        let after = server.tables();
        if *count == 0 {
            let error = result.err().unwrap_or_else(|| panic!("{sql}: ran"));
            assert!(error.to_string().contains("takes no values"), "{error}");
            assert_eq!(after, before, "{sql}");
            continue;
        }
        let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
        server.restore_sessions();
        let own = server.own_answer(&fill(statement, other));
        assert_eq!(rows(&result.result.records), own, "{sql}");
        assert_eq!(after, server.tables(), "{sql}");
    }
}

/// The value that a client sends for this SQL text.
fn given(value: &str) -> ParamValue {
    match value {
        "NULL" => ParamValue::Null,
        "true" => ParamValue::Bool(true),
        "false" => ParamValue::Bool(false),
        text if text.starts_with('\'') => ParamValue::Text(text.trim_matches('\'').to_string()),
        number => ParamValue::Int64(number.parse().expect("a number")),
    }
}

#[test]
fn a_filter_on_a_view_is_kept() {
    let mut server = Server::new();
    // The view, the filter, a value and the number of rows that match it.
    for (view, column, value, rows) in [
        ("small", "z", 1, 2),
        ("small", "z", 2, 1),
        ("nested", "z", 1, 2),
        ("nested", "z", 3, 1),
    ] {
        let sql = format!("SELECT * FROM {view} WHERE {column} = $1");
        let own = server.own_answer(&format!("SELECT * FROM {view} WHERE {column} = {value}"));
        assert_eq!(own.len(), rows, "{sql}");
        for _ in 0..2 {
            assert_eq!(
                server.with_params(&sql, &[Value::Integer(value)]),
                own,
                "{sql}"
            );
        }
        // A repeat with the values in the text.
        assert_eq!(
            server.answer(&format!("SELECT * FROM {view} WHERE {column} = {value}")),
            own
        );
    }
}
