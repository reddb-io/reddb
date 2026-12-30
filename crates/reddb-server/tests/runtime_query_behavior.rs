#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};

const TEST_CERTIFICATE: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

use reddb_server::auth::{store::AuthStore, AuthConfig};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult, StorageDeployPreset};
use reddb_types::Value;

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("")
}

fn persistent_rt(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("")
}

fn temp_db(prefix: &str, file: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::Builder::new().prefix(prefix).tempdir().expect("");
    let path = dir.path().join(file);
    (dir, path)
}

trait ResExt {
    fn nrows(&self) -> usize;
    fn val(&self, row: usize, col: &str) -> &Value;
    fn i(&self, row: usize, col: &str) -> i64;
    fn ts(&self, row: usize, col: &str) -> i64;
    fn d(&self, row: usize, col: &str) -> String;
    fn b(&self, row: usize, col: &str) -> bool;
    fn u(&self, row: usize, col: &str) -> u64;
    fn t(&self, row: usize, col: &str) -> &str;
    fn is_null(&self, row: usize, col: &str) -> bool;
    fn num_any(&self, row: usize, cols: &[&str]) -> f64;
    fn ids(&self) -> Vec<i64>;
    fn texts(&self, col: &str) -> Vec<String>;
    fn stexts(&self, col: &str) -> Vec<String>;
    fn row_named(&self, name: &str) -> usize;
}

impl ResExt for RuntimeQueryResult {
    fn nrows(&self) -> usize {
        self.result.len()
    }
    fn val(&self, row: usize, col: &str) -> &Value {
        self.result.records[row]
            .get(col)
            .unwrap_or_else(|| panic!("{col} {row}"))
    }
    fn i(&self, row: usize, col: &str) -> i64 {
        match self.result.records[row].get(col) {
            Some(Value::Integer(v)) => *v,
            other => panic!("{row} {col} {other:?}"),
        }
    }
    fn ts(&self, row: usize, col: &str) -> i64 {
        match self.result.records[row].get(col) {
            Some(Value::TimestampMs(v)) => *v,
            other => panic!("{row} {col} {other:?}"),
        }
    }
    fn d(&self, row: usize, col: &str) -> String {
        self.val(row, col).display_string()
    }
    fn b(&self, row: usize, col: &str) -> bool {
        match self.result.records[row].get(col) {
            Some(Value::Boolean(v)) => *v,
            other => panic!("{row} {col} {other:?}"),
        }
    }
    fn u(&self, row: usize, col: &str) -> u64 {
        match self.result.records[row].get(col) {
            Some(Value::UnsignedInteger(v)) => *v,
            Some(Value::Integer(v)) => *v as u64,
            other => panic!("{row} {col} {other:?}"),
        }
    }
    fn t(&self, row: usize, col: &str) -> &str {
        match self.result.records[row].get(col) {
            Some(Value::Text(v)) => v.as_ref(),
            other => panic!("{row} {col} {other:?}"),
        }
    }
    fn is_null(&self, row: usize, col: &str) -> bool {
        matches!(self.result.records[row].get(col), Some(Value::Null))
    }
    fn num_any(&self, row: usize, cols: &[&str]) -> f64 {
        let v = cols
            .iter()
            .find_map(|c| self.result.records[row].get(c))
            .unwrap_or_else(|| panic!("{cols:?} {row}"));
        match v {
            Value::Integer(n) => *n as f64,
            Value::UnsignedInteger(n) => *n as f64,
            Value::Float(n) => *n,
            other => panic!("{row} {other:?}"),
        }
    }
    fn ids(&self) -> Vec<i64> {
        (0..self.nrows()).map(|r| self.i(r, "id")).collect()
    }
    fn texts(&self, col: &str) -> Vec<String> {
        (0..self.nrows())
            .map(|r| self.t(r, col).to_string())
            .collect()
    }
    fn stexts(&self, col: &str) -> Vec<String> {
        let mut v = self.texts(col);
        v.sort();
        v
    }
    fn row_named(&self, name: &str) -> usize {
        self.result
            .records
            .iter()
            .position(|r| matches!(r.get("name"), Some(Value::Text(v)) if v.as_ref() == name))
            .unwrap_or_else(|| panic!("{name}"))
    }
}

trait QueryExt: RuntimeTestExt {
    fn run(&self, batch: &str);
    fn ids(&self, sql: &str) -> Vec<i64>;
    fn ids_p(&self, sql: &str, params: &[Value]) -> Vec<i64>;
    fn sids(&self, sql: &str) -> Vec<i64>;
    fn sel(&self, table: &str, cond: &str) -> Vec<i64>;
    fn sel_p(&self, table: &str, cond: &str, params: &[Value]) -> Vec<i64>;
    fn cnt(&self, table: &str, cond: &str) -> u64;
    fn nrows(&self, sql: &str) -> usize;
    fn aff(&self, sql: &str) -> u64;
    fn t0(&self, sql: &str, col: &str) -> String;
    fn i0(&self, sql: &str, col: &str) -> i64;
    fn u0(&self, sql: &str, col: &str) -> u64;
    fn texts(&self, sql: &str, col: &str) -> Vec<String>;
    fn stexts(&self, sql: &str, col: &str) -> Vec<String>;
    fn qlen(&self, queue: &str) -> u64;
    fn err(&self, sql: &str, needle: &str);
    fn err_p(&self, sql: &str, params: &[Value], needle: &str);
    fn one_t(&self, sql: &str, col: &str, expected: &str);
    fn one_i(&self, sql: &str, col: &str, expected: i64);
    fn node(&self, label: &str, name: &str) -> u64;
    fn tales(&self, nodes: &[(&str, &str)], edges: &[(&str, &str, &str)]);
    fn crud(
        &self,
        t: &str,
        cond: &str,
        params: &[Value],
        expected: &[i64],
        all: &[i64],
        fill: impl Fn(),
    );
}

impl QueryExt for RedDBRuntime {
    fn run(&self, batch: &str) {
        for sql in batch.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            self.exec(sql);
        }
    }
    fn ids(&self, sql: &str) -> Vec<i64> {
        self.exec(sql).ids()
    }
    fn ids_p(&self, sql: &str, params: &[Value]) -> Vec<i64> {
        self.exec_params(sql, params).ids()
    }
    fn sids(&self, sql: &str) -> Vec<i64> {
        let mut v = self.ids(sql);
        v.sort();
        v
    }
    fn sel(&self, table: &str, cond: &str) -> Vec<i64> {
        self.ids(&format!("SELECT id FROM {table} WHERE {cond} ORDER BY id"))
    }
    fn sel_p(&self, table: &str, cond: &str, params: &[Value]) -> Vec<i64> {
        self.ids_p(
            &format!("SELECT id FROM {table} WHERE {cond} ORDER BY id"),
            params,
        )
    }
    fn cnt(&self, table: &str, cond: &str) -> u64 {
        self.u0(
            &format!("SELECT COUNT(*) AS n FROM {table} WHERE {cond}"),
            "n",
        )
    }
    fn nrows(&self, sql: &str) -> usize {
        self.exec(sql).nrows()
    }
    fn aff(&self, sql: &str) -> u64 {
        self.exec(sql).affected_rows
    }
    fn t0(&self, sql: &str, col: &str) -> String {
        self.exec(sql).t(0, col).to_string()
    }
    fn i0(&self, sql: &str, col: &str) -> i64 {
        self.exec(sql).i(0, col)
    }
    fn u0(&self, sql: &str, col: &str) -> u64 {
        self.exec(sql).u(0, col)
    }
    fn texts(&self, sql: &str, col: &str) -> Vec<String> {
        self.exec(sql).texts(col)
    }
    fn stexts(&self, sql: &str, col: &str) -> Vec<String> {
        self.exec(sql).stexts(col)
    }
    fn qlen(&self, queue: &str) -> u64 {
        self.u0(&format!("QUEUE LEN {queue}"), "len")
    }
    fn err(&self, sql: &str, needle: &str) {
        assert!(self.exec_err(sql).to_string().contains(needle));
    }
    fn err_p(&self, sql: &str, params: &[Value], needle: &str) {
        let e = self.execute_query_with_params(sql, params).expect_err(sql);
        assert!(e.to_string().contains(needle));
    }
    fn one_t(&self, sql: &str, col: &str, expected: &str) {
        let r = self.exec(sql);
        assert_eq!((r.nrows(), r.t(0, col)), (1, expected));
    }
    fn one_i(&self, sql: &str, col: &str, expected: i64) {
        let r = self.exec(sql);
        assert_eq!((r.nrows(), r.i(0, col)), (1, expected));
    }
    fn node(&self, label: &str, name: &str) -> u64 {
        let sql = format!(
            "INSERT INTO tales NODE (label, name) VALUES ('{label}', '{name}') RETURNING *"
        );
        self.u0(&sql, "rid")
    }
    fn tales(&self, nodes: &[(&str, &str)], edges: &[(&str, &str, &str)]) {
        for (l, n) in nodes {
            self.exec(&format!(
                "INSERT INTO tales NODE (label, name) VALUES ('{l}', '{n}')"
            ));
        }
        for (l, f, t) in edges {
            self.exec(&format!(
                "INSERT INTO tales EDGE (label, from, to) VALUES ('{l}', '{f}', '{t}')"
            ));
        }
    }
    fn crud(
        &self,
        t: &str,
        cond: &str,
        params: &[Value],
        expected: &[i64],
        all: &[i64],
        fill: impl Fn(),
    ) {
        assert_eq!(self.sel_p(t, cond, params), expected);
        self.exec_params(&format!("UPDATE {t} SET hit = 1 WHERE {cond}"), params);
        assert_eq!(self.sel(t, "hit = 1"), expected);
        self.exec_params(&format!("DELETE FROM {t} WHERE {cond}"), params);
        let left: Vec<i64> = all
            .iter()
            .copied()
            .filter(|id| !expected.contains(id))
            .collect();
        assert_eq!(self.ids(&format!("SELECT id FROM {t} ORDER BY id")), left);
        self.exec(&format!("DELETE FROM {t}"));
        fill();
    }
}

fn collection_model(rt: &RedDBRuntime, name: &str) -> Option<reddb_server::CollectionModel> {
    rt.db()
        .catalog_model_snapshot()
        .collections
        .into_iter()
        .find(|c| c.name == name)
        .map(|c| c.model)
}

fn run_concurrent<T: Send>(n: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let barrier = Barrier::new(n);
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..n)
            .map(|i| {
                let (b, f) = (&barrier, &f);
                s.spawn(move || {
                    b.wait();
                    f(i)
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().expect("")).collect()
    })
}

fn assert_uncommitted_conflict_retries(setup: &str, c1: u64, c2: u64, sql1: &str, sql2: &str) {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    let rt = rt();
    set_current_connection_id(c1);
    rt.run(setup);
    rt.exec("BEGIN");
    rt.exec(sql1);
    set_current_connection_id(c2);
    rt.exec("BEGIN");
    rt.err(sql2, "serialization conflict");
    set_current_connection_id(c1);
    rt.exec("ROLLBACK");
    set_current_connection_id(c2);
    assert_eq!(rt.aff(sql2), 1);
    rt.exec("COMMIT");
    clear_current_connection_id();
}

fn describe_signature(r: &RuntimeQueryResult) -> Vec<(String, String, bool, Option<String>, bool)> {
    let mut rows: Vec<_> = (0..r.nrows())
        .map(|i| {
            let default = match r.result.records[i].get("default") {
                Some(Value::Text(v)) => Some(v.as_ref().to_string()),
                Some(Value::Null) => None,
                other => panic!("{other:?}"),
            };
            (
                r.t(i, "name").into(),
                r.t(i, "type").into(),
                r.b(i, "nullable"),
                default,
                r.b(i, "indexed"),
            )
        })
        .collect();
    rows.sort();
    rows
}

fn seed_join(rt: &RedDBRuntime) {
    rt.run(
        "CREATE TABLE users (id INT, name TEXT);
         CREATE TABLE orders (id INT, user_id INT, region_id INT, total INT);
         CREATE TABLE regions (id INT, name TEXT);
         INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Linus'), (3, 'Grace');
         INSERT INTO orders (id, user_id, region_id, total) VALUES (10, 1, 100, 50), (11, 2, 200, 75), (12, 99, 999, 999);
         INSERT INTO regions (id, name) VALUES (100, 'NA'), (200, 'EU')",
    );
}

#[test]
fn join_query_executes_against_real_table_rows() {
    let rt = rt();
    rt.run(
        "CREATE TABLE users (id INT, name TEXT); CREATE TABLE orders (id INT, user_id INT, total INT);
         INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Linus'), (3, 'Grace');
         INSERT INTO orders (id, user_id, total) VALUES (10, 1, 50), (11, 2, 75), (12, 99, 999)",
    );
    let r = rt.exec(
        "FROM users u JOIN orders o ON u.id = o.user_id RETURN u.name, o.total ORDER BY o.total",
    );
    assert_eq!((r.engine, r.nrows()), ("runtime-join", 2));
    assert_eq!((r.t(0, "name"), r.i(0, "total")), ("Ada", 50));
    assert_eq!((r.t(1, "name"), r.i(1, "total")), ("Linus", 75));
}

#[test]
fn select_led_inner_join_executes_against_real_table_rows() {
    let rt = rt();
    seed_join(&rt);
    let r = rt.exec("SELECT u.name AS user_name, o.total AS total FROM users u JOIN orders o ON u.id = o.user_id ORDER BY o.total");
    assert_eq!((r.engine, r.nrows()), ("runtime-join", 2));
    assert_eq!((r.t(0, "user_name"), r.i(0, "total")), ("Ada", 50));
    assert_eq!((r.t(1, "user_name"), r.i(1, "total")), ("Linus", 75));
}

#[test]
fn select_led_outer_and_cross_join_flavors_execute() {
    let rt = rt();
    seed_join(&rt);
    let l = rt.exec("SELECT u.name AS user_name, o.total AS total FROM users u LEFT JOIN orders o ON u.id = o.user_id ORDER BY u.name");
    assert_eq!(
        (l.nrows(), l.t(0, "user_name"), l.t(1, "user_name")),
        (3, "Ada", "Grace")
    );
    assert!(l.is_null(1, "total"));
    let r = rt.exec("SELECT u.name AS user_name, o.total AS total FROM users u RIGHT JOIN orders o ON u.id = o.user_id ORDER BY o.total");
    assert_eq!((r.nrows(), r.i(2, "total")), (3, 999));
    assert!(r.is_null(2, "user_name"));
    assert_eq!(rt.nrows("SELECT u.name AS user_name, o.total AS total FROM users u FULL JOIN orders o ON u.id = o.user_id"), 4);
    assert_eq!(
        rt.nrows(
            "SELECT u.name AS user_name, r.name AS region_name FROM users u CROSS JOIN regions r"
        ),
        6
    );
}

#[test]
fn select_led_multiple_table_joins_execute() {
    let rt = rt();
    seed_join(&rt);
    let r = rt.exec("SELECT u.name AS user_name, o.total AS total, r.name AS region_name FROM users u JOIN orders o ON u.id = o.user_id JOIN regions r ON o.region_id = r.id ORDER BY o.total");
    assert_eq!((r.engine, r.nrows()), ("runtime-join", 2));
    assert_eq!(
        (r.t(0, "user_name"), r.i(0, "total"), r.t(0, "region_name")),
        ("Ada", 50, "NA")
    );
    assert_eq!(
        (r.t(1, "user_name"), r.t(1, "region_name")),
        ("Linus", "EU")
    );
}

#[test]
fn inner_join_on_applies_every_condition() {
    let rt = rt();
    rt.run(
        "CREATE TABLE tickets (id INT, owner INT, title TEXT);
         CREATE TABLE people (id INT, name TEXT, age INT, active BOOLEAN);
         CREATE TABLE tags (ticket INT, tag TEXT);
         INSERT INTO tickets (id, owner, title) VALUES (1, 1, 't1'), (2, 2, 't2'), (3, 2, 't3'), (4, 3, 't4');
         INSERT INTO people (id, name, age, active) VALUES (1, 'ann', 30, true), (2, 'bob', 40, false), (3, 'cid', NULL, true);
         INSERT INTO tags (ticket, tag) VALUES (2, 'red'), (3, 'blue'), (4, 'red')",
    );
    let titles = |sql: &str, p: &[Value]| rt.exec_params(sql, p).stexts("title").join(" ");
    let base = "SELECT t.title AS title FROM tickets t JOIN people p ON";
    for (c, exp) in [
        ("p.id = 2", "t2 t3"),
        ("2 = p.id", "t2 t3"),
        ("p.name = 'bob'", "t2 t3"),
        ("p.active = false", "t2 t3"),
        ("p.active", "t1 t4"),
        ("NOT p.active", "t2 t3"),
        ("p.age > 35", "t2 t3"),
        ("p.id <> 2", "t1 t4"),
        ("p.age IS NULL", "t4"),
        ("p.name LIKE 'b%'", "t2 t3"),
        ("p.id IN (1, 2)", "t1 t2 t3"),
        ("p.id BETWEEN 1 AND 2", "t1 t2 t3"),
        ("LOWER(p.name) = 'bob'", "t2 t3"),
        ("p.id + 1 = 3", "t2 t3"),
        ("(p.name = 'bob' OR p.name = 'cid')", "t2 t3 t4"),
        ("t.id = p.id", "t1 t2"),
        ("t.id > p.id", "t3 t4"),
        ("p.id = 2 AND t.id = 3", "t3"),
        ("p.id = 2 WHERE t.id = 3", "t3"),
        ("p.id = -2", ""),
        ("p.name = NULL", ""),
        ("age = 40", "t2 t3"),
    ] {
        assert_eq!(titles(&format!("{base} t.owner = p.id AND {c}"), &[]), exp);
    }
    for (on, exp) in [
        ("p.id = 2 AND t.owner = p.id", "t2 t3"),
        ("(t.owner = p.id AND p.id = 2)", "t2 t3"),
        ("t.id = t.owner AND t.owner = p.id", "t1 t2"),
        ("p.id = 2", "t1 t2 t3 t4"),
        ("t.id = t.owner", "t1 t1 t1 t2 t2 t2"),
        ("1 = 1", "t1 t1 t1 t2 t2 t2 t3 t3 t3 t4 t4 t4"),
        (
            "t.owner = p.id AND p.id = 2 OR p.id = 3",
            "t1 t2 t2 t3 t3 t4",
        ),
    ] {
        assert_eq!(titles(&format!("{base} {on}"), &[]), exp);
    }
    for (rest, exp) in [
        ("AND p.id = 2 JOIN tags g ON g.ticket = t.id", "t2 t3"),
        ("JOIN tags g ON g.ticket = t.id AND g.tag = 'red'", "t2 t4"),
        (
            "JOIN tags g ON g.ticket = t.id AND g.tag = 'red' AND p.id = 3",
            "t4",
        ),
        ("AND p.id = 2 ORDER BY t.id DESC LIMIT 1", "t3"),
    ] {
        assert_eq!(titles(&format!("{base} t.owner = p.id {rest}"), &[]), exp);
    }
    let psql = format!("{base} t.owner = p.id AND p.name = $1 AND t.id > $2");
    let bob = Value::text("bob".to_string());
    assert_eq!(titles(&psql, &[bob.clone(), Value::Integer(2)]), "t3");
    assert_eq!(titles(&psql, &[bob, Value::Integer(1)]), "t2 t3");
    let r = rt.exec("SELECT p.name AS name, COUNT(*) AS n FROM tickets t JOIN people p ON t.owner = p.id AND p.id = 2 GROUP BY p.name");
    assert_eq!((r.nrows(), r.t(0, "name"), r.u(0, "n")), (1, "bob", 2));
    for (stmt, exp) in [
        ("UPDATE tickets SET title = 'mine' FROM people p WHERE tickets.owner = p.id AND p.id = 1", "mine t2 t3 t4"),
        ("MERGE INTO tickets t USING people p ON t.id = p.id AND p.id > 0 WHEN MATCHED THEN UPDATE SET title = p.name WHEN NOT MATCHED THEN INSERT (id, owner, title) VALUES (9, 9, 'new')", "ann bob cid t4"),
        ("DELETE FROM tickets USING people p WHERE tickets.owner = p.id AND p.id = 3", "ann bob cid"),
        ("DELETE FROM tickets WHERE id IN (SELECT t.id FROM tickets t JOIN people p ON t.owner = p.id AND p.id = 2)", "ann"),
    ] {
        rt.exec(stmt);
        assert_eq!(titles("SELECT title FROM tickets", &[]), exp);
    }
}

fn seed_subquery(rt: &RedDBRuntime) {
    rt.run(
        "CREATE TABLE t (id INT, name TEXT); CREATE TABLE other (id INT, name TEXT, value INT);
         INSERT INTO t (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three');
         INSERT INTO other (id, name, value) VALUES (1, 'x', 10), (2, 'y', 20), (3, 'x', 30)",
    );
}

#[test]
fn subquery_expr_in_predicate_executes_uncorrelated_select() {
    let rt = rt();
    seed_subquery(&rt);
    let r = rt.exec(
        "SELECT id, name FROM t WHERE id IN (SELECT id FROM other WHERE name = 'x') ORDER BY id",
    );
    assert_eq!(
        (r.nrows(), r.i(0, "id"), r.t(0, "name"), r.i(1, "id")),
        (2, 1, "one", 3)
    );
}

#[test]
fn subquery_expr_scalar_comparison_executes() {
    let rt = rt();
    seed_subquery(&rt);
    let r = rt.exec("SELECT id, name FROM t WHERE id = (SELECT MAX(id) FROM other)");
    assert_eq!((r.nrows(), r.i(0, "id"), r.t(0, "name")), (1, 3, "three"));
}

#[test]
fn subquery_expr_scalar_projection_executes() {
    let rt = rt();
    seed_subquery(&rt);
    let r = rt.exec("SELECT name, (SELECT COUNT(*) FROM other) AS n FROM t ORDER BY id LIMIT 1");
    assert_eq!((r.nrows(), r.t(0, "name"), r.i(0, "n")), (1, "one", 3));
}

#[test]
fn subquery_expr_scalar_multi_row_errors() {
    let rt = rt();
    seed_subquery(&rt);
    rt.err(
        "SELECT id FROM t WHERE id = (SELECT id FROM other)",
        "scalar subquery returned more than one row",
    );
}

#[test]
fn subquery_expr_correlated_subquery_errors() {
    let rt = rt();
    seed_subquery(&rt);
    let e = rt
        .exec_err("SELECT id FROM t WHERE id = (SELECT id FROM other WHERE other.id = t.id)")
        .to_string();
    assert!(e.contains("NOT_YET_SUPPORTED") && e.contains("correlated subqueries"));
}

fn seed_concat(rt: &RedDBRuntime) {
    rt.run("CREATE TABLE concat_t (id INT, name TEXT, other TEXT); INSERT INTO concat_t (id, name, other) VALUES (7, 'alice', 'smith')");
}

#[test]
fn concat_operator_literal_column_and_mixed_values_return_plain_text() {
    let rt = rt();
    seed_concat(&rt);
    for (sql, exp) in [
        ("SELECT 'a' || 'b' AS v", "ab"),
        ("SELECT name || '!' AS v FROM concat_t LIMIT 1", "alice!"),
        (
            "SELECT name || other AS v FROM concat_t LIMIT 1",
            "alicesmith",
        ),
        (
            "SELECT name || ' (' || id || ')' AS v FROM concat_t LIMIT 1",
            "alice (7)",
        ),
    ] {
        assert_eq!(rt.t0(sql, "v"), exp);
    }
}

#[test]
fn concat_operator_formats_typed_values_on_either_side_and_in_chains() {
    let rt = rt();
    rt.run("CREATE TABLE parts (n INT, big BIGINT, f FLOAT, amount DECIMAL, active BOOLEAN, day DATE, label TEXT); INSERT INTO parts (n, big, f, amount, active, day, label) VALUES (7, 9007199254740993, 2.5, '1.23', true, '2024-02-29', 'item')");
    for (expr, exp) in [
        ("n || label", "7item"),
        ("label || n", "item7"),
        ("big || ':' || f", "9007199254740993:2.5"),
        (
            "amount || ':' || active || ':' || day",
            "1.2300:true:2024-02-29",
        ),
        (
            "day || ':' || active || ':' || amount",
            "2024-02-29:true:1.2300",
        ),
        ("label || (n || '!')", "item7!"),
        ("CONCAT(label, NULL, n)", "item7"),
    ] {
        assert_eq!(rt.t0(&format!("SELECT {expr} AS v FROM parts"), "v"), exp);
    }
    for (expr, exp) in [
        ("7 || 'x'", "7x"),
        ("'x' || 7", "x7"),
        ("true || '-' || 3", "true-3"),
        ("CONCAT('x', NULL, 'y')", "xy"),
    ] {
        assert_eq!(rt.t0(&format!("SELECT {expr} AS v"), "v"), exp);
    }
    for expr in [
        "NULL || n",
        "n || NULL",
        "label || NULL || n",
        "n || NULL || label",
    ] {
        assert!(rt
            .exec(&format!("SELECT {expr} AS v FROM parts"))
            .is_null(0, "v"));
    }
}

#[test]
fn concat_operator_preserves_native_column_formatting() {
    let rt = rt();
    rt.run("CREATE TABLE assets (token UUID, mac MACADDR, link ROWREF, label TEXT, missing TEXT); INSERT INTO assets (token, mac, link, label, missing) VALUES ('00112233-4455-6677-8899-aabbccddeeff', '01:23:45:67:89:ab', 'row:other:42', 'item', NULL)");
    assert_eq!(
        rt.exec("SELECT token FROM assets").val(0, "token"),
        &Value::Uuid(0x00112233445566778899aabbccddeeff_u128.to_be_bytes())
    );
    for (expr, exp) in [
        ("label || token", "item00112233-4455-6677-8899-aabbccddeeff"),
        ("token || label", "00112233-4455-6677-8899-aabbccddeeffitem"),
        ("mac || '/' || link", "01:23:45:67:89:ab/row:other:42"),
        (
            "CONCAT(label, missing, token)",
            "item00112233-4455-6677-8899-aabbccddeeff",
        ),
    ] {
        assert_eq!(rt.t0(&format!("SELECT {expr} AS v FROM assets"), "v"), exp);
    }
    assert!(rt
        .exec("SELECT missing || token AS v FROM assets")
        .is_null(0, "v"));
}

#[test]
fn concat_operator_handles_bound_values_and_nulls() {
    let rt = rt();
    seed_concat(&rt);
    let sql = "SELECT $1 || name || $2 AS v FROM concat_t";
    for (l, r, exp) in [
        (
            Value::Integer(7),
            Value::Boolean(false),
            Value::text("7alicefalse"),
        ),
        (
            Value::Date(0),
            Value::Decimal(12_300),
            Value::text("1970-01-01alice1.2300"),
        ),
        (
            Value::Email("a@example.com".into()),
            Value::Url("https://example.com/".into()),
            Value::text("a@example.comalicehttps://example.com/"),
        ),
        (Value::Null, Value::Integer(7), Value::Null),
        (Value::Integer(7), Value::Null, Value::Null),
    ] {
        assert_eq!(rt.exec_params(sql, &[l, r]).val(0, "v"), &exp);
    }
}

#[test]
fn concat_function_uses_same_plain_text_coercion_as_operator() {
    let rt = rt();
    seed_concat(&rt);
    assert_eq!(rt.t0("SELECT CONCAT('a', 'b') AS v", "v"), "ab");
    assert_eq!(
        rt.t0("SELECT CONCAT(name, '!') AS v FROM concat_t LIMIT 1", "v"),
        "alice!"
    );
}

#[test]
fn unaliased_expression_columns_use_source_text_labels() {
    let rt = rt();
    rt.run("CREATE TABLE expr_label_t (id INT, name TEXT); INSERT INTO expr_label_t (id, name) VALUES (8, 'alice')");
    for (expr, col, exp) in [
        ("UPPER(name)", "UPPER(name)", "ALICE"),
        ("name || '!'", "name || '!'", "alice!"),
        ("COALESCE(name, 'fb')", "COALESCE(name, 'fb')", "alice"),
        ("UPPER(name) AS upn", "upn", "ALICE"),
    ] {
        let r = rt.exec(&format!("SELECT {expr} FROM expr_label_t LIMIT 1"));
        assert_eq!(
            (r.result.columns.as_slice(), r.t(0, col)),
            (&[col.to_string()][..], exp)
        );
    }
    let mul = rt.exec("SELECT id * 2 FROM expr_label_t LIMIT 1");
    assert_eq!(
        (mul.result.columns.as_slice(), mul.i(0, "id * 2")),
        (&["id * 2".to_string()][..], 16)
    );
}

#[test]
fn current_time_bare_builtins_are_single_row_scalars_and_work_in_expressions() {
    let rt = rt();
    let (cur, now) = (
        rt.exec("SELECT CURRENT_TIMESTAMP AS ts"),
        rt.exec("SELECT NOW() AS ts"),
    );
    assert_eq!((cur.nrows(), now.nrows()), (1, 1));
    assert!((cur.ts(0, "ts") - now.ts(0, "ts")).abs() <= 1_000);
    let d_res = rt.exec("SELECT CURRENT_DATE AS d");
    let date = d_res.d(0, "d");
    assert_eq!(
        (
            d_res.nrows(),
            date.len(),
            date.as_bytes()[4],
            date.as_bytes()[7]
        ),
        (1, 10, b'-', b'-')
    );
    let t_res = rt.exec("SELECT CURRENT_TIME AS t");
    let time = t_res.d(0, "t");
    assert_eq!(
        (
            t_res.nrows(),
            time.len(),
            time.as_bytes()[2],
            time.as_bytes()[5]
        ),
        (1, 8, b':', b':')
    );
    rt.run("CREATE TABLE time_t (recorded_at TIMESTAMP_MS, name TEXT); INSERT INTO time_t (recorded_at, name) VALUES (32503680000000, 'future')");
    let p = rt.exec("SELECT recorded_at >= CURRENT_TIMESTAMP - 86400000 AS keep_row FROM time_t");
    assert_eq!((p.nrows(), p.b(0, "keep_row")), (1, true));
    rt.one_t(
        "SELECT name FROM time_t WHERE recorded_at >= CURRENT_TIMESTAMP - 86400000",
        "name",
        "future",
    );
}

#[test]
fn describe_table_returns_declared_columns_and_index_flags() {
    let rt = rt();
    rt.run("CREATE TABLE describe_users (id INT PRIMARY KEY, email TEXT NOT NULL, name TEXT DEFAULT = 'unknown', age INT); CREATE INDEX idx_describe_users_email ON describe_users (email) USING HASH");
    let d = rt.exec("DESCRIBE describe_users");
    assert_eq!(
        d.result.columns,
        vec!["name", "type", "nullable", "default", "indexed"]
    );
    assert_eq!(d.nrows(), 4);
    assert_eq!(d.stexts("name"), vec!["age", "email", "id", "name"]);
    let (id, email, name, age) = (
        d.row_named("id"),
        d.row_named("email"),
        d.row_named("name"),
        d.row_named("age"),
    );
    assert_eq!((d.t(id, "type"), d.b(id, "nullable")), ("INT", false));
    assert_eq!(
        (
            d.t(email, "type"),
            d.b(email, "nullable"),
            d.b(email, "indexed")
        ),
        ("TEXT", false, true)
    );
    assert_eq!(
        (d.b(name, "nullable"), d.t(name, "default")),
        (true, "unknown")
    );
    assert_eq!(
        (
            d.b(age, "nullable"),
            d.is_null(age, "default"),
            d.b(age, "indexed")
        ),
        (true, true, false)
    );
}

#[test]
fn describe_unknown_collection_reports_clear_error() {
    rt().err("DESCRIBE missing_collection", "COLLECTION_NOT_FOUND");
}

#[test]
fn show_create_table_round_trips_declared_schema_and_indexes() {
    let orig = rt();
    orig.run("CREATE TABLE show_create_users (id INT PRIMARY KEY, email TEXT NOT NULL UNIQUE, name TEXT DEFAULT = 'unknown', active BOOLEAN DEFAULT = true, score FLOAT DEFAULT = 1.5); CREATE INDEX idx_show_create_users_email ON show_create_users (email) USING HASH");
    let shown = orig.exec("SHOW CREATE TABLE show_create_users");
    assert_eq!(
        (shown.result.columns.as_slice(), shown.nrows()),
        (&["ddl".to_string()][..], 1)
    );
    let ddl = shown.t(0, "ddl");
    assert!(
        ddl.contains("CREATE TABLE show_create_users")
            && ddl.contains(
                "CREATE INDEX idx_show_create_users_email ON show_create_users (email) USING HASH"
            )
    );
    let fresh = rt();
    fresh.run(ddl);
    assert_eq!(
        describe_signature(&fresh.exec("DESCRIBE show_create_users")),
        describe_signature(&orig.exec("DESCRIBE show_create_users"))
    );
}

#[test]
fn show_create_unknown_collection_reports_clear_error() {
    rt().err(
        "SHOW CREATE TABLE missing_collection",
        "COLLECTION_NOT_FOUND",
    );
}

#[test]
fn config_reference_compares_stored_value_without_reparsing_sql() {
    let rt = rt();
    rt.run("CREATE TABLE tokens (id INT, token TEXT); INSERT INTO tokens (id, token) VALUES (1, 'normal_id'), (2, 'other_id'); SET CONFIG my.attack = '1=1 OR 1=1'");
    assert_eq!(
        rt.nrows("SELECT id FROM tokens WHERE token = $config.my.attack"),
        0
    );
    rt.exec("SET CONFIG my.attack = 'normal_id'");
    rt.one_i(
        "SELECT id FROM tokens WHERE token = $config.my.attack",
        "id",
        1,
    );
}

#[test]
fn secret_reference_masks_projection_and_updates_vault_value() {
    let (_dir, path) = temp_db("reddb-test-runtime-secret-", "runtime-secret-test.rdb");
    let opts = RedDBOptions::persistent(&path)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("");
    let rt = RedDBRuntime::with_options(opts).expect("");
    let pager = rt.db().store().pager().expect("").clone();
    let auth = Arc::new(
        AuthStore::with_vault_certificate(AuthConfig::default(), pager, TEST_CERTIFICATE)
            .expect(""),
    );
    rt.set_auth_store(Arc::clone(&auth));
    rt.run("CREATE TABLE tokens (id INT, token TEXT); INSERT INTO tokens (id, token) VALUES (1, 'normal_id'), (2, 'other_id'); SET SECRET my.attack = '1=1 OR 1=1'");
    let p = rt.exec("SELECT $secret.my.attack AS secret_value FROM tokens LIMIT 1");
    assert!(matches!(p.val(0, "secret_value"), Value::Secret(_)));
    assert_eq!(p.d(0, "secret_value"), "***");
    assert_eq!(
        rt.t0("VAULT REVEAL red.vault.my.attack", "value"),
        "1=1 OR 1=1"
    );
    assert!(auth.vault_kv_get("my.attack").is_none());
    assert_eq!(
        rt.nrows("SELECT id FROM tokens WHERE token = $secret.my.attack"),
        0
    );
    rt.exec("SET SECRET my.attack = 'normal_id'");
    assert_eq!(
        rt.t0("VAULT REVEAL red.vault.my.attack", "value"),
        "normal_id"
    );
    rt.one_i(
        "SELECT id FROM tokens WHERE token = $secrets.default.my.attack",
        "id",
        1,
    );
    drop(rt);
}

#[test]
fn event_routes_to_outbox_dlq_when_target_queue_full() {
    let rt = rt();
    rt.run("CREATE QUEUE user_events MAX_SIZE 1; CREATE TABLE users (id INT, name TEXT) WITH EVENTS TO user_events; INSERT INTO users (id, name) VALUES (1, 'Alice'); INSERT INTO users (id, name) VALUES (2, 'Bob')");
    assert!(rt.qlen("user_events_outbox_dlq") >= 1);
}

#[test]
fn target_queue_stays_at_max_size_on_overflow() {
    let rt = rt();
    rt.run("CREATE QUEUE orders_events MAX_SIZE 1; CREATE TABLE orders (id INT) WITH EVENTS TO orders_events; INSERT INTO orders (id) VALUES (1); INSERT INTO orders (id) VALUES (2); INSERT INTO orders (id) VALUES (3)");
    assert_eq!(
        (
            rt.qlen("orders_events"),
            rt.qlen("orders_events_outbox_dlq")
        ),
        (1, 2)
    );
}

#[test]
fn dlq_is_auto_created_on_first_overflow() {
    let rt = rt();
    rt.run("CREATE QUEUE logs_events MAX_SIZE 1; CREATE TABLE logs (msg TEXT) WITH EVENTS TO logs_events; INSERT INTO logs (msg) VALUES ('first'); INSERT INTO logs (msg) VALUES ('second')");
    let dlq = rt.execute_query("QUEUE LEN logs_events_outbox_dlq");
    assert!(dlq.is_ok());
    assert_eq!(dlq.expect("").u(0, "len"), 1);
}

#[test]
fn select_star_returns_graph_entities_inserted_into_collection() {
    let rt = rt();
    rt.tales(
        &[("cinderella", "Cinderella"), ("prince", "Prince Charming")],
        &[("rescues", "prince", "cinderella")],
    );
    let all = rt.exec("SELECT * FROM tales");
    assert_eq!(all.nrows(), 3);
    assert_eq!(
        all.stexts("red_entity_type"),
        vec!["graph_edge", "graph_node", "graph_node"]
    );
    let edge = all.result.records.iter().find(|r| matches!(r.get("red_entity_type"), Some(Value::Text(t)) if t.as_ref() == "graph_edge")).expect("");
    assert_eq!(edge.get("label"), Some(&Value::text("rescues")));
    assert!(
        edge.get("from_rid").is_some()
            && edge.get("to_rid").is_some()
            && edge.get("from").is_none()
            && edge.get("to").is_none()
    );
    let f = rt.exec("SELECT label, name FROM tales WHERE label = 'cinderella'");
    assert_eq!(
        (f.nrows(), f.t(0, "label"), f.t(0, "name")),
        (1, "cinderella", "Cinderella")
    );
}

#[test]
fn create_graph_declares_collection_before_node_insert() {
    let rt = rt();
    rt.exec("CREATE GRAPH g");
    assert_eq!(
        collection_model(&rt, "g"),
        Some(reddb_server::CollectionModel::GRAPH)
    );
    rt.exec("INSERT INTO g NODE (label, name) VALUES ('hero', 'Ada')");
    rt.one_t("SELECT label, name FROM g", "label", "hero");
}

#[test]
fn create_vector_declares_dimension_and_metric() {
    let rt = rt();
    rt.run("CREATE VECTOR embeddings DIM 4; CREATE VECTOR vec_rerank DIM 8 METRIC cosine");
    let snap = rt.db().catalog_model_snapshot();
    let emb = snap
        .collections
        .iter()
        .find(|c| c.name == "embeddings")
        .expect("");
    assert_eq!(emb.model, reddb_server::CollectionModel::Vector);
    assert_eq!(emb.vector_dimension, Some(4));
    assert_eq!(
        emb.vector_metric,
        Some(reddb_server::storage::engine::distance::DistanceMetric::Cosine)
    );
    let r = rt.exec("SHOW COLLECTIONS WHERE name IN ('embeddings', 'vec_rerank') ORDER BY name");
    assert_eq!(r.nrows(), 2);
    assert_eq!(
        (r.t(0, "name"), r.u(0, "dimension"), r.t(0, "metric")),
        ("embeddings", 4, "cosine")
    );
    assert_eq!(
        (r.t(1, "name"), r.u(1, "dimension"), r.t(1, "metric")),
        ("vec_rerank", 8, "cosine")
    );
}

#[test]
fn show_collections_reports_declared_models_for_probabilistic_collections() {
    let rt = rt();
    rt.run("CREATE TABLE t_users (id INT); CREATE GRAPH g_graph; CREATE VECTOR v_embed DIM 2; CREATE QUEUE q_jobs; CREATE KV kv_cache; CREATE TIMESERIES ts_metrics RETENTION 7 d; CREATE HLL h_visitors; CREATE SKETCH s_freqs; CREATE FILTER f_seen");
    let rows = rt.exec("SHOW COLLECTIONS WHERE name IN ('f_seen', 'g_graph', 'h_visitors', 'kv_cache', 'q_jobs', 's_freqs', 't_users', 'ts_metrics', 'v_embed')");
    assert_eq!(rows.nrows(), 6);
    for (n, m) in [
        ("g_graph", "graph"),
        ("kv_cache", "kv"),
        ("q_jobs", "queue"),
        ("t_users", "table"),
        ("ts_metrics", "time_series"),
        ("v_embed", "vector"),
    ] {
        assert_eq!(rows.t(rows.row_named(n), "model"), m);
    }
    let sk = rt.exec(
        "SELECT name, kind FROM red.sketches WHERE name IN ('f_seen', 'h_visitors', 's_freqs')",
    );
    assert_eq!(sk.nrows(), 3);
    for (n, k) in [
        ("f_seen", "filter"),
        ("h_visitors", "hll"),
        ("s_freqs", "sketch"),
    ] {
        assert_eq!(sk.t(sk.row_named(n), "kind"), k);
    }
}

#[test]
fn probabilistic_sql_read_forms_match_command_results() {
    let rt = rt();
    rt.run("CREATE HLL h_visitors; HLL ADD h_visitors 'alice' 'bob' 'carol'");
    let h = rt.exec("SELECT CARDINALITY FROM h_visitors");
    assert_eq!(
        (h.nrows(), h.u(0, "cardinality")),
        (1, rt.u0("HLL COUNT h_visitors", "count"))
    );
    rt.run("CREATE SKETCH s_freqs; SKETCH ADD s_freqs 'red' 3; SKETCH ADD s_freqs 'blue' 1");
    let s = rt.exec("SELECT FREQ('red') AS red_count, FREQ('blue') FROM s_freqs");
    assert_eq!(
        (s.nrows(), s.u(0, "red_count"), s.u(0, "freq_2")),
        (1, rt.u0("SKETCH COUNT s_freqs 'red'", "estimate"), 1)
    );
    rt.run("CREATE FILTER f_seen; FILTER ADD f_seen 'alice'");
    let fc = rt.exec("FILTER CHECK f_seen 'alice'");
    let fs = rt.exec("SELECT CONTAINS('alice') AS hit FROM f_seen WHERE hit = true");
    assert_eq!((fs.nrows(), fs.b(0, "hit")), (1, fc.b(0, "exists")));
    assert_eq!(
        rt.nrows("SELECT CONTAINS('missing') AS hit FROM f_seen WHERE hit = true"),
        0
    );
}

#[test]
fn probabilistic_sql_read_forms_reject_wrong_collection_kind() {
    let rt = rt();
    rt.exec("CREATE SKETCH s_freqs");
    let msg = rt.exec_err("SELECT CARDINALITY FROM s_freqs").to_string();
    assert!(
        msg.contains("only supported for hll collections") && msg.contains("'s_freqs' is sketch")
    );
}

#[test]
fn native_vector_collection_validates_inserts_and_searches_by_metric() {
    let rt = rt();
    rt.exec("CREATE VECTOR v DIM 2 METRIC cosine");
    for (n, x, y) in [
        ("a", 1.0, 0.0),
        ("b", 0.9, 0.1),
        ("c", 0.8, 0.2),
        ("d", 0.0, 1.0),
        ("e", 0.1, 0.9),
        ("f", 0.1, 0.4),
        ("g", 0.2, 0.2),
        ("h", 2.0, 0.0),
        ("i", 0.0, 2.0),
        ("j", 0.4, 0.4),
    ] {
        rt.exec(&format!(
            "INSERT INTO v VECTOR (embedding, content) VALUES ([{x}, {y}], '{n}')"
        ));
    }
    let bad = rt
        .exec_err("INSERT INTO v VECTOR (embedding, content) VALUES ([1.0, 2.0, 3.0], 'bad')")
        .to_string();
    assert!(bad.contains("expected 2") && bad.contains("got 3"));
    let cos = rt.exec("VECTOR SEARCH v SIMILAR TO [1.0, 0.0] LIMIT 3");
    assert_eq!(cos.texts("content"), ["a", "h", "b"]);
    for (row, vec) in [[1.0_f32, 0.0], [2.0, 0.0], [0.9, 0.1]].iter().enumerate() {
        let exp = 1.0
            - reddb_server::storage::engine::distance::distance(
                &[1.0_f32, 0.0],
                vec,
                reddb_server::storage::engine::distance::DistanceMetric::Cosine,
            ) as f64;
        let Value::Float(act) = cos.val(row, "score") else {
            panic!()
        };
        assert_eq!(act.to_bits(), exp.to_bits());
    }
    assert_eq!(
        rt.texts(
            "VECTOR SEARCH v SIMILAR TO [0.0, 0.0] METRIC l2 LIMIT 3",
            "content"
        ),
        ["g", "f", "j"]
    );
    assert_eq!(
        rt.texts(
            "VECTOR SEARCH v SIMILAR TO [1.0, 0.0] METRIC inner_product LIMIT 3",
            "content"
        ),
        ["h", "a", "b"]
    );
    rt.one_t(
        "VECTOR SEARCH v SIMILAR TO [0.0, 0.0] METRIC l2 THRESHOLD 0.1 LIMIT 10",
        "content",
        "g",
    );
}

#[test]
fn vector_turbo_collection_searches_with_inner_product_and_cosine() {
    let rt = rt();
    rt.exec("CREATE COLLECTION turbo_ip KIND vector.turbo DIM 2 METRIC IP");
    for (n, x, y) in [
        ("wide", 3.0, 3.0),
        ("unit", 1.0, 0.0),
        ("orthogonal", 0.0, 1.0),
    ] {
        rt.exec(&format!(
            "INSERT INTO turbo_ip VECTOR (embedding, content) VALUES ([{x}, {y}], '{n}')"
        ));
    }
    let ip = rt.exec("VECTOR SEARCH turbo_ip SIMILAR TO [1.0, 0.0] LIMIT 3");
    assert_eq!((ip.t(0, "content"), ip.t(1, "content")), ("wide", "unit"));
    let cos = rt.exec("VECTOR SEARCH turbo_ip SIMILAR TO [1.0, 0.0] METRIC cosine LIMIT 3");
    assert_eq!((cos.t(0, "content"), cos.t(1, "content")), ("unit", "wide"));
    let cat = rt.exec("SHOW COLLECTIONS WHERE name = 'turbo_ip'");
    assert_eq!(
        (cat.u(0, "dimension"), cat.t(0, "metric")),
        (2, "inner_product")
    );
}

#[test]
fn vector_turbo_collection_reopens_without_tv_snapshot() {
    let (_dir, path) = temp_db(
        "reddb-test-vector-turbo-reopen-",
        "reddb-vector-turbo-reopen.db",
    );
    persistent_rt(&path).run("CREATE COLLECTION turbo_reopen KIND vector.turbo DIM 2 METRIC cosine; INSERT INTO turbo_reopen VECTOR (embedding, content) VALUES ([1.0, 0.0], 'persisted')");
    let rt = persistent_rt(&path);
    assert_eq!(
        rt.t0(
            "VECTOR SEARCH turbo_reopen SIMILAR TO [1.0, 0.0] LIMIT 1",
            "content"
        ),
        "persisted"
    );
    assert!(!path.with_extension("tv").exists());
}

#[test]
fn vector_turbo_search_matches_scalar_oracle_top_k() {
    use reddb_server::runtime::vector_turbo_kind::TURBO_CODEC_SEED;
    use reddb_server::storage::engine::distance::DistanceMetric;
    use reddb_server::storage::engine::turboquant::index::TurboQuantIndex;
    use reddb_server::storage::EntityId;
    let rt = rt();
    rt.exec("CREATE COLLECTION turbo_oracle KIND vector.turbo DIM 8 METRIC cosine");
    let fmt = |v: &[f32]| {
        v.iter()
            .map(|x| format!("{x}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut oracle = TurboQuantIndex::new(8, TURBO_CODEC_SEED);
    for i in 0..32u32 {
        let mut v = vec![((i / 8) as f32) * 0.05; 8];
        v[(i as usize) % 8] = 1.0 + (i as f32) * 0.001;
        rt.exec(&format!(
            "INSERT INTO turbo_oracle VECTOR (embedding, content) VALUES ([{}], 'v{i}')",
            fmt(&v)
        ));
        oracle.insert(EntityId::new(u64::from(i) + 1), v);
    }
    let q = [0.0_f32, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0];
    let res = rt.exec(&format!(
        "VECTOR SEARCH turbo_oracle SIMILAR TO [{}] LIMIT 4",
        fmt(&q)
    ));
    let hits = oracle.search(&q, 4, DistanceMetric::Cosine);
    assert_eq!((res.nrows(), hits.len()), (4, 4));
    assert_eq!(
        res.texts("content"),
        hits.iter()
            .map(|h| format!("v{}", h.entity_id.raw() - 1))
            .collect::<Vec<_>>()
    );
}

#[test]
fn create_document_creates_a_usable_document_collection() {
    let rt = rt();
    rt.run("CREATE DOCUMENT docs; INSERT INTO docs DOCUMENT VALUES ({\"title\":\"one\"})");
    assert_eq!(rt.nrows("SELECT * FROM docs"), 1);
}

#[test]
fn create_collection_kind_graph_matches_create_graph() {
    let rt = rt();
    rt.exec("CREATE COLLECTION cg KIND graph");
    assert_eq!(
        collection_model(&rt, "cg"),
        Some(reddb_server::CollectionModel::GRAPH)
    );
    rt.exec("INSERT INTO cg NODE (label, name) VALUES ('hero', 'Ada')");
    rt.one_t("SELECT label, name FROM cg", "name", "Ada");
}

#[test]
fn create_collection_unknown_kind_is_executor_not_yet_supported() {
    let msg = rt()
        .exec_err("CREATE COLLECTION c KIND mystery")
        .to_string();
    assert!(msg.contains("NOT_YET_SUPPORTED") && msg.contains("mystery"));
}

#[test]
fn create_hll_precision_is_reflected_in_hll_info() {
    let rt = rt();
    rt.exec("CREATE HLL h PRECISION 14");
    assert_eq!(rt.u0("HLL INFO h", "precision"), 14);
}

#[test]
fn aggregate_over_graph_collection_still_works() {
    let rt = rt();
    rt.tales(&[("a", "A"), ("b", "B")], &[]);
    assert!(rt.u0("SELECT COUNT(*) AS n FROM tales", "n") >= 1);
}

#[test]
fn aggregate_keyword_columns_parse_and_execute_as_columns() {
    let rt = rt();
    rt.run("CREATE TABLE tw (word TEXT, count INTEGER, tale TEXT); INSERT INTO tw (word, count, tale) VALUES ('wolf', 5, 'lrc')");
    assert_eq!(rt.i0("SELECT count FROM tw", "count"), 5);
    let agg = rt.exec("SELECT word, SUM(count) FROM tw GROUP BY word");
    assert_eq!(
        (
            agg.t(0, "word"),
            agg.num_any(0, &["SUM(count)", "sum(count)"])
        ),
        ("wolf", 5.0)
    );
    assert_eq!(rt.i0("SELECT COUNT(*) AS n FROM tw", "n"), 1);
}

#[test]
fn aggregate_function_keywords_can_all_be_user_column_names() {
    let rt = rt();
    rt.run("CREATE TABLE metrics (word TEXT, sum INTEGER, avg INTEGER, min INTEGER, max INTEGER); INSERT INTO metrics (word, sum, avg, min, max) VALUES ('wolf', 2, 4, 9, 10), ('wolf', 3, 8, 5, 12)");
    let p = rt.exec("SELECT sum, avg, min, max FROM metrics");
    assert_eq!(
        (p.i(0, "sum"), p.i(0, "avg"), p.i(0, "min"), p.i(0, "max")),
        (2, 4, 9, 10)
    );
    let a =
        rt.exec("SELECT word, SUM(sum), AVG(avg), MIN(min), MAX(max) FROM metrics GROUP BY word");
    assert_eq!(a.t(0, "word"), "wolf");
    assert_eq!(a.num_any(0, &["SUM(sum)", "sum(sum)"]), 5.0);
    assert_eq!(a.num_any(0, &["AVG(avg)", "avg(avg)"]), 6.0);
    assert_eq!(a.num_any(0, &["MIN(min)", "min(min)"]), 5.0);
    assert_eq!(a.num_any(0, &["MAX(max)", "max(max)"]), 12.0);
}

#[test]
fn graph_traverse_resolves_label_to_node_id() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    let by_label = rt.exec("GRAPH TRAVERSE 'cinderella'");
    assert!(by_label.nrows() > 0 && by_label.t(0, "label") == "cinderella");
    let id = by_label.t(0, "node_id");
    let by_id = rt.exec(&format!("GRAPH TRAVERSE '{id}'"));
    assert_eq!(
        (by_id.t(0, "node_id"), by_id.t(0, "label")),
        (id, "cinderella")
    );
}

#[test]
fn graph_neighborhood_resolves_label_to_node_id() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    let r = rt.exec("GRAPH NEIGHBORHOOD 'cinderella'");
    assert!(r.nrows() > 0);
    let id = r.t(0, "node_id");
    let by_id = rt.exec(&format!("GRAPH NEIGHBORHOOD '{id}'"));
    assert_eq!(
        (by_id.t(0, "node_id"), by_id.t(0, "label")),
        (id, "cinderella")
    );
}

#[test]
fn graph_neighborhood_edges_in_filters_edge_labels() {
    let rt = rt();
    rt.tales(
        &[("alice", "Alice"), ("bob", "Bob"), ("carol", "Carol")],
        &[("EATS", "alice", "bob"), ("KILLS", "alice", "carol")],
    );
    let ls = rt.texts(
        "GRAPH NEIGHBORHOOD 'alice' EDGES IN ('EATS') DEPTH 1",
        "label",
    );
    assert!(
        ls.iter().any(|l| l == "alice")
            && ls.iter().any(|l| l == "bob")
            && !ls.iter().any(|l| l == "carol")
    );
}

#[test]
fn graph_traverse_ambiguous_label_errors() {
    let rt = rt();
    rt.tales(&[("hero", "A"), ("hero", "B")], &[]);
    rt.err("GRAPH TRAVERSE 'hero'", "ambiguous");
}

#[test]
fn graph_neighborhood_ambiguous_label_errors() {
    let rt = rt();
    rt.tales(&[("hero", "A"), ("hero", "B")], &[]);
    rt.err("GRAPH NEIGHBORHOOD 'hero'", "ambiguous");
}

#[test]
fn graph_traverse_unknown_reference_errors() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    rt.exec_err("GRAPH TRAVERSE 'does_not_exist'");
}

#[test]
fn graph_shortest_path_resolves_labels_for_both_endpoints() {
    let rt = rt();
    rt.tales(&[("alice", "Alice"), ("bob", "Bob")], &[]);
    let r = rt.exec("GRAPH SHORTEST_PATH 'alice' TO 'bob'");
    let (src, dst) = (r.t(0, "source"), r.t(0, "target"));
    assert!(r.nrows() == 1 && src != "alice" && src.parse::<u64>().is_ok());
    let by_id = rt.exec(&format!("GRAPH SHORTEST_PATH '{src}' TO '{dst}'"));
    assert_eq!((by_id.t(0, "source"), by_id.t(0, "target")), (src, dst));
}

#[test]
fn directed_path_keeps_visible_native_edge_identity_after_a_policy_change() {
    let rt = rt();
    rt.exec("CREATE GRAPH tales");
    let (s, t) = (rt.node("LIS", "Lisbon"), rt.node("CIA", "Rome"));
    let ids = [(90, true), (10, false)].map(|(w, v)| {
        rt.u0(&format!("INSERT INTO tales EDGE (label, from, to, weight, visible) VALUES ('flight',{s},{t},{w},{v}) RETURNING *"), "rid")
    });
    let sql = r#"SELECT * FROM directed_path_edges(tales, 'dijkstra', '["LIS"]', '["CIA"]') ORDER BY step"#;
    assert_eq!(rt.u0(sql, "edge_rid"), ids[1]);
    rt.run("CREATE POLICY all_nodes ON NODES OF tales USING (true); CREATE POLICY visible_edges ON EDGES OF tales USING (properties.visible=true); ALTER TABLE tales ENABLE ROW LEVEL SECURITY");
    assert_eq!(rt.u0(sql, "edge_rid"), ids[0]);
}

#[test]
fn graph_shortest_path_no_path_is_explicit() {
    let rt = rt();
    rt.tales(&[("alice", "Alice"), ("bob", "Bob")], &[]);
    let r = rt.exec("GRAPH SHORTEST_PATH 'alice' TO 'bob'");
    assert!(
        r.nrows() == 1
            && !r.b(0, "path_found")
            && r.is_null(0, "hop_count")
            && r.is_null(0, "total_weight")
    );
}

#[test]
fn grimms_showcase_graph_commands_resolve_labels() {
    let rt = rt();
    let (h, g) = (rt.node("hansel", "Hansel"), rt.node("gretel", "Gretel"));
    rt.exec(&format!("INSERT INTO tales EDGE (label, from, to, evidence) VALUES ('HAS_TRAIT', {h}, {g}, 'siblings in the forest')"));
    assert_eq!(
        rt.u0(
            "GRAPH SHORTEST_PATH 'hansel' TO 'gretel' ALGORITHM dijkstra",
            "hop_count"
        ),
        1
    );
    assert_eq!(rt.t0("GRAPH PROPERTIES 'hansel'", "name"), "Hansel");
    assert_eq!(rt.nrows("GRAPH CENTRALITY LIMIT 2"), 2);
}

#[test]
fn edge_insert_resolves_labels_in_from_to() {
    let rt = rt();
    rt.tales(
        &[("alice", "Alice"), ("bob", "Bob")],
        &[("KNOWS", "alice", "bob")],
    );
    assert!(rt
        .texts("GRAPH TRAVERSE 'alice'", "label")
        .iter()
        .any(|l| l == "bob"));
}

#[test]
fn graph_traverse_edges_in_filters_every_hop() {
    let rt = rt();
    rt.tales(
        &[
            ("alice", "Alice"),
            ("bob", "Bob"),
            ("carol", "Carol"),
            ("dan", "Dan"),
            ("eve", "Eve"),
        ],
        &[
            ("EATS", "alice", "bob"),
            ("KILLS", "alice", "carol"),
            ("KILLS", "bob", "dan"),
            ("EATS", "bob", "eve"),
        ],
    );
    let ls = rt.texts(
        "GRAPH TRAVERSE FROM 'alice' EDGES IN ('EATS') DEPTH 2",
        "label",
    );
    assert!(["alice", "bob", "eve"]
        .iter()
        .all(|w| ls.iter().any(|l| l == w)));
    assert!(!ls.iter().any(|l| l == "carol" || l == "dan"));
}

#[test]
fn edge_insert_still_accepts_numeric_ids() {
    let rt = rt();
    rt.tales(&[("alice", "Alice"), ("bob", "Bob")], &[]);
    let aid: u64 = rt
        .t0("GRAPH TRAVERSE 'alice'", "node_id")
        .parse()
        .expect("");
    let bid: u64 = rt.t0("GRAPH TRAVERSE 'bob'", "node_id").parse().expect("");
    rt.exec(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {aid}, {bid})"
    ));
}

#[test]
fn edge_insert_mixed_label_and_id() {
    let rt = rt();
    rt.tales(&[("alice", "Alice"), ("bob", "Bob")], &[]);
    let bid: u64 = rt.t0("GRAPH TRAVERSE 'bob'", "node_id").parse().expect("");
    rt.exec(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', {bid})"
    ));
}

#[test]
fn edge_insert_ambiguous_label_errors() {
    let rt = rt();
    rt.tales(&[("hero", "A"), ("hero", "B"), ("villain", "V")], &[]);
    rt.err(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('FIGHTS', 'hero', 'villain')",
        "ambiguous",
    );
}

#[test]
fn edge_insert_unknown_label_errors() {
    let rt = rt();
    rt.tales(&[("alice", "Alice")], &[]);
    let msg = rt
        .exec_err("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', 'alice', 'nope')")
        .to_string();
    assert!(msg.contains("no graph node") && msg.contains("nope"));
}

#[test]
fn match_where_filters_nodes_by_label_property() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella"), ("prince", "Prince")], &[]);
    rt.one_t(
        "MATCH (n) WHERE n.label = 'cinderella' RETURN n.name",
        "n.name",
        "Cinderella",
    );
}

#[test]
fn match_where_gives_the_same_answer_on_every_run() {
    let rt = rt();
    rt.run(
        "SET CONFIG runtime.result_cache.enabled = false;
         INSERT INTO people NODE (label, name, age) VALUES ('p1', 'Zeca', 10);
         INSERT INTO people NODE (label, name, age) VALUES ('p2', 'Zelia', 20);
         INSERT INTO people NODE (label, name, age) VALUES ('p3', 'Ana', 30);
         INSERT INTO people NODE (label, name) VALUES ('p4', 'Bia')",
    );
    for (cond, exp) in [
        ("n.name STARTS WITH 'Ze'", &["Zeca", "Zelia"][..]),
        ("n.name STARTS WITH 'An'", &["Ana"]),
        ("n.name ENDS WITH 'ca'", &["Zeca"]),
        ("n.name CONTAINS 'el'", &["Zelia"]),
        ("n.name LIKE 'Ze%'", &["Zeca", "Zelia"]),
        ("NOT n.name STARTS WITH 'Ze'", &["Ana", "Bia"]),
        ("n.age > 15 AND n.name STARTS WITH 'Ze'", &["Zelia"]),
        ("n.name STARTS WITH 'An' OR n.age = 10", &["Ana", "Zeca"]),
        ("n.age BETWEEN 15 AND 35", &["Ana", "Zelia"]),
        ("LOWER(n.name) = 'zeca'", &["Zeca"]),
        ("NOT LOWER(n.name) = 'zeca'", &["Ana", "Bia", "Zelia"]),
        ("LENGTH(n.name) > 3", &["Zeca", "Zelia"]),
        ("n.name ILIKE 'ze%'", &["Zeca", "Zelia"]),
        ("n.name || 'x' = 'Anax'", &["Ana"]),
        ("10 = n.age", &["Zeca"]),
        ("n.age + 1 > 20", &["Ana", "Zelia"]),
        ("NOT n.age + 1 > 20", &["Zeca"]),
        ("COALESCE(n.age, 0) = 0", &["Bia"]),
        ("n.age IS DISTINCT FROM 10", &["Ana", "Bia", "Zelia"]),
    ] {
        let sql = format!("MATCH (n) WHERE {cond} RETURN n.name");
        for _ in 0..3 {
            assert_eq!(rt.stexts(&sql, "n.name"), exp);
        }
    }
}

#[test]
fn match_where_reports_a_condition_it_cannot_test() {
    let rt = rt();
    rt.run("INSERT INTO people NODE (label, name) VALUES ('p1', 'Zeca'); CREATE TABLE names (name TEXT)");
    for (cond, msg) in [
        ("n.name + 1 > 2", "operator Add not defined"),
        (
            "n.name IN (SELECT name FROM names)",
            "does not support a subquery",
        ),
        (
            "NOT n.name IN (SELECT name FROM names)",
            "does not support a subquery",
        ),
    ] {
        rt.err(&format!("MATCH (n) WHERE {cond} RETURN n.name"), msg);
    }
}

#[test]
fn match_return_property_projects_actual_values() {
    let rt = rt();
    rt.tales(&[("a", "Alice"), ("b", "Bob")], &[]);
    assert_eq!(
        rt.stexts("MATCH (n) RETURN n.name", "n.name"),
        ["Alice", "Bob"]
    );
}

#[test]
fn match_return_whole_node_surfaces_property_bag() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    rt.one_t(
        "MATCH (n) WHERE n.label = 'cinderella' RETURN n",
        "n.name",
        "Cinderella",
    );
}

#[test]
fn match_edge_expansion_honors_label_and_direction() {
    let rt = rt();
    let (a, b, c, d) = (
        rt.node("alice", "Alice"),
        rt.node("bob", "Bob"),
        rt.node("clara", "Clara"),
        rt.node("dave", "Dave"),
    );
    rt.exec(&format!("INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {a}, {b}), ('likes', {c}, {a}), ('hates', {a}, {d})"));
    assert_eq!(
        rt.stexts(
            "MATCH (a)-[:likes]->(b) WHERE a.name = 'Alice' RETURN b.name",
            "b.name"
        ),
        ["Bob"]
    );
    assert_eq!(
        rt.stexts(
            "MATCH (a)<-[:likes]-(b) WHERE a.name = 'Alice' RETURN b.name",
            "b.name"
        ),
        ["Clara"]
    );
    assert_eq!(
        rt.stexts(
            "MATCH (a)-[:likes]-(b) WHERE a.name = 'Alice' RETURN b.name",
            "b.name"
        ),
        ["Bob", "Clara"]
    );
}

#[test]
fn match_unlabeled_edge_returns_all_direct_pairs() {
    let rt = rt();
    let (a, b, c) = (
        rt.node("alice", "Alice"),
        rt.node("bob", "Bob"),
        rt.node("clara", "Clara"),
    );
    rt.exec(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {a}, {b}), ('hates', {a}, {c})"
    ));
    assert_eq!(
        rt.stexts(
            "MATCH (a)-[]->(b) WHERE a.name = 'Alice' RETURN b.name",
            "b.name"
        ),
        ["Bob", "Clara"]
    );
}

#[test]
fn match_return_edge_alias_projects_edge_properties() {
    let rt = rt();
    let (a, b) = (rt.node("alice", "Alice"), rt.node("bob", "Bob"));
    rt.exec(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {a}, {b})"
    ));
    let (sa, sb) = (a.to_string(), b.to_string());
    let p = rt.exec("MATCH (a)-[r:likes]->(b) RETURN r.label, r.source, r.target");
    assert_eq!(
        (
            p.nrows(),
            p.t(0, "r.label"),
            p.t(0, "r.source"),
            p.t(0, "r.target")
        ),
        (1, "likes", sa.as_str(), sb.as_str())
    );
    let w = rt.exec("MATCH (a)-[r:likes]->(b) RETURN r");
    assert_eq!(
        (
            w.nrows(),
            w.t(0, "r.label"),
            w.t(0, "r.from"),
            w.t(0, "r.to")
        ),
        (1, "likes", sa.as_str(), sb.as_str())
    );
}

#[test]
fn grimms_showcase_match_projects_trait_evidence() {
    let rt = rt();
    let (h, g) = (rt.node("hansel", "Hansel"), rt.node("gretel", "Gretel"));
    rt.exec(&format!("INSERT INTO tales EDGE (label, from, to, evidence) VALUES ('HAS_TRAIT', {h}, {g}, 'siblings in the forest')"));
    let r = rt.exec(
        "MATCH (a)-[r:HAS_TRAIT]->(b) WHERE a.label = 'hansel' RETURN a.name, b.name, r.evidence",
    );
    assert_eq!(
        (
            r.nrows(),
            r.t(0, "a.name"),
            r.t(0, "b.name"),
            r.t(0, "r.evidence")
        ),
        (1, "Hansel", "Gretel", "siblings in the forest")
    );
}

#[test]
fn match_limit_caps_projected_rows_after_filtering() {
    let rt = rt();
    rt.tales(
        &[("hero", "Alice"), ("hero", "Bob"), ("villain", "Clara")],
        &[],
    );
    let r = rt.exec("MATCH (n) WHERE n.label = 'hero' RETURN n.name LIMIT 1");
    assert!(r.nrows() == 1 && matches!(r.val(0, "n.name"), Value::Text(_)));
}

#[test]
fn match_limit_zero_returns_no_rows() {
    let rt = rt();
    rt.tales(&[("hero", "Alice"), ("hero", "Bob")], &[]);
    assert_eq!(rt.nrows("MATCH (n) RETURN n.name LIMIT 0"), 0);
}

#[test]
fn match_limit_caps_edge_expansion_rows() {
    let rt = rt();
    let (a, b, c) = (
        rt.node("alice", "Alice"),
        rt.node("bob", "Bob"),
        rt.node("clara", "Clara"),
    );
    rt.exec(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('likes', {a}, {b}), ('likes', {a}, {c})"
    ));
    assert_eq!(
        rt.nrows("MATCH (a)-[:likes]->(b) WHERE a.name = 'Alice' RETURN a.name, b.name LIMIT 1"),
        1
    );
}

#[test]
fn insert_node_returning_star_exposes_entity_id() {
    let r = rt().exec(
        "INSERT INTO tales NODE (label, name) VALUES ('cinderella', 'Cinderella') RETURNING *",
    );
    assert_eq!(
        (r.affected_rows, r.nrows(), r.t(0, "label"), r.t(0, "name")),
        (1, 1, "cinderella", "Cinderella")
    );
    assert!(r.u(0, "rid") > 0);
}

#[test]
fn insert_returning_star_exposes_entity_id_for_non_graph_entities() {
    let rt = rt();
    for sql in [
        "INSERT INTO users (name) VALUES ('Alice') RETURNING *",
        "INSERT INTO docs DOCUMENT VALUES ({\"title\":\"one\"}) RETURNING *",
        "INSERT INTO settings KV (key, value) VALUES ('max_retries', 5) RETURNING *",
        "INSERT INTO embeddings VECTOR (dense, content) VALUES ([1.0, 0.0], 'axis') RETURNING *",
    ] {
        let r = rt.exec(sql);
        assert!(r.affected_rows == 1 && r.nrows() == 1 && r.u(0, "rid") > 0);
    }
}

fn seed_profiles(rt: &RedDBRuntime, doc: Option<&str>) {
    rt.run("CREATE DOCUMENT profiles; CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH");
    if let Some(d) = doc {
        rt.exec(&format!("INSERT INTO profiles DOCUMENT VALUES ({d})"));
    }
}

fn seed_people_nodes(rt: &RedDBRuntime, with_ada: bool) {
    rt.run("CREATE GRAPH people; CREATE UNIQUE INDEX people_email ON people (email) USING HASH");
    if with_ada {
        rt.exec("INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Ada')");
    }
}

fn seed_network_edge(rt: &RedDBRuntime) {
    rt.run("CREATE GRAPH network; INSERT INTO network NODE (label) VALUES ('ada'), ('grace'); CREATE UNIQUE INDEX edge_external_id ON network (external_id) USING HASH; INSERT INTO network EDGE (label, from, to, external_id, note) VALUES ('knows', 'ada', 'grace', 'edge-1', 'original')");
}

#[test]
fn insert_on_conflict_do_nothing_skips_the_duplicate_row() {
    let rt = rt();
    rt.run("CREATE TABLE users (id INT PRIMARY KEY, name TEXT); INSERT INTO users (id, name) VALUES (1, 'Ada')");
    assert_eq!(
        rt.aff("INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING"),
        0
    );
    rt.one_t("SELECT name FROM users WHERE id = 1", "name", "Ada");
}

#[test]
fn insert_document_on_conflict_do_nothing_uses_a_unique_index() {
    let rt = rt();
    seed_profiles(&rt, Some(r#"{"email":"ada@example.com","name":"Ada"}"#));
    assert_eq!(rt.aff(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada@example.com","name":"Grace"}) ON CONFLICT (email) DO NOTHING"#), 0);
    rt.one_t(
        "SELECT name FROM profiles WHERE email = 'ada@example.com'",
        "name",
        "Ada",
    );
}

#[test]
fn insert_document_on_conflict_target_does_not_hide_another_unique_index() {
    let rt = rt();
    seed_profiles(&rt, None);
    rt.run(r#"CREATE UNIQUE INDEX profiles_username ON profiles (username) USING HASH; INSERT INTO profiles DOCUMENT VALUES ({"email":"ada@example.com","username":"ada"})"#);
    rt.err(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"grace@example.com","username":"ada"}) ON CONFLICT (email) DO NOTHING"#, "unique index");
    rt.one_t("SELECT email FROM profiles", "email", "ada@example.com");
}

#[test]
fn insert_document_on_conflict_do_update_uses_excluded_fields() {
    let rt = rt();
    seed_profiles(&rt, Some(r#"{"email":"ada@example.com","name":"Ada"}"#));
    assert_eq!(rt.aff(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada@example.com","name":"Grace"}) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name"#), 1);
    rt.one_t(
        "SELECT name FROM profiles WHERE email = 'ada@example.com'",
        "name",
        "Grace",
    );
}

#[test]
fn insert_document_on_conflict_do_update_returning_exposes_the_updated_document() {
    let rt = rt();
    seed_profiles(&rt, Some(r#"{"email":"ada@example.com","name":"Ada"}"#));
    let r = rt.exec(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada@example.com","name":"Grace"}) ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name"#);
    assert_eq!(
        (r.affected_rows, r.nrows(), r.t(0, "email"), r.t(0, "name")),
        (1, 1, "ada@example.com", "Grace")
    );
}

#[test]
fn document_upserts_are_stored_after_earlier_updates() {
    let visit = r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada","visits":1}) ON CONFLICT (email) DO UPDATE SET visits = visits + EXCLUDED.visits"#;
    let ignored = r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada","visits":100}) ON CONFLICT (email) DO NOTHING"#;
    let dir = tempfile::tempdir().expect("");
    let persistent = RedDBOptions::persistent(dir.path().join("upserts.rdb"));
    for opts in [RedDBOptions::in_memory(), persistent.clone()] {
        let r = RedDBRuntime::with_options(opts).expect("");
        seed_profiles(&r, None);
        for exp in 1..=4 {
            assert_eq!(r.aff(visit), 1);
            r.one_i("SELECT visits FROM profiles", "visits", exp);
        }
        assert_eq!(
            r.aff("UPDATE profiles SET visits = 10 WHERE email = 'ada'"),
            1
        );
        assert_eq!(r.aff(ignored), 0);
        let ret = r.exec(&format!("{visit} RETURNING visits"));
        assert_eq!((ret.affected_rows, ret.i(0, "visits")), (1, 11));
        r.one_i("SELECT visits FROM profiles", "visits", 11);
    }
    let r = RedDBRuntime::with_options(persistent).expect("");
    assert_eq!(r.aff(ignored), 0);
    for exp in 12..=13 {
        assert_eq!(r.aff(visit), 1);
        r.one_i("SELECT visits FROM profiles", "visits", exp);
    }
    assert_eq!(
        r.aff("UPDATE profiles SET email = 'grace' WHERE email = 'ada'"),
        1
    );
    assert_eq!(r.aff(visit), 1);
    let s = r.exec("SELECT email, visits FROM profiles ORDER BY email");
    assert_eq!(
        (
            s.nrows(),
            s.t(0, "email"),
            s.i(0, "visits"),
            s.i(1, "visits")
        ),
        (2, "ada", 1, 13)
    );
}

#[test]
fn concurrent_document_upserts_are_all_stored() {
    let rt = rt();
    seed_profiles(&rt, None);
    run_concurrent(8, |_| {
        for _ in 0..1_000 {
            match rt.execute_query(r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada","visits":1}) ON CONFLICT (email) DO UPDATE SET visits = visits + EXCLUDED.visits"#) {
                Ok(r) => return assert_eq!(r.affected_rows, 1),
                Err(e) if e.to_string().contains("serialization conflict") => std::thread::sleep(std::time::Duration::from_millis(1)),
                Err(e) => panic!("{e}"),
            }
        }
        panic!();
    });
    rt.one_i("SELECT visits FROM profiles", "visits", 8);
}

#[test]
fn insert_node_on_conflict_do_nothing_uses_a_unique_index() {
    let rt = rt();
    seed_people_nodes(&rt, true);
    assert_eq!(rt.aff("INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Grace') ON CONFLICT (email) DO NOTHING"), 0);
    rt.one_t(
        "SELECT name FROM people WHERE email = 'ada@example.com'",
        "name",
        "Ada",
    );
}

#[test]
fn insert_node_on_conflict_do_nothing_skips_duplicates_in_the_same_batch() {
    let rt = rt();
    seed_people_nodes(&rt, false);
    let r = rt.exec("INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Ada'), ('person', 'ada@example.com', 'Duplicate'), ('person', 'grace@example.com', 'Grace') ON CONFLICT (email) DO NOTHING RETURNING email, name");
    assert_eq!((r.affected_rows, r.nrows()), (2, 2));
    assert_eq!(
        (r.t(0, "email"), r.t(0, "name")),
        ("ada@example.com", "Ada")
    );
    assert_eq!(
        (r.t(1, "email"), r.t(1, "name")),
        ("grace@example.com", "Grace")
    );
}

#[test]
fn insert_node_on_conflict_do_update_uses_excluded_properties() {
    let rt = rt();
    seed_people_nodes(&rt, true);
    assert_eq!(rt.aff("INSERT INTO people NODE (label, email, name) VALUES ('person', 'ada@example.com', 'Grace') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name"), 1);
    rt.one_t(
        "SELECT name FROM people WHERE email = 'ada@example.com'",
        "name",
        "Grace",
    );
}

#[test]
fn insert_edge_on_conflict_do_nothing_uses_a_unique_index() {
    let rt = rt();
    seed_network_edge(&rt);
    assert_eq!(rt.aff("INSERT INTO network EDGE (label, from, to, external_id, note) VALUES ('knows', 'ada', 'grace', 'edge-1', 'duplicate') ON CONFLICT (external_id) DO NOTHING"), 0);
    rt.one_t(
        "SELECT note FROM network WHERE external_id = 'edge-1'",
        "note",
        "original",
    );
}

#[test]
fn insert_edge_on_conflict_do_update_uses_excluded_properties() {
    let rt = rt();
    seed_network_edge(&rt);
    assert_eq!(rt.aff("INSERT INTO network EDGE (label, from, to, external_id, note) VALUES ('knows', 'ada', 'grace', 'edge-1', 'updated') ON CONFLICT (external_id) DO UPDATE SET note = EXCLUDED.note"), 1);
    rt.one_t(
        "SELECT note FROM network WHERE external_id = 'edge-1'",
        "note",
        "updated",
    );
}

#[test]
fn insert_on_conflict_column_target_only_handles_the_selected_unique_rule() {
    let rt = rt();
    rt.run("CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE); INSERT INTO users (id, email) VALUES (1, 'ada@example.com')");
    rt.err("INSERT INTO users (id, email) VALUES (1, 'grace@example.com') ON CONFLICT (email) DO NOTHING", "primary key");
    assert_eq!(rt.aff("INSERT INTO users (id, email) VALUES (2, 'ada@example.com') ON CONFLICT (email) DO NOTHING"), 0);
}

#[test]
fn insert_on_conflict_do_update_uses_the_excluded_row() {
    let rt = rt();
    rt.run("CREATE TABLE users (email TEXT UNIQUE, name TEXT); INSERT INTO users (email, name) VALUES ('ada@example.com', 'Ada')");
    assert_eq!(rt.aff("INSERT INTO users (email, name) VALUES ('ada@example.com', 'Grace') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name"), 1);
    rt.one_t(
        "SELECT name FROM users WHERE email = 'ada@example.com'",
        "name",
        "Grace",
    );
}

#[test]
fn insert_on_conflict_do_update_combines_existing_and_excluded_values() {
    let rt = rt();
    rt.run("CREATE TABLE counters (name TEXT PRIMARY KEY, value INT); INSERT INTO counters (name, value) VALUES ('jobs', 2); INSERT INTO counters (name, value) VALUES ('jobs', 3) ON CONFLICT (name) DO UPDATE SET value = value + EXCLUDED.value");
    assert_eq!(
        rt.i0("SELECT value FROM counters WHERE name = 'jobs'", "value"),
        5
    );
}

#[test]
fn insert_on_conflict_do_update_returning_exposes_the_updated_row() {
    let rt = rt();
    rt.run("CREATE TABLE users (email TEXT UNIQUE, name TEXT); INSERT INTO users (email, name) VALUES ('ada@example.com', 'Ada')");
    let r = rt.exec("INSERT INTO users (email, name) VALUES ('ada@example.com', 'Grace') ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING email, name");
    assert_eq!(
        (r.affected_rows, r.nrows(), r.t(0, "email"), r.t(0, "name")),
        (1, 1, "ada@example.com", "Grace")
    );
}

#[test]
fn insert_on_conflict_do_nothing_skips_later_duplicates_in_the_same_batch() {
    let rt = rt();
    rt.exec("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)");
    let r = rt.exec("INSERT INTO users (id, name) VALUES (1, 'Ada'), (1, 'Grace'), (2, 'Linus') ON CONFLICT DO NOTHING RETURNING id, name");
    assert_eq!((r.affected_rows, r.nrows()), (2, 2));
    assert_eq!(
        (r.i(0, "id"), r.t(0, "name"), r.i(1, "id"), r.t(1, "name")),
        (1, "Ada", 2, "Linus")
    );
}

#[test]
fn insert_on_conflict_do_select_returns_existing_row_without_cdc() {
    let rt = rt();
    rt.exec("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT) WITH timestamps = true");
    let before = rt.cdc_current_lsn();
    let created = rt.exec("INSERT INTO accounts (id, email, name) VALUES (1, 'ada@example.com', 'Ada') ON CONFLICT (email) DO SELECT RETURNING rid, id, name, created_at");
    let after = rt.cdc_current_lsn();
    assert!(after > before);
    let sel = rt.exec("INSERT INTO accounts (id, email, name) VALUES (2, 'ada@example.com', 'Grace') ON CONFLICT (email) DO SELECT RETURNING rid, id, name, created_at");
    assert_eq!(
        (created.affected_rows, sel.affected_rows, sel.nrows()),
        (1, 1, 1)
    );
    assert_eq!(
        (sel.u(0, "rid"), sel.i(0, "id"), sel.t(0, "name")),
        (created.u(0, "rid"), 1, "Ada")
    );
    assert_eq!(sel.val(0, "created_at"), created.val(0, "created_at"));
    assert_eq!(rt.cdc_current_lsn(), after);
    rt.err("INSERT INTO accounts (id, email) VALUES (1, 'grace@example.com') ON CONFLICT (email) DO SELECT RETURNING id", "primary key");
    rt.err("INSERT INTO accounts (id, name) VALUES (2, 'Grace') ON CONFLICT (name) DO SELECT RETURNING id", "no unique");
}

#[test]
fn concurrent_insert_on_conflict_do_select_returns_one_rid() {
    let rt = rt();
    rt.exec("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)");
    let start_lsn = rt.cdc_current_lsn();
    let rows = run_concurrent(8, |w| {
        let r = rt.exec(&format!("INSERT INTO accounts (id, name) VALUES (1, 'writer-{w}') ON CONFLICT (id) DO SELECT RETURNING rid, name"));
        assert_eq!(r.affected_rows, 1);
        (r.u(0, "rid"), r.t(0, "name").to_string())
    });
    assert!(rows.iter().all(|row| row == &rows[0]));
    assert_eq!(
        (rt.nrows("SELECT id FROM accounts"), rt.cdc_current_lsn()),
        (1, start_lsn + 1)
    );
}

#[test]
fn insert_on_conflict_do_select_respects_transaction_visibility() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    let rt = rt();
    rt.exec("CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT)");
    let sql = "INSERT INTO accounts (id, name) VALUES (1, 'Ada') ON CONFLICT (id) DO SELECT RETURNING rid";
    set_current_connection_id(93_001);
    rt.exec("BEGIN");
    let inserted = rt.u0(sql, "rid");
    assert_eq!(rt.u0(sql, "rid"), inserted);
    set_current_connection_id(93_002);
    rt.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
    rt.err(sql, "serialization conflict");
    rt.run("ROLLBACK; BEGIN ISOLATION LEVEL REPEATABLE READ");
    set_current_connection_id(93_001);
    rt.exec("COMMIT");
    set_current_connection_id(93_002);
    rt.err(sql, "serialization conflict");
    rt.exec("ROLLBACK");
    set_current_connection_id(93_001);
    rt.exec("BEGIN");
    let rb = sql.replace("(1, 'Ada')", "(2, 'Ada')");
    rt.exec(&rb);
    set_current_connection_id(93_002);
    rt.err(&rb, "serialization conflict");
    set_current_connection_id(93_001);
    rt.exec("ROLLBACK");
    set_current_connection_id(93_002);
    rt.exec(&rb);
    clear_current_connection_id();
}

#[test]
fn concurrent_insert_on_conflict_do_nothing_has_one_winner() {
    let rt = rt();
    rt.exec("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)");
    let sum: u64 = run_concurrent(8, |w| {
        rt.aff(&format!(
            "INSERT INTO users (id, name) VALUES (1, 'writer-{w}') ON CONFLICT DO NOTHING"
        ))
    })
    .into_iter()
    .sum();
    assert_eq!((sum, rt.nrows("SELECT id FROM users")), (1, 1));
}

#[test]
fn concurrent_document_on_conflict_do_nothing_has_one_winner() {
    let rt = rt();
    seed_profiles(&rt, None);
    let sum: u64 = run_concurrent(8, |w| rt.aff(&format!("INSERT INTO profiles DOCUMENT VALUES ({{\"email\":\"ada@example.com\",\"writer\":{w}}}) ON CONFLICT (email) DO NOTHING"))).into_iter().sum();
    assert_eq!((sum, rt.nrows("SELECT email FROM profiles")), (1, 1));
}

#[test]
fn insert_on_conflict_retries_when_the_conflicting_key_is_uncommitted() {
    assert_uncommitted_conflict_retries(
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)",
        91_001,
        91_002,
        "INSERT INTO users (id, name) VALUES (1, 'Ada') ON CONFLICT DO NOTHING",
        "INSERT INTO users (id, name) VALUES (1, 'Grace') ON CONFLICT DO NOTHING",
    );
}

#[test]
fn document_on_conflict_retries_when_the_conflicting_key_is_uncommitted() {
    let sql = r#"INSERT INTO profiles DOCUMENT VALUES ({"email":"ada@example.com"}) ON CONFLICT (email) DO NOTHING"#;
    assert_uncommitted_conflict_retries(
        "CREATE DOCUMENT profiles; CREATE UNIQUE INDEX profiles_email ON profiles (email) USING HASH",
        92_001,
        92_002,
        sql,
        sql,
    );
}

#[test]
fn insert_on_conflict_rejects_timeseries_and_multi_row_update_shapes() {
    let rt = rt();
    rt.exec("CREATE TIMESERIES metrics");
    rt.err("INSERT INTO metrics (metric, value, timestamp) VALUES ('cpu', 1.0, 1) ON CONFLICT DO NOTHING", "not supported for time-series");
    rt.exec("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)");
    rt.err("INSERT INTO users (id, name) VALUES (1, 'Ada'), (2, 'Grace') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name", "multi-row ON CONFLICT DO UPDATE");
    assert_eq!(rt.nrows("SELECT id FROM users"), 0);
}

#[test]
fn insert_edge_returning_star_exposes_entity_id() {
    let rt = rt();
    let (a, b) = (rt.node("a", "A"), rt.node("b", "B"));
    let r = rt.exec(&format!(
        "INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a}, {b}) RETURNING *"
    ));
    assert_eq!(
        (r.affected_rows, r.nrows(), r.t(0, "label")),
        (1, 1, "KNOWS")
    );
    assert!(r.u(0, "rid") > 0);
}

#[test]
fn insert_multi_row_node_returning_star_emits_one_row_per_insert() {
    let r =
        rt().exec("INSERT INTO tales NODE (label, name) VALUES ('a', 'A'), ('b', 'B') RETURNING *");
    assert_eq!((r.affected_rows, r.nrows()), (2, 2));
    let (a, b) = (r.u(0, "rid"), r.u(1, "rid"));
    assert!(a > 0 && b > 0 && a != b);
}

#[test]
fn insert_multi_row_edge_returning_star_emits_one_row_per_insert() {
    let rt = rt();
    let (a, b, c) = (rt.node("a", "A"), rt.node("b", "B"), rt.node("c", "C"));
    let r = rt.exec(&format!("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a}, {b}), ('KNOWS', {b}, {c}) RETURNING *"));
    assert_eq!(
        (r.affected_rows, r.nrows(), r.t(0, "label"), r.t(1, "label")),
        (2, 2, "KNOWS", "KNOWS")
    );
    let (ia, ib) = (r.u(0, "rid"), r.u(1, "rid"));
    assert!(ia > 0 && ib > 0 && ia != ib);
}

#[test]
fn insert_multi_row_node_failure_is_atomic() {
    let rt = rt();
    rt.err("INSERT INTO tales NODE (label, name, _ttl_ms) VALUES ('a', 'A', 60000), ('b', 'B', -1) RETURNING *", "_ttl_ms");
    assert_eq!(rt.nrows("SELECT * FROM tales"), 0);
}

#[test]
fn insert_multi_row_edge_failure_is_atomic() {
    let rt = rt();
    let (a, b) = (rt.node("a", "A"), rt.node("b", "B"));
    rt.err(&format!("INSERT INTO tales EDGE (label, from, to) VALUES ('KNOWS', {a}, {b}), ('TREE_CHILD', {b}, {a}) RETURNING *"), "TREE_CHILD");
    assert!(!rt
        .texts("SELECT * FROM tales", "red_entity_type")
        .iter()
        .any(|t| t == "graph_edge"));
}

#[test]
fn first_user_entity_id_is_the_reserved_floor() {
    assert_eq!(rt().node("cinderella", "Cinderella"), 1024);
}

#[test]
fn first_file_backed_user_entity_id_is_the_reserved_floor() {
    let (_dir, path) = temp_db(
        "reddb-test-first-user-entity-id-",
        "first-user-entity-id.rdb",
    );
    let rt = persistent_rt(&path);
    let id = rt.node("cinderella", "Cinderella");
    drop(rt);
    assert_eq!(id, 1024);
}

#[test]
fn graph_properties_no_arg_returns_graph_wide_stats() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    let r = rt.exec("GRAPH PROPERTIES");
    assert!(r.nrows() == 1 && r.result.records[0].get("node_count").is_some());
}

#[test]
fn graph_properties_by_label_returns_property_bag() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    let r = rt.exec("GRAPH PROPERTIES 'cinderella'");
    assert_eq!(
        (r.nrows(), r.t(0, "label"), r.t(0, "name")),
        (1, "cinderella", "Cinderella")
    );
}

#[test]
fn graph_properties_by_numeric_id_returns_property_bag() {
    let rt = rt();
    let id = rt.node("cinderella", "Cinderella");
    rt.one_t(
        &format!("GRAPH PROPERTIES '{id}'"),
        "node_id",
        &id.to_string(),
    );
}

#[test]
fn graph_properties_missing_label_errors() {
    let rt = rt();
    rt.tales(&[("cinderella", "Cinderella")], &[]);
    let msg = rt.exec_err("GRAPH PROPERTIES 'does_not_exist'").to_string();
    assert!(msg.contains("does_not_exist") || msg.to_lowercase().contains("not found"));
}

#[test]
fn graph_properties_ambiguous_label_errors() {
    let rt = rt();
    rt.tales(&[("hero", "A"), ("hero", "B")], &[]);
    rt.err("GRAPH PROPERTIES 'hero'", "ambiguous");
}

fn seed_centrality(rt: &RedDBRuntime, n: usize) {
    for i in 0..n {
        rt.exec(&format!(
            "INSERT INTO net NODE (label, name) VALUES ('n{i}', 'Node {i}')"
        ));
    }
    for i in 1..n {
        rt.exec(&format!(
            "INSERT INTO net EDGE (label, from, to) VALUES ('e', 'n0', 'n{i}')"
        ));
    }
}

#[test]
fn graph_centrality_limit_caps_returned_rows() {
    let rt = rt();
    seed_centrality(&rt, 6);
    assert_eq!(rt.nrows("GRAPH CENTRALITY LIMIT 3"), 3);
}

#[test]
fn graph_centrality_limit_zero_returns_no_rows() {
    let rt = rt();
    seed_centrality(&rt, 4);
    assert_eq!(rt.nrows("GRAPH CENTRALITY LIMIT 0"), 0);
}

#[test]
fn graph_centrality_without_limit_uses_implicit_top_100() {
    let rt = rt();
    seed_centrality(&rt, 4);
    let len = rt.nrows("GRAPH CENTRALITY");
    assert!(len > 0 && len <= 100);
}

#[test]
fn graph_centrality_limit_combined_with_algorithm() {
    let rt = rt();
    seed_centrality(&rt, 8);
    assert_eq!(rt.nrows("GRAPH CENTRALITY ALGORITHM pagerank LIMIT 2"), 2);
}

fn seed_components(rt: &RedDBRuntime) {
    for l in ["a1", "a2", "a3", "b1", "b2", "c1"] {
        rt.exec(&format!(
            "INSERT INTO components_net NODE (label, name) VALUES ('{l}', '{l}')"
        ));
    }
    for (f, t) in [("a1", "a2"), ("a2", "a3"), ("b1", "b2")] {
        rt.exec(&format!(
            "INSERT INTO components_net EDGE (label, from, to) VALUES ('link', '{f}', '{t}')"
        ));
    }
}

#[test]
fn graph_components_limit_caps_returned_rows() {
    let rt = rt();
    seed_components(&rt);
    assert_eq!(rt.nrows("GRAPH COMPONENTS MODE weak LIMIT 2"), 2);
}

#[test]
fn graph_components_order_by_size_asc_then_limit() {
    let rt = rt();
    seed_components(&rt);
    let r = rt.exec("GRAPH COMPONENTS MODE weak ORDER BY component_size ASC LIMIT 2");
    assert_eq!((r.nrows(), r.i(0, "size"), r.i(1, "size")), (2, 1, 2));
}

#[test]
fn graph_community_order_by_size_desc_limit_executes() {
    let rt = rt();
    seed_components(&rt);
    assert!(rt.nrows("GRAPH COMMUNITY ALGORITHM louvain ORDER BY size DESC LIMIT 1") <= 1);
}

#[test]
fn graph_community_return_assignments_emits_per_node_rows() {
    let rt = rt();
    seed_components(&rt);
    let r = rt.exec("GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS");
    assert_eq!(r.result.columns, vec!["node_id", "community_id"]);
    assert!(r.nrows() > 0);
    let mut ids: Vec<_> = (0..r.nrows())
        .map(|i| {
            let (nid, cid) = (r.t(i, "node_id"), r.t(i, "community_id"));
            assert!(!nid.is_empty() && cid.starts_with("community:"));
            nid.to_string()
        })
        .collect();
    let total = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), total);
}

#[test]
fn graph_community_return_assignments_limit_caps_rows() {
    let rt = rt();
    seed_components(&rt);
    assert!(rt.nrows("GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS LIMIT 2") <= 2);
}

#[test]
fn graph_shortest_path_limit_zero_returns_no_rows() {
    let rt = rt();
    rt.run("INSERT INTO path_net NODE (label, name) VALUES ('alice', 'Alice'); INSERT INTO path_net NODE (label, name) VALUES ('bob', 'Bob')");
    assert_eq!(rt.nrows("GRAPH SHORTEST_PATH 'alice' TO 'bob' LIMIT 0"), 0);
}

#[test]
fn conditions_on_added_columns_work_for_every_kind_of_data() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("added-columns.rdb");
    let rt = persistent_rt(&path);
    rt.run(
        "CREATE GRAPH nodes; CREATE GRAPH edges; CREATE TIMESERIES series RETENTION 90 d;
         CREATE DOCUMENT docs; CREATE TABLE records (id INT, mark TEXT);
         CREATE VECTOR content_vectors DIM 2 METRIC cosine;
         ALTER TABLE content_vectors ADD COLUMN content TEXT;
         INSERT INTO content_vectors VECTOR (dense, content) VALUES ([1.0, 0.0], 'a');
         INSERT INTO content_vectors VECTOR (dense, content) VALUES ([0.0, 1.0], 'b')",
    );
    for name in ["nodes", "edges", "series", "docs", "records"] {
        rt.run(&format!(
            "ALTER TABLE {name} ADD COLUMN town TEXT; ALTER TABLE {name} ADD COLUMN city TEXT"
        ));
    }
    let ends = ["n1", "n2"].map(|l| {
        rt.u0(
            &format!("INSERT INTO edges NODE (label) VALUES ('{l}') RETURNING *"),
            "rid",
        )
    });
    drop(rt);
    let rt = persistent_rt(&path);
    let marks = |name: &str, cond: &str| {
        let r = rt.exec(&format!("SELECT mark FROM {name} WHERE {cond}"));
        let mut v: Vec<_> = r
            .result
            .records
            .iter()
            .filter_map(|rec| match rec.get("mark") {
                Some(Value::Text(m)) => Some(m.to_string()),
                _ => None,
            })
            .collect();
        v.sort();
        v
    };
    let edge = format!("'e', {}, {}, ", ends[0], ends[1]);
    for (name, cols, vals, upd) in [
        ("nodes", "NODE (label, ", "'n', ", Some("nodes NODES")),
        (
            "edges",
            "EDGE (label, from, to, ",
            edge.as_str(),
            Some("edges EDGES"),
        ),
        ("series", "(metric, value, ", "'m', 1.0, ", None),
        ("docs", "DOCUMENT", "", Some("docs")),
        ("records", "(id, ", "1, ", Some("records")),
    ] {
        let insert = || {
            for (m, p) in [("a", Some("Rio")), ("b", None), ("c", Some("SP"))] {
                rt.exec(&match (name, p) {
                    ("docs", Some(p)) => format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"mark": "{m}", "town": "{p}", "city": "{p}"}})"#),
                    ("docs", None) => format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"mark": "{m}"}})"#),
                    (_, Some(p)) => format!("INSERT INTO {name} {cols}mark, town, city) VALUES ({vals}'{m}', '{p}', '{p}')"),
                    (_, None) => format!("INSERT INTO {name} {cols}mark) VALUES ({vals}'{m}')"),
                });
            }
        };
        let fill = || {
            rt.exec(&format!("DELETE FROM {name} WHERE mark IS NOT NULL"));
            insert();
        };
        insert();
        for col in ["town", "city"] {
            for (cond, exp) in [
                (format!("{col} = 'Rio'"), &["a"][..]),
                (format!("{col} <> 'Rio'"), &["c"][..]),
                (format!("{col} IS NULL"), &["b"][..]),
                (
                    format!("NOT ({col} = 'Rio') AND {col} IS NOT NULL"),
                    &["c"][..],
                ),
            ] {
                assert_eq!(marks(name, &cond), exp);
                let Some(upd) = upd else { continue };
                let others: Vec<_> = ["a", "b", "c"]
                    .into_iter()
                    .filter(|m| !exp.contains(m))
                    .collect();
                rt.exec(&format!("UPDATE {upd} SET mark = 'hit' WHERE {cond}"));
                assert_eq!(marks(name, "mark <> 'hit'"), others);
                fill();
                rt.exec(&format!(
                    "DELETE FROM {name} WHERE {cond} AND mark IS NOT NULL"
                ));
                assert_eq!(marks(name, "mark IS NOT NULL"), others);
                fill();
            }
        }
    }
    assert_eq!(
        rt.nrows("SELECT content FROM content_vectors WHERE content = 'a'"),
        1
    );
    assert_eq!(rt.aff("DELETE FROM content_vectors WHERE content = 'a'"), 1);
    rt.one_t(
        "SELECT content FROM content_vectors WHERE content IS NOT NULL",
        "content",
        "b",
    );
}

#[test]
fn columns_named_like_a_position_are_read_by_their_name() {
    let rt = rt();
    let marks = |name: &str, cond: &str| {
        rt.stexts(&format!("SELECT mark FROM {name} WHERE {cond}"), "mark")
    };
    rt.run("CREATE TABLE single_rows (mark TEXT, other TEXT, c1 TEXT); CREATE TABLE many_rows (mark TEXT, other TEXT, c1 TEXT); CREATE GRAPH graph_rows; CREATE DOCUMENT document_rows");
    let fill = |name: &str| {
        rt.exec(&format!("DELETE FROM {name} WHERE mark IS NOT NULL"));
        let ins: &[&str] = match name {
            "single_rows" => &[
                "(mark, other, c1) VALUES ('a', 'x', 'Rio')",
                "(mark, other) VALUES ('b', 'x')",
                "(mark, other, c1) VALUES ('c', 'x', 'SP')",
            ],
            "many_rows" => &[
                "(mark, other, c1) VALUES ('a', 'x', 'Rio'), ('b', 'x', NULL), ('c', 'x', 'SP')",
            ],
            "graph_rows" => &[
                "NODE (label, mark, other, c1) VALUES ('n', 'a', 'x', 'Rio')",
                "NODE (label, mark, other) VALUES ('n', 'b', 'x')",
                "NODE (label, mark, other, c1) VALUES ('n', 'c', 'x', 'SP')",
            ],
            _ => &[
                r#"DOCUMENT VALUES ({"mark": "a", "other": "x", "c1": "Rio"})"#,
                r#"DOCUMENT VALUES ({"mark": "b", "other": "x"})"#,
                r#"DOCUMENT VALUES ({"mark": "c", "other": "x", "c1": "SP"})"#,
            ],
        };
        for i in ins {
            rt.exec(&format!("INSERT INTO {name} {i}"));
        }
    };
    for (name, upd) in [
        ("single_rows", "single_rows"),
        ("many_rows", "many_rows"),
        ("graph_rows", "graph_rows NODES"),
        ("document_rows", "document_rows"),
    ] {
        fill(name);
        for (cond, exp) in [
            ("c1 = 'Rio'", &["a"][..]),
            ("c1 = 'x'", &[][..]),
            ("c1 IN ('Rio', 'SP')", &["a", "c"][..]),
            ("c1 > 'S'", &["c"][..]),
            ("c1 IS NULL", &["b"][..]),
            ("c1 IS NOT NULL", &["a", "c"][..]),
        ] {
            assert_eq!(marks(name, cond), exp);
            assert_eq!(rt.cnt(name, cond), exp.len() as u64);
            let others: Vec<_> = ["a", "b", "c"]
                .into_iter()
                .filter(|m| !exp.contains(m))
                .collect();
            rt.exec(&format!("UPDATE {upd} SET other = 'hit' WHERE {cond}"));
            assert_eq!(marks(name, "other = 'x'"), others);
            fill(name);
            rt.exec(&format!("DELETE FROM {name} WHERE {cond}"));
            assert_eq!(marks(name, "mark IS NOT NULL"), others);
            fill(name);
        }
    }
    for name in ["single_rows", "many_rows"] {
        let r = rt.exec(&format!(
            "SELECT COUNT(c1) AS n, MAX(c1) AS highest FROM {name}"
        ));
        assert_eq!((r.u(0, "n"), r.t(0, "highest")), (2, "SP"));
        assert_eq!(
            rt.nrows(&format!("SELECT c1, COUNT(*) AS n FROM {name} GROUP BY c1")),
            3
        );
        assert_eq!(
            rt.t0(
                &format!("SELECT mark FROM {name} WHERE c1 IS NOT NULL ORDER BY c1 DESC LIMIT 1"),
                "mark"
            ),
            "c"
        );
    }
}

#[test]
fn h3_index_encodes_paris_to_known_cell() {
    assert_eq!(
        rt().u0("SELECT h3_index(48.8566, 2.3522, 9) AS cell", "cell"),
        617_550_903_642_685_439
    );
}

#[test]
fn h3_to_latlng_round_trips_the_cell_center() {
    let r = rt().exec("SELECT h3_to_latlng(h3_index(48.8566, 2.3522, 9)) AS center");
    let Value::Array(e) = r.val(0, "center") else {
        panic!()
    };
    let (Value::Float(lat), Value::Float(lon)) = (&e[0], &e[1]) else {
        panic!("{e:?}")
    };
    assert!(e.len() == 2 && (lat - 48.8566).abs() < 0.05 && (lon - 2.3522).abs() < 0.05);
}

#[test]
fn h3_ring_k1_returns_self_plus_six_neighbors() {
    let r = rt().exec("SELECT h3_ring(h3_index(48.8566, 2.3522, 9), 1) AS ring");
    let Value::Array(c) = r.val(0, "ring") else {
        panic!()
    };
    assert!(
        c.len() == 7
            && c.contains(&Value::UnsignedInteger(617_550_903_642_685_439))
            && c.iter().all(|v| matches!(v, Value::UnsignedInteger(_)))
    );
}

#[test]
fn a_write_that_compares_with_null_changes_nothing() {
    let rt = rt();
    rt.run("CREATE TABLE stock (id INT PRIMARY KEY, n INT); INSERT INTO stock (id, n) VALUES (1, 10), (2, 20), (3, NULL)");
    let rows = || {
        let r = rt.exec("SELECT id, n FROM stock ORDER BY id");
        (0..r.nrows())
            .map(|i| (r.i(i, "id"), (!r.is_null(i, "n")).then(|| r.i(i, "n"))))
            .collect::<Vec<_>>()
    };
    let before = rows();
    for sql in [
        "DELETE FROM stock WHERE n <> $1",
        "DELETE FROM stock WHERE NOT (n = $1)",
        "UPDATE stock SET n = 0 WHERE NOT (n > $1)",
        "UPDATE stock SET n = 0 WHERE NOT (n IN (10, $1))",
        "INSERT INTO stock (id, n) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE stock.n <> $1",
    ] {
        rt.err_p(sql, &[Value::Null], "use IS NULL or IS NOT NULL");
        assert_eq!(rows(), before);
    }
    rt.err(
        "DELETE FROM stock WHERE n <> NULL",
        "use IS NULL or IS NOT NULL",
    );
    for sql in [
        "DELETE FROM stock WHERE n > $1",
        "DELETE FROM stock WHERE n NOT IN (10, $1)",
    ] {
        assert_eq!(rt.exec_params(sql, &[Value::Null]).affected_rows, 0);
        assert_eq!(rows(), before);
    }
    assert!(
        rt.exec_params("DELETE FROM stock WHERE n <> $1", &[Value::Integer(10)])
            .affected_rows
            >= 1
    );
    assert!(rows()[0] == (1, Some(10)) && rows().iter().all(|(id, _)| *id != 2));
}

#[test]
fn a_column_compares_by_the_meaning_of_its_type() {
    let types = [
        ("DECIMAL", "-100.5|-9|50|100|2000.5", "50|50.0|'50'|'50.00'"),
        ("NUMERIC(10, 2)", "-100.5|-9|0.1|100|2000.5", "0.1|'0.10'"),
        ("DECIMAL_TEXT", "'-100.5'|'-9'|'50.0'|'100'|'1000000000000000000000.5'", "50|'50'|'50.00'"),
        ("MONEY", "'USD -100.5'|'USD 9'|'USD 50'|'USD 100'|'USD 2000.5'", "'USD 50'|'50.00 USD'"),
        ("INT", "-100|-9|50|100|2000", "50|'50'|'50.0'"),
        ("FLOAT", "-100.5|-9.5|50.5|100.5|2000.5", "50.5|'50.5'"),
        ("DATE", "'1969-12-20'|'1999-12-31'|'2025-06-01'|'2025-06-02'|'2031-01-01'", "'2025-06-01'|'2025-06-01T00:00:00Z'"),
        ("TIMESTAMP", "'1969-12-20 10:00:00'|'1999-12-31 10:00:00'|'2025-06-01 00:00:00'|'2025-06-02 00:00:01'|'2031-01-01 00:00:00'", "'2025-06-01'|'2025-06-01 00:00:00'|'2025-06-01T02:00:00+02:00'|1748736000"),
        ("TIMESTAMPTZ", "'1969-12-20 10:00:00'|'1999-12-31 10:00:00'|'2025-06-01 00:00:00'|'2025-06-01 00:00:00.001'|'2031-01-01 00:00:00'", "'2025-06-01'|'2025-06-01T00:00:00.000Z'|1748736000000|1748736000"),
    ];
    let conds = |m: &str, v: &[&str]| -> Vec<(String, Vec<i64>)> {
        let (first, fourth, list) = (v[0], v[3], vec![m; 10].join(", "));
        vec![
            (format!("v < {m}"), vec![0, 1]),
            (format!("v <= {m}"), vec![0, 1, 2]),
            (format!("v > {m}"), vec![3, 4]),
            (format!("v >= {m}"), vec![2, 3, 4]),
            (format!("v = {m}"), vec![2]),
            (format!("v <> {m}"), vec![0, 1, 3, 4]),
            (format!("{m} < v"), vec![3, 4]),
            (format!("NOT (v >= {m})"), vec![0, 1]),
            (format!("v BETWEEN {m} AND {fourth}"), vec![2, 3]),
            (format!("v IN ({m}, {first})"), vec![0, 2]),
            (format!("v NOT IN ({m}, {first})"), vec![1, 3, 4]),
            (format!("v IN ({list})"), vec![2]),
        ]
    };
    let fill = |r: &RedDBRuntime, t: &str, vals: &[&str]| {
        let rows = vals
            .iter()
            .enumerate()
            .map(|(i, v)| format!("({i}, {v}, 0)"))
            .collect::<Vec<_>>()
            .join(", ");
        r.exec(&format!("INSERT INTO {t} (id, v, hit) VALUES {rows}"));
    };
    let rt = rt();
    for (pos, (kind, v_str, s_str)) in types.iter().enumerate() {
        let (vals, specs): (Vec<&str>, Vec<&str>) =
            (v_str.split('|').collect(), s_str.split('|').collect());
        let t = format!("t{pos}");
        rt.exec(&format!(
            "CREATE TABLE {t} (id INT PRIMARY KEY, v {kind}, hit INT)"
        ));
        fill(&rt, &t, &vals);
        for (c, exp) in specs.iter().flat_map(|s| conds(s, &vals)) {
            assert_eq!(rt.cnt(&t, &c), exp.len() as u64);
            rt.crud(&t, &c, &[], &exp, &[0, 1, 2, 3, 4], || fill(&rt, &t, &vals));
        }
        assert_eq!(
            rt.ids(&format!("SELECT id FROM {t} ORDER BY v DESC")),
            [4, 3, 2, 1, 0]
        );
        assert_eq!(
            rt.ids(&format!("SELECT id FROM {t} ORDER BY v LIMIT 2")),
            [0, 1]
        );
        assert_eq!(
            rt.ids(&format!(
                "SELECT id FROM {t} WHERE v = (SELECT MIN(v) FROM {t})"
            )),
            [0]
        );
        assert_eq!(
            rt.ids(&format!(
                "SELECT id FROM {t} WHERE v = (SELECT MAX(v) FROM {t})"
            )),
            [4]
        );
        rt.exec(&format!("UPDATE {t} SET hit = 2 ORDER BY v DESC LIMIT 1"));
        assert_eq!(rt.ids(&format!("SELECT id FROM {t} WHERE hit = 2")), [4]);
        let mid = specs[0];
        for (id, v) in vals.iter().enumerate() {
            rt.exec(&format!("INSERT INTO {t} (id, v, hit) VALUES ({id}, {v}, 0) ON CONFLICT (id) DO UPDATE SET hit = 3 WHERE {t}.v < {mid}"));
        }
        assert_eq!(rt.sel(&t, "hit = 3"), [0, 1]);
        let text = Value::text(mid.trim_matches('\''));
        assert_eq!(rt.sel_p(&t, "v < $1", std::slice::from_ref(&text)), [0, 1]);
        assert_eq!(
            rt.sel_p(&t, "NOT (v < $1)", std::slice::from_ref(&text)),
            [2, 3, 4]
        );
        assert_eq!(
            rt.exec_params(&format!("DELETE FROM {t} WHERE v > $1"), &[text])
                .affected_rows,
            2
        );
    }
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("types.rdb");
    let mut rt = persistent_rt(&path);
    for (pos, (kind, v_str, _)) in types.iter().enumerate() {
        let t = format!("t{pos}");
        rt.exec(&format!("CREATE TABLE {t} (id INT, v {kind}, hit INT)"));
        for (id, v) in v_str.split('|').enumerate() {
            rt.exec(&format!(
                "INSERT INTO {t} (id, v, hit) VALUES ({id}, {v}, 0)"
            ));
        }
        rt.exec(&format!("INSERT INTO {t} (id) VALUES (9)"));
        if !kind.starts_with("DECIMAL_TEXT") && !kind.starts_with("MONEY") {
            rt.exec(&format!("CREATE INDEX i{pos} ON {t} (v)"));
        }
    }
    for reopen in [false, true] {
        if reopen {
            rt.checkpoint().expect("");
            drop(rt);
            rt = persistent_rt(&path);
        }
        for (pos, (_, v_str, s_str)) in types.iter().enumerate() {
            let vals: Vec<&str> = v_str.split('|').collect();
            let t = format!("t{pos}");
            for text in s_str.split('|') {
                for (c, exp) in conds(text, &vals) {
                    assert_eq!(rt.sel(&t, &format!("v IS NOT NULL AND {c}")), exp);
                    if !c.contains("NOT") && !c.contains("<>") {
                        assert_eq!(rt.sel(&t, &c), exp);
                    }
                }
            }
        }
    }
}

#[test]
fn writes_find_the_same_rows_with_every_index() {
    let types = [
        ("INT", "-100|7|50|1000", "-100;'-100'|7;7.0;'7';'7.0'|50;'50'|1000"),
        ("BIGINT", "-100|7|50|9007199254740993", "-100;'-100'|7;7.0;'7'|50|9007199254740993;'9007199254740993'"),
        ("FLOAT", "-9.5|7|50.25|1000", "-9.5;'-9.5'|7;7.0;'7'|50.25|1000;'1000'"),
        ("DECIMAL", "-9.5|7|50.25|1000", "-9.5;'-9.5'|7;7.00;'7.00'|50.25|1000;'1000'"),
        ("DATE", "'1960-01-01'|'1985-01-01'|'2000-01-01'|'2025-06-01'", "'1960-01-01'|'1985-01-01';'1985-01-01T00:00:00Z'|'2000-01-01'|'2025-06-01';1748736000;20240"),
        ("TIMESTAMP", "'1960-01-01 00:00:00'|'1985-01-01 00:00:00'|'2000-01-01 00:00:00'|'2025-06-01 00:00:00'", "'1960-01-01';-315619200|'1985-01-01';473385600|'2000-01-01';946684800|'2025-06-01';1748736000;'1748736000'"),
        ("TIMESTAMPTZ", "'1960-01-01T00:00:00Z'|'1985-01-01T00:00:00Z'|'2000-01-01T00:00:00Z'|'2025-06-01T00:00:00Z'", "'1960-01-01';-315619200000;-315619200|'1985-01-01';473385600000;473385600|'2000-01-01';946684800000|'2025-06-01';1748736000000;1748736000"),
        ("TIMESTAMP_MS", "9000|999999999000|1748736000000|10000000000000", "9000|999999999000|1748736000000;'1748736000000'|10000000000000"),
        ("MONEY", "'USD 9'|'USD 10'|'USD 50'|'USD 100'", "'USD 9'|'USD 10';'USD 10.00'|'50.00 USD'|'USD 100'"),
        ("UUID", "'00000001-0000-4000-8000-000000000000'|'00000002-0000-4000-8000-000000000000'|'00000003-0000-4000-8000-000000000000'|'00000004-0000-4000-8000-00000000000a'", "'00000001-0000-4000-8000-000000000000'|'00000002-0000-4000-8000-000000000000'|'00000003-0000-4000-8000-000000000000'|'00000004-0000-4000-8000-00000000000A'"),
        ("ENUM('new', 'paid', 'sent', 'lost')", "'new'|'paid'|'sent'|'lost'", "'new'|'paid';'PAID'|'sent'|'lost'"),
        ("COLOR", "'#000001'|'#0000ff'|'#00ff00'|'#ff0000'", "'#000001'|'#0000ff';'#0000FF'|'#00ff00'|'#ff0000'"),
        ("EMAIL", "'a@x.com'|'b@x.com'|'c@x.com'|'d@x.com'", "'a@x.com'|'b@x.com';'B@x.com'|'c@x.com'|'d@x.com'"),
    ];
    let rt = rt();
    let param = |lit: &str| match lit.strip_prefix('\'') {
        Some(t) => Value::text(t.trim_end_matches('\'')),
        None => lit
            .parse()
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::Float(lit.parse().expect(""))),
    };
    for (pos, (kind, v_str, s_str)) in types.iter().enumerate() {
        let vals: Vec<&str> = v_str.split('|').collect();
        for (method, index) in ["", "USING BTREE", "USING HASH", "UNIQUE"]
            .into_iter()
            .enumerate()
        {
            let t = format!("w{pos}_{method}");
            rt.exec(&format!(
                "CREATE TABLE {t} (id INT, v {kind}, kind INT, hit INT)"
            ));
            match index {
                "" => {}
                "UNIQUE" => drop(rt.exec(&format!("CREATE UNIQUE INDEX i_{t} ON {t} (v)"))),
                m => drop(rt.exec(&format!("CREATE INDEX i_{t} ON {t} (v) {m}"))),
            }
            rt.exec(&format!("CREATE INDEX k_{t} ON {t} (kind) USING HASH"));
            let insert = |id: usize| {
                drop(rt.exec(&format!(
                    "INSERT INTO {t} (id, v, kind, hit) VALUES ({id}, {}, 1, 0)",
                    vals[id]
                )))
            };
            (0..4).for_each(insert);
            let mut step = 0;
            for (id, lit) in s_str
                .split('|')
                .enumerate()
                .flat_map(|(id, g)| g.split(';').map(move |l| (id, l)))
            {
                let (this, below, above) = (
                    vec![id as i64],
                    (0..id as i64).collect::<Vec<_>>(),
                    (id as i64 + 1..4).collect::<Vec<_>>(),
                );
                let others: Vec<i64> = (0..4).filter(|o| *o != id as i64).collect();
                for (cond, exp) in [
                    ("v = $1", &this),
                    ("v IN ($1)", &this),
                    ("v = $1 AND kind = 1", &this),
                    ("v < $1", &below),
                    ("kind = 1 AND v > $1", &above),
                    ("v BETWEEN $1 AND $1", &this),
                    ("v <> $1", &others),
                    ("v NOT IN ($1)", &others),
                    ("NOT (v = $1)", &others),
                ] {
                    let plain = cond.replace("$1", lit);
                    assert_eq!(&rt.sel(&t, &plain), exp);
                    assert_eq!(&rt.sel_p(&t, cond, &[param(lit)]), exp);
                    assert_eq!(rt.cnt(&t, &plain), exp.len() as u64);
                    step += 1;
                    rt.exec(&format!("UPDATE {t} SET hit = {step} WHERE {plain}"));
                    assert_eq!(&rt.sel(&t, &format!("hit = {step}")), exp);
                    let left: Vec<i64> = (0..4).filter(|i| !exp.contains(i)).collect();
                    for as_p in [false, true] {
                        if as_p {
                            rt.exec_params(&format!("DELETE FROM {t} WHERE {cond}"), &[param(lit)]);
                        } else {
                            rt.exec(&format!("DELETE FROM {t} WHERE {plain}"));
                        }
                        assert_eq!(rt.ids(&format!("SELECT id FROM {t} ORDER BY id")), left);
                        exp.iter().for_each(|i| insert(*i as usize));
                    }
                }
            }
        }
    }
}

#[test]
fn an_index_on_two_columns_answers_only_for_its_own_types() {
    let rt = rt();
    rt.run("CREATE TABLE visits (id INT, shop TEXT, day DATE); CREATE INDEX visits_shop_day ON visits (shop, day); INSERT INTO visits (id, shop, day) VALUES (1, 'a', '1985-01-01'), (2, 'a', '2025-06-01'), (3, 'a', '2025-06-02'), (4, 'b', '2025-06-01')");
    for (c, exp) in [
        ("shop = 'a' AND day < '2025-06-01T12:00:00Z'", &[1, 2][..]),
        ("day >= '2025-06-01T12:00:00Z' AND shop = 'a'", &[3]),
        ("shop = 'a' AND day <= '2025-06-01'", &[1, 2]),
        (
            "shop = 'a' AND day BETWEEN '2025-06-01' AND '2025-06-01T12:00:00Z'",
            &[2],
        ),
    ] {
        assert_eq!(rt.sel("visits", c), exp);
    }
}

#[test]
fn a_list_of_parameters_keeps_the_rows_that_it_names() {
    let types = [
        ("INT", "7|50|700"), ("BIGINT", "7|9007199254740993|9007199254740992"),
        ("FLOAT", "7|50.25|700"), ("DECIMAL", "7.00|50.25|700"),
        ("NUMERIC(10, 2)", "7|50.250|700"), ("MONEY", "USD 7|USD 50.00|USD 700"),
        ("DATE", "1985-01-01|2025-06-01|2031-01-01"), ("TIME", "09:00:00|10:30:00|23:00:00"),
        ("TIMESTAMP", "1985-01-01 00:00:00|2025-06-01 12:00:00|2031-01-01 00:00:00"),
        ("TIMESTAMPTZ", "1985-01-01T00:00:00Z|2025-06-01T12:00:00Z|2031-01-01T00:00:00Z"),
        ("UUID", "00000000-0000-4000-8000-00000000000a|00000000-0000-4000-8000-00000000000b|00000000-0000-4000-8000-00000000000c"),
        ("EMAIL", "a@x.com|b@x.com|c@x.com"), ("URL", "https://a.com|https://b.com|https://c.com"),
        ("PHONE", "+5511999990001|+5511999990002|+5511999990003"), ("PORT", "80|443|5432"),
        ("SEMVER", "1.2.3|1.10.0|2.0.0"), ("IPV4", "10.0.0.1|10.0.0.2|10.0.0.10"),
        ("INET", "10.0.0.1|10.0.0.2|10.0.0.10"), ("CIDR", "10.0.0.0/8|10.1.0.0/16|10.2.0.0/16"),
        ("MACADDR", "aa:bb:cc:dd:ee:01|aa:bb:cc:dd:ee:02|aa:bb:cc:dd:ee:03"),
        ("COUNTRY2", "BR|US|DE"), ("CURRENCY", "BRL|USD|EUR"), ("LANG2", "pt|en|de"),
        ("COLOR", "#ff0000|#00ff00|#0000ff"), ("BLOB", "a|b|c"), ("LATITUDE", "10.5|20.5|30.5"),
        ("BOOLEAN", "true|true|false"), ("TEXT", "a|b|c"), ("ENUM('new', 'paid', 'sent')", "new|paid|sent"),
    ];
    let rt = rt();
    for (pos, (kind, v_str)) in types.iter().enumerate() {
        let vals: Vec<&str> = v_str.split('|').collect();
        for index in ["", "BTREE", "HASH"] {
            let t = format!("list{pos}{index}");
            rt.exec(&format!("CREATE TABLE {t} (id INT, v {kind}, hit INT)"));
            if !index.is_empty() {
                rt.exec(&format!("CREATE INDEX i_{t} ON {t} (v) USING {index}"));
            }
            let unq = matches!(
                *kind,
                "INT" | "BIGINT" | "FLOAT" | "PORT" | "LATITUDE" | "BOOLEAN"
            );
            let rows = vals
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    if unq {
                        format!("({i}, {v}, 0)")
                    } else {
                        format!("({i}, '{v}', 0)")
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            let fill = format!("INSERT INTO {t} (id, v, hit) VALUES {rows}");
            rt.exec(&fill);
            let stored = rt.exec(&format!("SELECT v FROM {t} WHERE id < 2 ORDER BY id"));
            let own: Vec<Value> = (0..2).map(|r| stored.val(r, "v").clone()).collect();
            let text = vec![Value::text(vals[0]), Value::text(vals[1])];
            let mixed = vec![own[0].clone(), text[1].clone()];
            let mut conds = vec!["v NOT IN ($1, $2)", "NOT (v IN ($1, $2))"];
            if !kind.starts_with("ENUM") {
                conds.push("COALESCE(v, v) NOT IN ($1, $2)");
            }
            let cast = format!("v NOT IN (CAST($1 AS {kind}), CAST($2 AS {kind}))");
            for (is_text, list) in [(true, &text), (false, &own), (false, &mixed)] {
                if is_text && !kind.starts_with("ENUM") && *kind != "TIMESTAMP" {
                    conds.push(&cast);
                } else {
                    conds.retain(|c| *c != cast);
                }
                for c in &conds {
                    rt.crud(&t, c, list, &[2], &[0, 1, 2], || drop(rt.exec(&fill)));
                }
            }
        }
    }
}

#[test]
fn the_other_types_compare_with_the_text_of_their_values() {
    let rt = rt();
    let cases = [
        (
            "CRON",
            "'0 6 * * 1'|'0 6 * * 2'|'0 7 * * 1'",
            "0 6 * * 1|0 6 * * 2",
            Some("every Monday"),
            true,
        ),
        (
            "CRON('America/New_York')",
            "'0 6 * * 1'|'0 6 * * 2'|'0 6 * * 1 [UTC]'",
            "0 6 * * 1|0  6 * * 2 [America/New_York]",
            Some("every Monday"),
            true,
        ),
        ("PAGEREF", "9|10|90", "9|page:10", Some("first"), true),
        (
            "VECTOR",
            "[1, 2]|[1, 3]|[1, 4]",
            "[1, 2]|[1.0,3]",
            Some("near"),
            false,
        ),
        (
            "JSON",
            "{\"a\": 1}|{\"a\": 2}|{\"a\": 3}",
            "{\"a\": 1}|{\"a\":2}",
            Some("a"),
            false,
        ),
        (
            "JSON",
            "[1, 2]|[1, 3]|[1, 4]",
            "[1, 2]|[1,3]",
            Some("a"),
            false,
        ),
        ("ROWREF", "'t:9'|'t:10'|'u:9'", "t:9|row:t:10", None, true),
        (
            "VECTORREF",
            "'t:9'|'t:10'|'u:9'",
            "t:9|vector:t:10",
            None,
            true,
        ),
        ("DOCREF", "'t#9'|'t#10'|'u#9'", "t#9|t#10", None, true),
        ("NODEREF", "'a'|'b'|'c'", "a|b", None, true),
        ("EDGEREF", "'a'|'b'|'c'", "a|b", None, true),
        ("TABLEREF", "'a'|'b'|'c'", "a|b", None, true),
        ("KEYREF", "'k:a'|'k:b'|'l:a'", "k:a|k:b", None, true),
    ];
    for (pos, (kind, v_str, t_str, other, has_idx)) in cases.iter().enumerate() {
        let (vals, texts): (Vec<&str>, Vec<&str>) =
            (v_str.split('|').collect(), t_str.split('|').collect());
        for index in ["", "BTREE", "HASH"] {
            if !index.is_empty() && !has_idx {
                continue;
            }
            let t = format!("other{pos}{index}");
            rt.run(&format!("CREATE TABLE {t} (id INT, v {kind}, hit INT); CREATE TABLE {t}_names (id INT, w TEXT)"));
            if !index.is_empty() {
                rt.exec(&format!("CREATE INDEX i_{t} ON {t} (v) USING {index}"));
            }
            let rows = [0, 1, 2]
                .map(|i| format!("({i}, {}, 0)", vals[i]))
                .join(", ");
            let fill = format!("INSERT INTO {t} (id, v, hit) VALUES {rows}");
            rt.exec(&fill);
            for (i, text) in texts.iter().enumerate() {
                rt.exec_params(
                    &format!("INSERT INTO {t}_names (id, w) VALUES ({i}, $1)"),
                    &[Value::text(*text)],
                );
            }
            let sent = [Value::text(texts[0]), Value::text(texts[1])];
            let (first, second) = (texts[0], texts[1]);
            let json = Value::Json(first.as_bytes().to_vec());
            let mut conds: Vec<(String, &[Value], &[i64])> = vec![
                (format!("v = '{first}'"), &[], &[0]),
                (format!("v = '{second}'"), &[], &[1]),
                (format!("v <> '{first}'"), &[], &[1, 2]),
                (format!("'{first}' <> v"), &[], &[1, 2]),
                (format!("NOT (v = '{second}')"), &[], &[0, 2]),
                (format!("v NOT IN ('{first}', '{second}')"), &[], &[2]),
                ("v <> $1".into(), &sent[..1], &[1, 2]),
                ("v NOT IN ($1, $2)".into(), &sent, &[2]),
                (format!("v NOT IN (SELECT w FROM {t}_names)"), &[], &[2]),
            ];
            if vals[0].starts_with('[') {
                conds.push((format!("v = {first}"), &[], &[0]));
                conds.push((format!("v <> {first}"), &[], &[1, 2]));
            }
            if *kind == "VECTOR" {
                conds.push(("v <> $1".into(), std::slice::from_ref(&json), &[1, 2]));
            }
            if matches!(*kind, "PAGEREF" | "ROWREF" | "VECTORREF" | "DOCREF") {
                conds.push((format!("v < '{second}'"), &[], &[0]));
                conds.push((format!("v > '{first}'"), &[], &[1, 2]));
                conds.push((format!("v BETWEEN '{first}' AND '{second}'"), &[], &[0, 1]));
            }
            for (c, p, exp) in &conds {
                rt.crud(&t, c, p, exp, &[0, 1, 2], || drop(rt.exec(&fill)));
            }
            if let Some(other) = other {
                for c in [format!("v <> '{other}'"), format!("NOT (v = '{other}')")] {
                    rt.err(&format!("DELETE FROM {t} WHERE {c}"), "cannot be compared");
                    rt.err(
                        &format!("UPDATE {t} SET hit = 1 WHERE {c}"),
                        "cannot be compared",
                    );
                }
                assert!(rt.sel(&t, &format!("v = '{other}'")).is_empty());
            }
            if matches!(*kind, "PAGEREF" | "JSON") || kind.starts_with("CRON") {
                let exp: &[i64] = if kind.starts_with("CRON(") { &[] } else { &[2] };
                assert_eq!(rt.ids(&format!("SELECT o.id AS id FROM {t} o LEFT JOIN {t}_names n ON o.v = n.w WHERE n.id IS NULL")), exp);
            }
            rt.run(&format!("CREATE POLICY p_{t} ON {t} USING (v <> '{first}'); ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"));
            assert_eq!(rt.ids(&format!("SELECT id FROM {t} ORDER BY id")), [1, 2]);
        }
    }
}

#[test]
fn a_write_refuses_text_next_to_a_type_that_takes_none() {
    let rt = rt();
    rt.exec("CREATE TABLE sealed (id INT, tags ARRAY, pw PASSWORD, v VECTOR)");
    for c in [
        "tags <> 'a'",
        "tags NOT IN ('a', 'b')",
        "pw <> '***'",
        "NOT (pw = 'a')",
        "v <> 7",
        "v <> ['a']",
    ] {
        for w in ["DELETE FROM sealed", "UPDATE sealed SET id = 1"] {
            rt.err(&format!("{w} WHERE {c}"), "cannot be compared");
        }
    }
}

#[test]
fn an_enum_compares_with_the_names_of_its_values() {
    let rt = rt();
    rt.run(
        "CREATE TABLE orders (id INT, status ENUM('new', 'paid', 'sent'), hit INT);
         CREATE TABLE parts (id INT, order_id INT, status TEXT);
         CREATE TABLE states (id INT, status ENUM('new', 'paid', 'sent'));
         CREATE VIEW all_orders AS SELECT id, status FROM orders;
         INSERT INTO parts (id, order_id, status) VALUES (1, 1, 'new'), (2, 2, 'paid');
         INSERT INTO states (id, status) VALUES (1, 'new'), (2, 'paid')",
    );
    let fill = || {
        drop(rt.exec("INSERT INTO orders (id, status, hit) VALUES (1, 'new', 0), (2, 'paid', 0), (3, 'sent', 0)"))
    };
    fill();
    let j = "SELECT o.id AS id FROM orders o JOIN parts p ON o.id = p.order_id";
    for (c, exp) in [
        ("status <> 'paid'".into(), &[1, 3][..]), ("NOT (status = 'paid')".into(), &[1, 3]),
        ("'paid' <> status".into(), &[1, 3]), ("status NOT IN ('new', 'paid')".into(), &[3]),
        ("status NOT IN (SELECT status FROM parts)".into(), &[3]),
        ("status NOT IN (SELECT status FROM states)".into(), &[3]),
        ("status IN (SELECT status FROM parts)".into(), &[1, 2]),
        ("status > 'new' AND status <= 'sent'".into(), &[2, 3]),
        (format!("id IN ({j} WHERE o.status <> 'paid')"), &[1]),
        (format!("id IN ({j} WHERE o.status NOT IN ('new'))"), &[2]),
        ("id IN (SELECT o.id FROM orders o LEFT JOIN states s ON o.status = s.status WHERE s.id IS NULL)".into(), &[3]),
    ] {
        assert_eq!(rt.sel("orders", &c), exp);
        rt.exec(&format!("DELETE FROM orders WHERE {c}"));
        let left: Vec<i64> = (1..4).filter(|id| !exp.contains(id)).collect();
        assert_eq!(rt.ids("SELECT id FROM orders ORDER BY id"), left);
        rt.exec("DELETE FROM orders");
        fill();
    }
    assert_eq!(
        rt.ids("SELECT id FROM orders ORDER BY status DESC"),
        [3, 2, 1]
    );
    rt.run("INSERT INTO states (id, status) VALUES (3, 'sent'); CREATE UNIQUE INDEX one_state ON states (status); INSERT INTO states (id, status) VALUES (9, 'paid') ON CONFLICT (status) DO UPDATE SET id = 9 WHERE states.status <> 'paid'");
    assert_eq!(rt.ids("SELECT id FROM states ORDER BY id"), [1, 2, 3]);
    for c in [
        "status <> 'late'", "status = 1", "status NOT IN ('paid', 'late')",
        "status NOT LIKE 'pa%'", "NOT (status ILIKE 'pa%')",
        "COALESCE(status, status) <> 'paid'", "COALESCE(status, status) NOT IN ('paid')",
        "id IN (SELECT q.id FROM (SELECT id, status FROM orders) q WHERE q.status <> 'paid')",
        "id IN (SELECT o.id FROM orders o LEFT JOIN parts p ON o.status = p.status WHERE p.id IS NULL)",
        "id IN (SELECT o.id FROM orders o JOIN parts p ON o.id = p.order_id WHERE o.status <> 'late')",
    ] {
        for sql in [format!("DELETE FROM orders WHERE {c}"), format!("UPDATE orders SET hit = 1 WHERE {c}"), format!("SELECT id FROM orders WHERE {c}")] {
            assert!(rt.execute_query(&sql).is_err());
        }
        assert_eq!(rt.ids("SELECT id FROM orders WHERE hit = 0"), [1, 2, 3]);
    }
    assert!(rt
        .execute_query(
            "SELECT status, COUNT(*) AS c FROM orders GROUP BY status HAVING status <> 'paid'"
        )
        .is_err());
    assert!(rt.execute_query("DELETE FROM orders USING parts WHERE orders.id = parts.order_id AND orders.status NOT IN ('paid')").is_err());
    assert_eq!(rt.ids("SELECT id FROM orders"), [1, 2, 3]);
    assert_eq!(
        rt.ids("SELECT * FROM all_orders WHERE status <> 'paid'"),
        [1, 3]
    );
    let cte = "WITH orders AS (SELECT id, CAST(id AS TEXT) AS status FROM orders)";
    assert_eq!(
        rt.ids(&format!("{cte} SELECT id FROM orders WHERE status = '2'")),
        [2]
    );
    assert_eq!(rt.ids(&format!("{cte} SELECT p.id AS id FROM orders o JOIN parts p ON o.id = p.order_id WHERE status = '2'")), [2]);
}

#[test]
fn a_partner_of_another_type_is_found() {
    let numbers = &[
        ("INT", "7", "50"),
        ("BIGINT", "7", "50"),
        ("FLOAT", "7.0", "50"),
        ("DECIMAL", "7", "50"),
        ("NUMERIC(10, 2)", "7.00", "50"),
        ("DECIMAL_TEXT", "'7.0'", "'50'"),
    ][..];
    let texts = &[("INT", "7", "50"), ("TEXT", "'7'", "'50'")][..];
    let dec_texts = &[("DECIMAL", "7", "50"), ("TEXT", "'7.00'", "'50'")][..];
    let moments = &[
        ("DATE", "'2025-06-01'", "'2025-06-03'"),
        (
            "TIMESTAMP",
            "'2025-06-01 00:00:00'",
            "'2025-06-03 00:00:00'",
        ),
        (
            "TIMESTAMPTZ",
            "'2025-06-01T00:00:00Z'",
            "'2025-06-03T00:00:00Z'",
        ),
        ("TEXT", "'2025-06-01T00:00:00Z'", "'2025-06-03T00:00:00Z'"),
    ][..];
    let (u1, u2) = (
        "'00000000-0000-4000-8000-00000000000a'",
        "'00000000-0000-4000-8000-00000000000b'",
    );
    let uuids = &[("UUID", u1, u2), ("TEXT", u1, u2)][..];
    let money = &[("MONEY", "'USD 7'", "'USD 50'")][..];
    let rt = rt();
    let mut table = 0;
    for group in [numbers, texts, dec_texts, moments, uuids, money] {
        for (kind, first, second) in group {
            for (other, partner, _) in group {
                if kind == other && *kind == "TEXT" {
                    continue;
                }
                table += 1;
                let (t, p) = (format!("t{table}"), format!("p{table}"));
                rt.run(&format!("CREATE TABLE {t} (id INT, v {kind}); CREATE TABLE {p} (id INT, v {other}); CREATE TABLE copy_{t} (id INT); INSERT INTO {p} (id, v) VALUES (1, {partner})"));
                let fill = || {
                    drop(rt.exec(&format!(
                        "INSERT INTO {t} (id, v) VALUES (1, {first}), (2, {second})"
                    )))
                };
                fill();
                let without = format!(
                    "SELECT o.id AS id FROM {t} o LEFT JOIN {p} n ON o.v = n.v WHERE n.id IS NULL"
                );
                let with = format!("SELECT o.id AS id FROM {t} o JOIN {p} n ON o.v = n.v");
                assert_eq!((rt.ids(&with), rt.ids(&without)), (vec![1], vec![2]));
                rt.exec(&format!("INSERT INTO copy_{t} (id) {without}"));
                assert_eq!(rt.ids(&format!("SELECT id FROM copy_{t}")), [2]);
                for (c, left) in [
                    (format!("v NOT IN (SELECT v FROM {p})"), 1),
                    (format!("NOT (v IN (SELECT v FROM {p}))"), 1),
                    (format!("v IN (SELECT v FROM {p})"), 2),
                    (format!("id IN ({without})"), 1),
                    (format!("id IN ({with})"), 2),
                ] {
                    rt.exec(&format!("DELETE FROM {t} WHERE {c}"));
                    assert_eq!(rt.ids(&format!("SELECT id FROM {t}")), [left]);
                    rt.exec(&format!("DELETE FROM {t}"));
                    fill();
                }
            }
        }
    }
    rt.run("CREATE TABLE a (id INT, v INT); CREATE TABLE b (id INT, v DECIMAL); INSERT INTO a (id, v) VALUES (1, 7), (2, 8), (3, NULL); INSERT INTO b (id, v) VALUES (4, 7.0), (5, 9.5), (6, NULL)");
    let mut pairs: Vec<_> = rt
        .exec("SELECT a.id AS x, b.id AS y FROM a FULL OUTER JOIN b ON a.v = b.v")
        .result
        .records
        .iter()
        .map(|r| {
            let id = |k| match r.get(k) {
                Some(Value::Integer(n)) => *n,
                _ => 0,
            };
            (id("x"), id("y"))
        })
        .collect();
    pairs.sort_unstable();
    assert_eq!(pairs, [(0, 5), (0, 6), (1, 4), (2, 0), (3, 0)]);
}

#[test]
fn expressions_compare_quoted_numbers_as_numbers() {
    let rt = rt();
    rt.exec("CREATE TABLE n (id INT, i INT, f FLOAT, d DECIMAL, day DATE, t TEXT)");
    let fill = || {
        drop(rt.exec("INSERT INTO n (id, i, f, d, day, t) VALUES (1, 7, 7, 7, '1985-01-01', 'a'), (2, 50, 50.5, 50.5, '2025-06-01', 'b'), (3, 700, 700, 700, '2031-01-01', 'c')"))
    };
    fill();
    for (c, exp) in [
        ("COALESCE(i, 0) > '9'", &[2, 3][..]),
        ("COALESCE(f, f) < '100'", &[1, 2]),
        ("COALESCE(d, d) < '100'", &[1, 2]),
        ("'100' > i + 0", &[1, 2]),
        ("NOT (ABS(i) > '9')", &[1]),
        ("COALESCE(day, day) < '2025-06-01'", &[1]),
        ("COALESCE(i, 0) NOT IN ('7', '50.0')", &[3]),
        ("COALESCE(f, f) NOT IN ('7', 50.5)", &[3]),
        ("COALESCE(d, d) NOT IN ('7.0', '50.50')", &[3]),
        (
            "COALESCE(day, day) NOT IN ('1985-01-01', '2031-01-01')",
            &[2],
        ),
        (
            "t NOT IN (SELECT CAST(t AS TEXT) FROM n WHERE id = 1)",
            &[2, 3],
        ),
        ("COALESCE(i, 0) BETWEEN '9' AND '100'", &[2]),
        ("NOT (COALESCE(i, 0) BETWEEN '9' AND '100')", &[1, 3]),
    ] {
        assert_eq!(rt.sel("n", c), exp);
        rt.exec(&format!("DELETE FROM n WHERE {c}"));
        assert_eq!(
            rt.u0("SELECT COUNT(*) AS c FROM n", "c"),
            3 - exp.len() as u64
        );
        rt.exec("DELETE FROM n");
        fill();
    }
    assert_eq!(rt.nrows("SELECT id FROM n WHERE i + 0 < 'many'"), 0);
}

#[test]
fn typed_columns_of_an_older_version_compare_by_value() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("typed.rdb");
    let mut src =
        flate2::read::GzDecoder::new(&include_bytes!("fixtures/typed-columns-1.62.23.rdb.gz")[..]);
    std::io::copy(&mut src, &mut std::fs::File::create(&path).expect("")).expect("");
    let mut rt = persistent_rt(&path);
    for reopen in [false, true] {
        if reopen {
            rt.checkpoint().expect("");
            drop(rt);
            rt = persistent_rt(&path);
        }
        for t in ["old_none", "old_btree", "old_hash", "old_unique"] {
            for (c, exp) in [
                ("made < '2025-06-01'", &[1, 2, 3][..]),
                ("made = '2025-06-01'", &[4]),
                ("made = 1748736000", &[4]),
                ("made IN ('1985-01-01', 1748736000)", &[2, 4]),
                ("seen >= '2000-01-01'", &[3, 4, 5]),
                ("seen = 1748736000000", &[4]),
                ("seen < 473385600000", &[1]),
                ("born <= '1985-01-01'", &[1, 2]),
                ("born = '2000-01-01'", &[3]),
                ("price > 9", &[2, 3, 4, 5]),
                ("price = '10.50'", &[2]),
                ("price NOT IN (7, 10.5)", &[3, 4, 5]),
                ("n < '50'", &[1, 2]),
                ("n = '50'", &[3]),
                ("cost >= 'USD 50'", &[3, 4, 5]),
            ] {
                assert_eq!(rt.sel(t, c), exp);
                rt.run(&format!(
                    "UPDATE {t} SET hit = 0; UPDATE {t} SET hit = 1 WHERE {c}"
                ));
                assert_eq!(rt.sel(t, "hit = 1"), exp);
            }
            assert_eq!(
                rt.ids(&format!("SELECT id FROM {t} ORDER BY made DESC LIMIT 2")),
                [5, 4]
            );
        }
        assert_eq!(rt.ids("SELECT id FROM old_check WHERE code = 10"), [1]);
        for v in ["(9, 8, 5)", "(9, 50, 100)"] {
            rt.err(
                &format!("INSERT INTO old_check (id, n, code) VALUES {v}"),
                "CHECK constraint violated",
            );
        }
        rt.run("INSERT INTO old_check (id, n, code) VALUES (9, 50, 7); DELETE FROM old_check WHERE id = 9");
    }
    for t in ["old_none", "old_btree", "old_hash", "old_unique"] {
        rt.run(&format!(
            "DELETE FROM {t} WHERE made < '2025-06-01'; DELETE FROM {t} WHERE seen = 1748736000000"
        ));
        rt.one_i(&format!("SELECT id FROM {t}"), "id", 5);
    }
}

#[test]
fn text_that_is_no_value_of_the_column_type_is_refused() {
    let rt = rt();
    rt.run("CREATE TABLE orders (id INT PRIMARY KEY, created TIMESTAMP, price DECIMAL, cost MONEY, n INT, opens TIME); INSERT INTO orders (id, created, price, cost, n, opens) VALUES (1, '2025-01-01 00:00:00', 9, 'USD 9', 1, '10:00:00')");
    let conds = "created < 'yesterday'|NOT (created >= 'yesterday')|'yesterday' > created|id = 1 AND created <> 'yesterday'|created IN ('2025-01-01', 'soon')|created BETWEEN '2025-01-01' AND 'soon'|NOT (price = 'cheap')|n < 'many'|NOT (cost > 5)|cost <> -5|NOT (n + 1 > 'many')|NOT (COALESCE(n, 0) > 'many')|NOT (COALESCE(created, created) > 'soon')|opens <> 'soon'|opens < 'soon'|opens NOT IN ('soon', '11:00:00')|COALESCE(n, 0) <> 'many'|NOT (COALESCE(n, 0) = 'many')|COALESCE(n, 0) NOT IN ('many')|COALESCE(n, 0) NOT IN (5, 'many')|'many' <> COALESCE(NULL, n)|NOT (COALESCE(NULL, n) > 'many')|COALESCE(created, '2025-01-01 00:00:00') <> 'soon'|n + 0 <> 'many'|ABS(n) <> 'many'|CAST(n AS INT) <> 'many'|CASE WHEN n > 5 THEN 1 ELSE 0 END <> 'many'";
    for c in conds.split('|') {
        for sql in [
            format!("DELETE FROM orders WHERE {c}"),
            format!("UPDATE orders SET n = 2 WHERE {c}"),
        ] {
            rt.err(&sql, "cannot be compared with");
            assert_eq!(rt.cnt("orders", "n = 1"), 1);
        }
    }
    for sql in [
        "DELETE FROM orders WHERE NOT (created > $1)",
        "SELECT id FROM orders WHERE created > $1",
        "INSERT INTO orders (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET n = 2 WHERE orders.created < $1",
    ] {
        rt.err_p(sql, &[Value::text("yesterday")], "cannot be compared with");
        assert_eq!(rt.cnt("orders", "n = 1"), 1);
    }
    assert!(rt
        .execute_query("SELECT id FROM orders WHERE opens > 'soon'")
        .is_err());
    for c in [
        "opens < '24:00:00'",
        "opens < '10:00:00.5'",
        "opens > '9:59'",
    ] {
        assert_eq!(rt.nrows(&format!("SELECT id FROM orders WHERE {c}")), 1);
    }
    assert_eq!(
        rt.nrows("SELECT id FROM orders WHERE created = 'yesterday'"),
        0
    );
}

#[test]
fn a_joined_write_refuses_text_that_is_no_value_of_the_type() {
    let rt = rt();
    rt.run("CREATE TABLE orders (id INT, n INT); CREATE TABLE picked (ref INT, day DATE); INSERT INTO orders (id, n) VALUES (1, 5), (2, 6); INSERT INTO picked (ref, day) VALUES (1, '2025-01-01'), (2, '2025-01-01')");
    for c in [
        "o.n NOT IN ('many')",
        "n NOT IN (5, 'many')",
        "NOT (o.n IN ('many'))",
        "COALESCE(o.n, 0) NOT IN ('many')",
        "p.day NOT IN ('soon')",
        "day NOT IN ('soon')",
    ] {
        for sql in [
            format!("DELETE FROM orders o USING picked p WHERE p.ref = o.id AND {c}"),
            format!("UPDATE orders o SET n = 100 FROM picked p WHERE p.ref = o.id AND {c}"),
            format!("MERGE INTO orders o USING picked p ON p.ref = o.id AND {c} WHEN MATCHED THEN UPDATE SET n = 100 WHEN NOT MATCHED THEN INSERT (id, n) VALUES (p.ref, 1)"),
        ] {
            rt.err(&sql, "cannot be compared with");
            assert_eq!(rt.cnt("orders", "n < 100"), 2);
        }
    }
    rt.exec("DELETE FROM orders o USING picked p WHERE p.ref = o.id AND o.n NOT IN ('5') AND p.day IN ('2025-01-01')");
    assert_eq!(rt.cnt("orders", "n < 100"), 1);
}

#[test]
fn a_write_can_compare_a_computed_value_with_text_that_fits() {
    let rt = rt();
    for (c, del) in [
        ("COALESCE(n, 'none') = 'none'", &[2][..]),
        ("COALESCE(n, 'none') <> 'none'", &[1]),
        ("COALESCE(n, 0) = '5'", &[1]),
        ("COALESCE(n, 0) <> '5'", &[2]),
        ("n + 0 <> 5 AND id = 1", &[]),
        ("n + 0 <> 6 AND id = 1", &[1]),
        ("n + 0 <> '6' AND id = 1", &[1]),
        ("COALESCE(n, note) = 'x'", &[]),
        ("COALESCE(note, 'none') <> 'many'", &[1, 2]),
        ("CAST(n AS TEXT) <> 'many' AND id = 1", &[1]),
        ("LOWER(note) <> 'many' AND id = 1", &[1]),
        ("COALESCE(day, '2025-01-01') = '2025-01-01'", &[1, 2]),
        ("COALESCE(day, '2025-01-01') <> '2025-01-01'", &[]),
        ("CASE WHEN n = 5 THEN 'five' ELSE 0 END = 'five'", &[1]),
    ] {
        let _ = rt.execute_query("DROP TABLE t");
        rt.run("CREATE TABLE t (id INT, n INT, note TEXT, day DATE); INSERT INTO t (id, n, note, day) VALUES (1, 5, 'x', '2025-01-01'), (2, NULL, NULL, NULL)");
        rt.exec(&format!("DELETE FROM t WHERE {c}"));
        let exp: Vec<i64> = [1, 2].into_iter().filter(|id| !del.contains(id)).collect();
        assert_eq!(rt.ids("SELECT id FROM t ORDER BY id"), exp);
    }
    assert_eq!(
        rt.nrows("SELECT id FROM t WHERE COALESCE(n, 0) = 'many'"),
        0
    );
}

#[test]
fn a_write_can_compare_a_computed_value_with_a_text_parameter() {
    let rt = rt();
    for c in ["n + 0 <> $1", "COALESCE(n, 0) <> $1", "ABS(n) NOT IN ($1)"] {
        let _ = rt.execute_query("DROP TABLE t");
        rt.run("CREATE TABLE t (id INT, n INT); INSERT INTO t (id, n) VALUES (1, 5), (2, 6)");
        let (del, upd) = (
            format!("DELETE FROM t WHERE {c}"),
            format!("UPDATE t SET n = 7 WHERE {c}"),
        );
        for sql in [&del, &upd] {
            rt.err_p(sql, &[Value::text("many")], "cannot be compared with");
            assert_eq!(rt.cnt("t", "n IN (5, 6)"), 2);
        }
        rt.exec_params(&upd, &[Value::text("5")]);
        assert_eq!((rt.cnt("t", "n = 5"), rt.cnt("t", "n = 7")), (1, 1));
        rt.exec_params(&del, &[Value::text("5")]);
        assert_eq!((rt.cnt("t", "n = 5"), rt.cnt("t", "id > 0")), (1, 1));
    }
}

#[test]
fn a_refused_write_in_a_transaction_changes_no_row() {
    let rt = rt();
    rt.run("CREATE TABLE t (id INT, n INT); INSERT INTO t (id, n) VALUES (1, 5), (2, 6)");
    let rows = || {
        let r = rt.exec("SELECT id, n FROM t ORDER BY id");
        (0..r.nrows())
            .map(|i| (r.i(i, "id"), r.i(i, "n")))
            .collect::<Vec<_>>()
    };
    for sql in [
        "DELETE FROM t WHERE n + 0 <> 'many'",
        "DELETE FROM t WHERE COALESCE(n, 0) NOT IN ('many')",
        "UPDATE t SET n = 7 WHERE n + 0 <> 'many'",
        "UPDATE t SET n = 7 WHERE COALESCE(n, 0) <> 'many'",
    ] {
        rt.exec("BEGIN");
        rt.err(sql, "cannot be compared with");
        assert_eq!(rows(), [(1, 5), (2, 6)]);
        rt.exec("COMMIT");
        assert_eq!(rows(), [(1, 5), (2, 6)]);
    }
}

#[test]
fn like_and_ilike_read_a_backslash_the_same_way() {
    let rt = rt();
    rt.run(r"CREATE TABLE notes (id INT, note TEXT); INSERT INTO notes (id, note) VALUES (1, '50%'), (2, '50\x'), (3, '50 euros'), (4, 'a_b')");
    for idx in ["", "CREATE INDEX i_note ON notes (note) USING BTREE"] {
        if !idx.is_empty() {
            rt.exec(idx);
        }
        for (pat, exp) in [
            (r"50\%", &[1][..]),
            (r"50\\\\%", &[2]),
            ("50%", &[1, 2, 3]),
            (r"a\_b", &[4]),
        ] {
            for op in ["LIKE", "ILIKE"] {
                assert_eq!(rt.sel("notes", &format!("note {op} '{pat}'")), exp);
            }
        }
    }
}

#[test]
fn a_list_with_text_that_is_no_value_changes_no_row() {
    let rt = rt();
    let types = [
        ("INT", "-3", "7"),
        ("BIGINT", "-3", "7"),
        ("FLOAT", "-3", "7.5"),
        ("DECIMAL", "-3", "7.5"),
        ("DATE", "'1970-01-10'", "'2025-06-01'"),
        (
            "TIMESTAMP",
            "'1970-01-10 00:00:00'",
            "'2025-06-01 00:00:00'",
        ),
    ];
    for (num, (kind, first, second)) in types.iter().enumerate() {
        for index in ["", "BTREE", "HASH"] {
            let t = format!("list_{num}_{}", index.to_lowercase());
            rt.exec(&format!("CREATE TABLE {t} (id INT, hit INT, c {kind})"));
            if !index.is_empty() {
                rt.exec(&format!("CREATE INDEX {t}_c ON {t} (c) USING {index}"));
            }
            rt.exec(&format!(
                "INSERT INTO {t} (id, hit, c) VALUES (1, 0, {first}), (2, 0, {second})"
            ));
            for (c, p) in [
                (format!("c NOT IN ($1, {first})"), vec![Value::text("abc")]),
                (format!("c NOT IN ($1, {first})"), vec![Value::text("")]),
                ("c NOT IN ($1)".into(), vec![Value::text("")]),
                (format!("c NOT IN ('abc', {first})"), vec![]),
            ] {
                for sql in [
                    format!("DELETE FROM {t} WHERE {c}"),
                    format!("UPDATE {t} SET hit = 1 WHERE {c}"),
                ] {
                    rt.err_p(&sql, &p, "cannot be compared with");
                    assert_eq!(rt.cnt(&t, "hit = 0"), 2);
                }
            }
        }
    }
}

#[test]
fn built_in_times_compare_with_dates() {
    let rt = rt();
    rt.run("CREATE TABLE events (id INT); INSERT INTO events (id) VALUES (1); CREATE GRAPH nodes; INSERT INTO nodes NODE (label, id) VALUES ('n', 1)");
    for name in ["events", "nodes"] {
        for (c, exp) in [
            ("created_at > '2025-06-01'", 1),
            ("created_at > '2025-06-01T00:00:00.123Z'", 1),
            ("created_at < '2025-06-01'", 0),
            ("created_at > 1748736000", 1),
            ("created_at > NOW() - INTERVAL '1 day'", 1),
            ("created_at < NOW() - INTERVAL '1 day'", 0),
            ("rcreated_at < CAST('2025-06-01' AS DATE)", 0),
        ] {
            assert_eq!(rt.nrows(&format!("SELECT id FROM {name} WHERE {c}")), exp);
        }
    }
    assert_eq!(
        rt.aff("DELETE FROM events WHERE created_at < '2025-06-01'"),
        0
    );
    rt.run("CREATE HYPERTABLE samples TIME_COLUMN ts CHUNK_INTERVAL '1d'; INSERT INTO samples (id, ts) VALUES (1, 1577836800000000000); INSERT INTO samples (id, ts) VALUES (2, 1735689600000000000); INSERT INTO samples (id, ts) VALUES (3, 1893456000000000000)");
    for (c, exp) in [
        ("ts < '2025-06-01'", 2),
        ("ts > '2025-06-01'", 1),
        ("ts BETWEEN '2024-01-01' AND '2025-06-01'", 1),
        ("ts < 1748736000000000000", 2),
    ] {
        assert_eq!(rt.nrows(&format!("SELECT id FROM samples WHERE {c}")), exp);
    }
}

#[test]
fn money_in_another_currency_has_no_order() {
    let rt = rt();
    rt.run("CREATE TABLE prices (id INT, price MONEY); INSERT INTO prices (id, price) VALUES (1, 'BRL 500'), (2, 'USD 9'), (3, 'USD 100'), (4, 'BRL 9'), (5, 'EUR 7')");
    assert_eq!(rt.aff("DELETE FROM prices WHERE price < 'USD 50'"), 1);
    assert_eq!(rt.ids("SELECT id FROM prices ORDER BY price"), [4, 1, 5, 3]);
}

#[test]
fn text_conditions_give_the_same_answer_everywhere() {
    let rt = rt();
    rt.run(
        "SET CONFIG runtime.result_cache.enabled = false;
         CREATE TABLE people (id INTEGER, email TEXT, n INTEGER, pattern TEXT, hit INTEGER);
         INSERT INTO people (id, email, n, pattern) VALUES (1, 'Boss@example.com', 7, 'Boss%');
         INSERT INTO people (id, email, n, pattern) VALUES (2, 'anna@example.com', 71, 'x%');
         INSERT INTO people (id, email, n, pattern) VALUES (3, 'joão 50%_off', 5, 'jo_o%');
         INSERT INTO people (id, n) VALUES (4, 17);
         CREATE TABLE side (id INTEGER); INSERT INTO side (id) VALUES (1), (2), (3), (4)",
    );
    for (c, exp) in [
        ("email LIKE '%@example.com'", &[1, 2][..]),
        ("email LIKE 'boss%'", &[]),
        ("email LIKE 'Boss%'", &[1]),
        ("email LIKE '%nn_@%'", &[2]),
        ("email LIKE 'anna@example.com'", &[2]),
        ("email LIKE 'jo_o 50%'", &[3]),
        ("email LIKE 'joão 5_%'", &[3]),
        ("email LIKE 'joão 50%off'", &[3]),
        ("email LIKE pattern", &[1, 3]),
        ("email LIKE NULL", &[]),
        ("n LIKE '7%'", &[1, 2]),
        ("n ILIKE '_7'", &[4]),
        ("email ILIKE 'BOSS%'", &[1]),
        ("email IS NOT NULL AND email NOT LIKE '%@example.com'", &[3]),
        ("email IS NOT NULL AND email NOT ILIKE 'BOSS%'", &[2, 3]),
        ("LOWER(email) LIKE 'boss%'", &[1]),
        ("NOT (LOWER(email) LIKE 'boss%')", &[2, 3]),
        ("LOWER(email) NOT LIKE 'boss%'", &[2, 3]),
        ("STARTS_WITH(n, '7')", &[1, 2]),
        ("email ~ '^[Bj]o'", &[1, 3]),
        ("n BETWEEN 6 AND 20", &[1, 4]),
        ("n IN (5, 7)", &[1, 3]),
        ("n IS DISTINCT FROM 5", &[1, 2, 4]),
        ("email STARTS WITH 'Boss'", &[1]),
        ("email ENDS WITH '.com'", &[1, 2]),
        ("n STARTS WITH '7'", &[1, 2]),
        ("n ENDS WITH '7'", &[1, 4]),
        ("email CONTAINS 'example'", &[1, 2]),
    ] {
        let miss: Vec<i64> = (1..=4).filter(|id| !exp.contains(id)).collect();
        let ex = format!("(SELECT 1 FROM people WHERE people.id = side.id AND {c})");
        assert_eq!(rt.sids(&format!("SELECT id FROM people WHERE {c}")), exp);
        assert_eq!(
            rt.sids(&format!("SELECT id FROM side WHERE EXISTS {ex}")),
            exp
        );
        assert_eq!(
            rt.sids(&format!("SELECT id FROM side WHERE NOT EXISTS {ex}")),
            miss
        );
        assert_eq!(
            rt.sids(&format!(
                "SELECT side.id AS id FROM side JOIN people ON side.id = people.id WHERE {c}"
            )),
            exp
        );
        if [" STARTS WITH ", " ENDS WITH ", " CONTAINS "]
            .iter()
            .any(|op| c.contains(op))
        {
            continue;
        }
        rt.exec(&format!(
            "UPDATE people SET hit = CASE WHEN {c} THEN 1 ELSE 0 END"
        ));
        assert_eq!(rt.sids("SELECT id FROM people WHERE hit = 1"), exp);
        let r = rt.exec(&format!(
            "SELECT id, CASE WHEN {c} THEN 1 ELSE 0 END AS hit FROM people"
        ));
        let mut hits: Vec<i64> = (0..r.nrows())
            .filter(|i| r.i(*i, "hit") == 1)
            .map(|i| r.i(i, "id"))
            .collect();
        hits.sort();
        assert_eq!(hits, exp);
    }
}

#[test]
fn a_delete_with_a_text_condition_keeps_the_other_rows() {
    let rt = rt();
    let ex = Value::text("%@example.com");
    for (sql, params, exp) in [
        ("DELETE FROM side WHERE NOT EXISTS (SELECT 1 FROM people WHERE people.id = side.id AND people.email LIKE '%@example.com')", vec![], &[1][..]),
        ("DELETE FROM side WHERE NOT EXISTS (SELECT 1 FROM people WHERE people.id = side.id AND people.email LIKE $1)", vec![ex.clone()], &[1]),
        ("DELETE FROM people WHERE NOT (LOWER(email) LIKE '%@example.com')", vec![], &[1]),
        ("DELETE FROM people WHERE email NOT LIKE $1", vec![ex.clone()], &[1]),
        ("DELETE FROM people WHERE email LIKE $1", vec![ex], &[2]),
        ("DELETE FROM people WHERE email NOT LIKE $1", vec![Value::Null], &[1, 2]),
        ("DELETE FROM people WHERE NOT (email LIKE $1)", vec![Value::Null], &[1, 2]),
        ("DELETE FROM people WHERE email NOT ILIKE NULL", vec![], &[1, 2]),
        ("DELETE FROM people WHERE NOT (id > 0 AND email LIKE NULL)", vec![], &[1, 2]),
        ("DELETE FROM people WHERE NULLIF(email, 'x@other.com') NOT LIKE '%.org'", vec![], &[2]),
    ] {
        rt.run("DROP TABLE IF EXISTS people; DROP TABLE IF EXISTS side; CREATE TABLE people (id INTEGER, email TEXT); INSERT INTO people (id, email) VALUES (1, 'boss@example.com'), (2, 'x@other.com'); CREATE TABLE side (id INTEGER); INSERT INTO side (id) VALUES (1), (2)");
        rt.exec_params(sql, &params);
        let t = if sql.contains("FROM side") { "side" } else { "people" };
        assert_eq!(rt.ids(&format!("SELECT id FROM {t} ORDER BY id")), exp);
    }
}

#[test]
fn writes_change_only_the_rows_a_select_lists() {
    let rt = rt();
    for c in [
        "NOT enabled",
        "email NOT ILIKE '%@x.com'",
        "LOWER(email) NOT LIKE '%@x.com'",
        "NOT (id > 0 AND email ILIKE '%@x.com')",
    ] {
        rt.run("DROP TABLE IF EXISTS flags; CREATE TABLE flags (id INTEGER, enabled BOOLEAN, email TEXT, hit INTEGER); INSERT INTO flags (id, enabled, email) VALUES (1, true, 'a@x.com'), (2, false, 'b@y.com'); INSERT INTO flags (id) VALUES (3)");
        assert_eq!(rt.ids(&format!("SELECT id FROM flags WHERE {c}")), [2]);
        rt.exec(&format!("UPDATE flags SET hit = 1 WHERE {c}"));
        assert_eq!(rt.ids("SELECT id FROM flags WHERE hit = 1"), [2]);
        rt.exec(&format!("DELETE FROM flags WHERE {c}"));
        assert_eq!(rt.ids("SELECT id FROM flags ORDER BY id"), [1, 3]);
    }
}

#[test]
fn an_event_filter_with_not_leaves_out_the_other_rows() {
    let rt = rt();
    for (t, c) in [
        ("a", "NOT (note ILIKE 'x%')"),
        ("b", "note NOT ILIKE 'x%'"),
        ("c", "NOT flag"),
    ] {
        rt.run(&format!("CREATE TABLE {t} (note TEXT, flag BOOLEAN) WITH EVENTS TO {t}_events WHERE {c}; INSERT INTO {t} (note, flag) VALUES ('xa', true)"));
        assert_eq!(rt.nrows(&format!("QUEUE PEEK {t}_events 10")), 0);
    }
}

#[test]
fn an_update_reports_an_invalid_regular_expression() {
    let rt = rt();
    rt.run("CREATE TABLE people (id INTEGER, email TEXT); INSERT INTO people (id, email) VALUES (1, 'boss@example.com')");
    rt.err(
        "UPDATE people SET id = CASE WHEN email ~ '(' THEN 2 ELSE 3 END",
        "invalid regular expression",
    );
    assert_eq!(rt.i0("SELECT id FROM people", "id"), 1);
}

#[test]
fn joined_writes_read_the_fields_of_documents() {
    let fresh = |events: bool| {
        let rt = rt();
        rt.run(r#"CREATE DOCUMENT t; INSERT INTO t DOCUMENT VALUES ({"id":1,"name":"a","rare":1}); INSERT INTO t DOCUMENT VALUES ({"id":2,"name":"b"}); INSERT INTO t DOCUMENT VALUES ({"id":3,"name":"c"}); CREATE TABLE other (id INT, tag TEXT); INSERT INTO other (id, tag) VALUES (1, 'x'), (5, 'y')"#);
        if events {
            rt.exec("ALTER TABLE t ENABLE EVENTS TO sent");
        }
        rt
    };
    let shown = |rt: &RedDBRuntime, t: &str, col: &str| -> Vec<String> {
        let r = rt.exec(&format!("SELECT id, {col} FROM {t} ORDER BY id"));
        (0..r.nrows())
            .map(|i| format!("{}{}", r.d(i, "id"), r.t(i, col)))
            .collect()
    };
    let (docs, rows) = (["1a", "2b", "3c"], ["1x", "5y"]);
    for (sql, ed, er) in [
        ("DELETE FROM t USING other o WHERE t.id = o.id", &docs[1..], &rows[..]),
        ("DELETE FROM t USING other o WHERE t.id = o.id AND t.missing = 1", &docs[..], &rows[..]),
        ("DELETE FROM t USING other o WHERE t.rare = o.id", &docs[1..], &rows[..]),
        ("DELETE FROM t USING other o WHERE t.id = o.id AND name = 'b'", &docs[..], &rows[..]),
        ("DELETE FROM t USING other o WHERE t.id = o.id AND name = 'a'", &docs[1..], &rows[..]),
        ("DELETE FROM other USING t WHERE other.id = t.id", &docs[..], &rows[1..]),
        ("UPDATE t SET name = o.tag FROM other o WHERE t.id = o.id", &["1x", "2b", "3c"][..], &rows[..]),
        ("MERGE INTO other o USING t ON o.id = t.id WHEN MATCHED THEN UPDATE SET tag = t.name WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (t.id, t.name)", &docs[..], &["1a", "2b", "3c", "5y"][..]),
    ] {
        for ev in [false, true] {
            let rt = fresh(ev);
            rt.exec(sql);
            assert_eq!((shown(&rt, "t", "name"), shown(&rt, "other", "tag")), (ed.iter().map(|s| s.to_string()).collect::<Vec<_>>(), er.iter().map(|s| s.to_string()).collect::<Vec<_>>()));
        }
    }
    let rt = fresh(true);
    for (sql, reason) in [
        ("DELETE FROM t USING other o WHERE id = o.id", "ambiguous"),
        ("UPDATE t SET name = 'z' FROM other o WHERE id = o.id", "ambiguous"),
        ("DELETE FROM t USING other o WHERE t.id = 1 AND tag = 'x'", "ambiguous"),
        ("MERGE INTO other o USING t ON id = t.id              WHEN MATCHED THEN UPDATE SET tag = 'z'              WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (t.id, 'z')", "ambiguous"),
        ("DELETE FROM t USING other o WHERE t.id = o.id RETURNING *", "name the fields"),
        ("MERGE INTO t USING other o ON t.id = o.id WHEN MATCHED THEN UPDATE SET name = o.tag WHEN NOT MATCHED THEN INSERT (id, name) VALUES (o.id, o.tag)", "MERGE into documents"),
    ] {
        rt.err(sql, reason);
        assert_eq!(shown(&rt, "t", "name"), docs);
        assert_eq!(shown(&rt, "other", "tag"), rows);
    }
    let del = rt.exec("DELETE FROM t USING other o WHERE t.id = o.id RETURNING id, name");
    assert_eq!(
        (del.affected_rows, del.i(0, "id"), del.d(0, "name").as_str()),
        (1, 1, "'a'")
    );
    rt.run("CREATE TABLE plain (n INT); INSERT INTO plain (n) VALUES (5); DELETE FROM other USING plain WHERE id = n");
    assert_eq!(shown(&rt, "other", "tag"), ["1x"]);
}

#[test]
fn not_between_selects_what_between_leaves_out() {
    let rt = rt();
    rt.run("CREATE TABLE stock (id INT, n INT, low INT, high INT); INSERT INTO stock (id, n, low, high) VALUES (1, 5, 1, 9), (2, 15, 1, 9), (3, 25, 20, 30), (4, 35, 1, 9)");
    for (c, exp) in [
        ("n NOT BETWEEN 10 AND 30", &[1, 4][..]),
        ("n NOT BETWEEN low AND high", &[2, 4]),
        ("n + 10 NOT BETWEEN 10 AND 30", &[3, 4]),
        ("n NOT BETWEEN 10 AND 30 AND id > 1", &[4]),
        ("stock.n NOT BETWEEN 10 AND 30", &[1, 4]),
    ] {
        assert_eq!(rt.sel("stock", c), exp);
    }
    rt.run("CREATE TABLE gaps (id INT, n INT, low INT, high INT); INSERT INTO gaps (id, n, low, high) VALUES (1, 5, 1, 9), (2, 15, 1, 9), (3, NULL, 1, 9), (4, 5, NULL, 9), (5, 15, NULL, 9), (6, 5, 1, NULL), (7, 0, 1, NULL)");
    for (v, b) in [
        ("n", "1 AND 9"),
        ("n", "low AND high"),
        ("n", "1 AND high"),
        ("n + 1", "1 AND 9"),
    ] {
        assert_eq!(
            rt.sel("gaps", &format!("{v} NOT BETWEEN {b}")),
            rt.sel("gaps", &format!("NOT ({v} BETWEEN {b})"))
        );
    }
    assert_eq!(rt.sel("gaps", "n NOT BETWEEN 1 AND 9"), [2, 3, 5, 7]);
    rt.exec("CREATE INDEX stock_n ON stock (n) USING BTREE");
    assert_eq!(rt.sel("stock", "n NOT BETWEEN 10 AND 30"), [1, 4]);
    assert_eq!(
        rt.aff("UPDATE stock SET low = 0 WHERE n NOT BETWEEN 10 AND 30"),
        2
    );
    assert_eq!(rt.aff("DELETE FROM stock WHERE n NOT BETWEEN 10 AND 30"), 2);
    assert_eq!(rt.ids("SELECT id FROM stock ORDER BY id"), [2, 3]);
}
