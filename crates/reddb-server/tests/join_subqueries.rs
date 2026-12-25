//! A subquery in the WHERE, the ON, the select list or the ORDER BY of a JOIN
//! runs before the rows are joined, or the statement fails (B-413).

use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::storage::query::UnifiedRecord;
use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const SETUP: &[&str] = &[
    "CREATE TABLE emp (id INT, name TEXT, dept INT)",
    "INSERT INTO emp (id, name, dept) VALUES (1, 'ana', 10), (2, 'bia', 10), (3, 'caio', 20), (4, 'davi', 30)",
    "CREATE TABLE ev (eid INT, yr INT, bonus INT)",
    "INSERT INTO ev (eid, yr, bonus) VALUES (1, 2011, 100), (1, 2016, 200), (2, 2017, 300), (3, 2011, 400), (9, 2020, 500)",
    "CREATE TABLE dep (did INT, city TEXT)",
    "INSERT INTO dep (did, city) VALUES (10, 'rio'), (20, 'natal'), (30, 'belem')",
    "CREATE TABLE pick (pid INT, amt INT)",
    "INSERT INTO pick (pid, amt) VALUES (1, 100), (3, 400)",
    "CREATE TABLE with_null (pid INT)",
    "INSERT INTO with_null (pid) VALUES (1), (NULL)",
    "CREATE TABLE nothing (pid INT)",
    "CREATE VIEW v_pick AS SELECT pid FROM pick WHERE amt > 100",
];
const COLUMNS: &str = "SELECT e.name AS name, v.yr AS yr";
const JOINED: &str = "emp e JOIN ev v ON e.id = v.eid";
const ALL: &[&str] = &["ana 2011", "ana 2016", "bia 2017", "caio 2011"];

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in SETUP {
        rows(&runtime, sql);
    }
    runtime
}

fn text(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "null".into(),
        Some(Value::Text(text)) => text.to_string(),
        Some(value) => value.to_string(),
    }
}

fn answer(runtime: &RedDBRuntime, sql: &str, params: &[Value]) -> Result<Vec<String>, String> {
    let result = if params.is_empty() {
        runtime.execute_query(sql)
    } else {
        runtime.execute_query_with_params(sql, params)
    };
    let result = result.map_err(|error| error.to_string())?.result;
    let row = |record: &UnifiedRecord| {
        let values = result.columns.iter().map(|name| text(record.get(name)));
        values.collect::<Vec<_>>().join(" ")
    };
    Ok(result.records.iter().map(row).collect())
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    answer(runtime, sql, &[]).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

#[test]
fn a_condition_with_a_subquery_selects_the_same_rows_in_a_join() {
    let runtime = runtime();
    let picked: &[&str] = &["ana 2011", "ana 2016", "caio 2011"];
    let mut wrong = Vec::new();
    for (condition, expected) in [
        ("e.id IN (SELECT pid FROM pick)", picked),
        ("e.id NOT IN (SELECT pid FROM pick)", &["bia 2017"]),
        ("NOT (e.id IN (SELECT pid FROM pick))", &["bia 2017"]),
        ("id NOT IN (SELECT pid FROM pick)", &["bia 2017"]),
        (
            "v.bonus IN (SELECT amt FROM pick)",
            &["ana 2011", "caio 2011"],
        ),
        (
            "v.bonus NOT IN (SELECT amt FROM pick)",
            &["ana 2016", "bia 2017"],
        ),
        ("e.id = (SELECT MAX(pid) FROM pick)", &["caio 2011"]),
        (
            "e.id <> (SELECT MAX(pid) FROM pick)",
            &["ana 2011", "ana 2016", "bia 2017"],
        ),
        (
            "bonus > (SELECT MIN(amt) FROM pick)",
            &["ana 2016", "bia 2017", "caio 2011"],
        ),
        (
            "v.bonus BETWEEN (SELECT MIN(amt) FROM pick) AND 200",
            &["ana 2011", "ana 2016"],
        ),
        ("(SELECT COUNT(*) FROM pick) = 2", ALL),
        (
            "e.id IN (SELECT pid FROM pick) AND v.yr = 2016",
            &["ana 2016"],
        ),
        (
            "e.id NOT IN (SELECT pid FROM pick) OR v.yr = 2016",
            &["ana 2016", "bia 2017"],
        ),
        (
            "e.id IN (SELECT pid FROM pick WHERE pid NOT IN (SELECT eid FROM ev WHERE yr = 2016))",
            &["caio 2011"],
        ),
        (
            "e.id NOT IN (SELECT pid FROM v_pick)",
            &["ana 2011", "ana 2016", "bia 2017"],
        ),
        // With a NULL in the list nobody knows whether an id is missing in it.
        (
            "e.id IN (SELECT pid FROM with_null)",
            &["ana 2011", "ana 2016"],
        ),
        ("e.id NOT IN (SELECT pid FROM with_null)", &[]),
        ("NOT (e.id IN (SELECT pid FROM with_null))", &[]),
        ("e.id IN (SELECT pid FROM nothing)", &[]),
        ("e.id NOT IN (SELECT pid FROM nothing)", ALL),
        ("e.id = (SELECT pid FROM nothing)", &[]),
        ("e.id <> (SELECT pid FROM nothing)", &[]),
    ] {
        let mut names: Vec<&str> = expected
            .iter()
            .map(|row| row.split(' ').next().unwrap())
            .collect();
        names.dedup();
        let count = [expected.len().to_string()];
        let count: Vec<&str> = count.iter().map(String::as_str).collect();
        for (sql, expected) in [
            (format!("{COLUMNS} FROM {JOINED} WHERE {condition}"), expected),
            (format!("{COLUMNS} FROM {JOINED} AND ({condition})"), expected),
            (
                format!("{COLUMNS} FROM {JOINED} JOIN dep d ON d.did = e.dept WHERE {condition}"),
                expected,
            ),
            (
                format!("{COLUMNS} FROM {JOINED} AND ({condition}) JOIN dep d ON d.did = e.dept"),
                expected,
            ),
            (
                format!("SELECT COUNT(*) AS c FROM {JOINED} WHERE {condition}"),
                &count,
            ),
            (
                format!("SELECT name FROM emp WHERE id IN (SELECT e.id FROM {JOINED} WHERE {condition})"),
                &names,
            ),
        ] {
            let found = answer(&runtime, &sql, &[]).map(sorted);
            if found.as_ref().ok().is_none_or(|rows| rows != expected) {
                wrong.push(format!("{sql}\n    {found:?}, not {expected:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn a_null_in_a_condition_with_a_subquery_rejects_the_same_rows_in_a_join() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE score (sid INT, n INT)",
        "INSERT INTO score (sid, n) VALUES (1, 5), (2, NULL), (3, 9)",
    ] {
        rows(&runtime, sql);
    }
    let one = "(SELECT MAX(pid) FROM pick)";
    let none = "(SELECT pid FROM nothing)";
    for (condition, expected) in [
        (format!("NOT (s.n < {one})"), &["1", "3"][..]),
        (format!("NOT (s.n = {one})"), &["1", "3"]),
        (format!("s.n <> {none}"), &[]),
        (format!("s.n + 0 <> {none}"), &[]),
        (format!("NOT (s.n = {none})"), &[]),
        (format!("NOT (s.n BETWEEN {none} AND 6)"), &[]),
        (format!("(s.n > {none}) IS NULL"), &["1", "2", "3"]),
        (format!("s.n IS DISTINCT FROM {none}"), &["1", "3"]),
        (format!("COALESCE(s.n <> {one}, FALSE)"), &["1", "3"]),
        (format!("NOT COALESCE(s.n = {none}, TRUE)"), &[]),
        (
            format!("CASE WHEN s.n <> {one} THEN 'other' ELSE 'same' END = 'other'"),
            &["1", "3"],
        ),
        (
            "NOT (s.n > 6 AND s.sid IN (SELECT pid FROM pick))".into(),
            &["1", "2"],
        ),
        (
            "NOT (s.n > 6 OR s.sid IN (SELECT pid FROM pick))".into(),
            &[],
        ),
    ] {
        for from in [
            "score s",
            "score s JOIN emp e ON e.id = s.sid",
            "score s LEFT JOIN emp e ON e.id = s.sid",
            "emp e JOIN dep d ON d.did = e.dept JOIN score s ON s.sid = e.id",
        ] {
            let sql = format!("SELECT s.sid FROM {from} WHERE {condition}");
            assert_eq!(sorted(rows(&runtime, &sql)), expected, "{sql}");
        }
    }

    let sql = format!(
        "DELETE FROM score WHERE sid IN          (SELECT s.sid FROM score s JOIN emp e ON e.id = s.sid WHERE NOT (s.n < {one}))"
    );
    rows(&runtime, &sql);
    assert_eq!(rows(&runtime, "SELECT sid FROM score"), ["2"]);
}

#[test]
fn every_kind_of_join_tests_the_condition() {
    let runtime = runtime();
    for (sql, expected) in [
        (
            "emp e LEFT JOIN ev v ON e.id = v.eid WHERE e.id NOT IN (SELECT pid FROM pick)",
            &["bia 2017", "davi null"][..],
        ),
        (
            "emp e LEFT JOIN ev v ON e.id = v.eid WHERE v.bonus NOT IN (SELECT amt FROM pick)",
            &["ana 2016", "bia 2017"],
        ),
        (
            "emp e RIGHT JOIN ev v ON e.id = v.eid WHERE v.bonus NOT IN (SELECT amt FROM pick)",
            &["ana 2016", "bia 2017", "null 2020"],
        ),
        (
            "emp e FULL JOIN ev v ON e.id = v.eid WHERE v.yr = (SELECT MAX(yr) FROM ev)",
            &["null 2020"],
        ),
        (
            "emp e CROSS JOIN ev v WHERE v.yr = 2020 AND e.id NOT IN (SELECT pid FROM pick)",
            &["bia 2020", "davi 2020"],
        ),
        // Without a key every combination of rows is tested.
        (
            "emp e JOIN ev v ON e.id NOT IN (SELECT pid FROM pick) AND v.yr = 2020",
            &["bia 2020", "davi 2020"],
        ),
        (
            "(SELECT id, name FROM emp WHERE id <> 1) e JOIN ev v ON e.id = v.eid WHERE e.id IN (SELECT pid FROM pick)",
            &["caio 2011"],
        ),
    ] {
        let found = sorted(rows(&runtime, &format!("{COLUMNS} FROM {sql}")));
        assert_eq!(found, expected, "{sql}");
    }
    let with = "WITH p AS (SELECT pid FROM pick)";
    let sql = format!("{with} {COLUMNS} FROM {JOINED} WHERE e.id NOT IN (SELECT pid FROM p)");
    assert_eq!(rows(&runtime, &sql), ["bia 2017"], "{sql}");
}

#[test]
fn a_join_with_a_graph_tests_the_condition() {
    let runtime = runtime();
    for sql in [
        "CREATE GRAPH g",
        "INSERT INTO g NODE (label, node_type) VALUES ('n1', 'host')",
        "INSERT INTO g NODE (label, node_type) VALUES ('n2', 'host')",
        "CREATE TABLE hosts (hid TEXT, pid INT)",
        "INSERT INTO hosts (hid, pid) VALUES ('n1', 1), ('n2', 2)",
    ] {
        rows(&runtime, sql);
    }
    let labels = |condition: &str| {
        let sql = format!(
            "FROM hosts h JOIN GRAPH (n:host) ON h.hid = n.label {condition} RETURN n.label"
        );
        let records = runtime.execute_query(&sql)?.result.records;
        let texts = records.iter().map(|record| {
            let mut fields = record.iter_fields().map(|(_, value)| text(Some(value)));
            fields.find(|text| text.starts_with('n')).expect("a label")
        });
        Ok::<_, RedDBError>(sorted(texts.collect()))
    };
    assert_eq!(labels("").unwrap(), ["n1", "n2"]);
    let condition = "WHERE h.pid NOT IN (SELECT pid FROM pick)";
    assert_eq!(labels(condition).unwrap(), ["n2"]);
    let condition = "WHERE h.pid IN (SELECT pid FROM pick WHERE pid = n.weight)";
    let error = labels(condition).expect_err("reads the row of the graph");
    assert!(error.to_string().contains("correlated"), "{error}");
}

#[test]
fn a_selected_or_sorted_subquery_gives_its_value() {
    let runtime = runtime();
    for (item, expected) in [
        ("(SELECT MAX(amt) FROM pick)", ["400", "400", "400", "400"]),
        (
            "v.bonus + (SELECT MIN(amt) FROM pick)",
            ["200", "300", "400", "500"],
        ),
        (
            "CASE WHEN v.bonus > (SELECT MIN(amt) FROM pick) THEN 'more' ELSE 'same' END",
            ["same", "more", "more", "more"],
        ),
        (
            "e.id NOT IN (SELECT pid FROM pick)",
            ["false", "false", "true", "false"],
        ),
        (
            "(SELECT pid FROM nothing)",
            ["null", "null", "null", "null"],
        ),
    ] {
        let sql = format!("SELECT {item} AS x FROM {JOINED} ORDER BY v.bonus");
        assert_eq!(rows(&runtime, &sql), expected, "{sql}");
    }
    let last = "v.bonus = (SELECT MAX(amt) FROM pick) DESC, v.bonus";
    let sql = format!("{COLUMNS} FROM {JOINED} ORDER BY {last}");
    let expected = ["caio 2011", "ana 2011", "ana 2016", "bia 2017"];
    assert_eq!(rows(&runtime, &sql), expected, "{sql}");
}

#[test]
fn a_repeated_join_uses_its_own_values() {
    let runtime = runtime();
    let left_out = |limit: i64| match limit {
        100 => &["ana 2011", "ana 2016", "bia 2017"][..],
        1000 => ALL,
        _ => &["bia 2017"][..],
    };
    let condition = "e.id NOT IN (SELECT pid FROM pick WHERE amt >";
    for limit in [1, 100, 1000, 1, 1000, 100] {
        let sql = format!("{COLUMNS} FROM {JOINED} WHERE {condition} {limit})");
        assert_eq!(sorted(rows(&runtime, &sql)), left_out(limit), "{sql}");
        let sql = format!("{COLUMNS} FROM {JOINED} WHERE v.yr > $1 AND {condition} $2)");
        let params = [Value::Integer(2000), Value::Integer(limit)];
        let found =
            answer(&runtime, &sql, &params).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(sorted(found), left_out(limit), "{sql} with {limit}");
    }
    // The next answer sees a write to the table of the subquery.
    let sql = format!("{COLUMNS} FROM {JOINED} WHERE e.id NOT IN (SELECT pid FROM pick)");
    assert_eq!(rows(&runtime, &sql), ["bia 2017"]);
    rows(&runtime, "INSERT INTO pick (pid, amt) VALUES (2, 1)");
    assert_eq!(rows(&runtime, &sql), [""; 0]);
}

#[test]
fn a_write_uses_the_rows_the_join_selects() {
    let runtime = runtime();
    let selected = format!("SELECT e.id FROM {JOINED} WHERE e.id NOT IN (SELECT pid FROM pick)");
    rows(&runtime, "CREATE TABLE copied (id INT)");
    rows(&runtime, &format!("INSERT INTO copied (id) {selected}"));
    assert_eq!(rows(&runtime, "SELECT id FROM copied"), ["2"]);
    let update = format!("UPDATE emp SET name = 'x' WHERE id IN ({selected})");
    rows(&runtime, &update);
    let names = "SELECT id, name FROM emp ORDER BY id";
    assert_eq!(rows(&runtime, names), ["1 ana", "2 x", "3 caio", "4 davi"]);
    rows(
        &runtime,
        &format!("DELETE FROM emp WHERE id IN ({selected})"),
    );
    assert_eq!(rows(&runtime, names), ["1 ana", "3 caio", "4 davi"]);
}

#[test]
fn a_subquery_that_cannot_run_is_an_error() {
    let runtime = runtime();
    let refused = |sql: &str, reason: &str| {
        let error = answer(&runtime, sql, &[]).expect_err(sql);
        assert!(error.contains(reason), "{sql}: {error}");
    };
    for (condition, reason) in [
        ("e.id = (SELECT pid FROM pick)", "more than one row"),
        ("e.id IN (SELECT pid, amt FROM pick)", "exactly one column"),
        ("e.id NOT IN (SELECT pid FROM missing)", "missing"),
        (
            "e.id NOT IN (SELECT p.pid FROM pick p WHERE p.amt = v.bonus)",
            "correlated",
        ),
        (
            "e.id NOT IN (SELECT pid FROM pick WHERE amt = bonus)",
            "correlated",
        ),
        ("NOT EXISTS (SELECT 1 FROM pick)", ""),
    ] {
        refused(
            &format!("{COLUMNS} FROM {JOINED} WHERE {condition}"),
            reason,
        );
    }
    for sql in [
        "SELECT e.name FROM emp e LEFT JOIN ev v ON e.id = v.eid AND e.id NOT IN (SELECT pid FROM pick)",
        "SELECT e.name, COUNT(*) AS c FROM emp e JOIN ev v ON e.id = v.eid GROUP BY e.name HAVING COUNT(*) > (SELECT COUNT(*) FROM nothing)",
        "SELECT e.name, (SELECT p.amt FROM pick p WHERE p.pid = e.id) AS x FROM emp e JOIN ev v ON e.id = v.eid",
    ] {
        refused(sql, "");
    }
}

#[test]
fn a_column_of_the_outer_row_is_refused_at_every_depth() {
    let runtime = runtime();
    for condition in [
        "e.id NOT IN (SELECT p.pid FROM pick p WHERE p.pid IN (SELECT x.eid FROM ev x WHERE x.eid = e.id))",
        "e.id NOT IN (SELECT p.pid FROM pick p WHERE p.pid IN (SELECT x.eid FROM ev x WHERE dept >= 10))",
        "e.id NOT IN (SELECT p.pid FROM pick p WHERE EXISTS (SELECT 1 FROM ev x WHERE x.eid = e.id))",
        "e.id NOT IN (SELECT p.pid FROM pick p JOIN ev x ON x.eid = e.id)",
        "e.id NOT IN (SELECT p.pid FROM pick p JOIN ev x ON p.pid = x.eid WHERE dept >= 10)",
        "e.id NOT IN (SELECT p.pid FROM pick p JOIN ev x ON p.pid = x.eid ORDER BY e.id)",
        "e.id NOT IN (SELECT p.pid FROM pick p JOIN ev x ON p.pid = x.eid GROUP BY p.pid HAVING MAX(x.yr) > e.dept)",
        "e.id NOT IN (SELECT q.pid FROM (SELECT p.pid FROM pick p WHERE p.pid = e.id) q)",
        "e.id NOT IN (SELECT q.pid FROM (SELECT p.pid FROM pick p WHERE dept >= 10) q)",
        "e.id NOT IN (SELECT pid FROM (SELECT pid FROM pick) q WHERE dept >= 10)",
        "e.id NOT IN (SELECT pid FROM (SELECT pid, COUNT(*) FROM pick GROUP BY pid) q WHERE dept >= 10)",
        "e.id NOT IN (SELECT pid FROM (SELECT pid, pid + 1 FROM pick) q WHERE dept >= 10)",
        "e.id NOT IN (SELECT pid FROM pick WHERE pid = e.id UNION SELECT pid FROM pick)",
        "e.id NOT IN (SELECT pid FROM v_pick WHERE dept >= 10)",
        "e.id = (SELECT p.pid FROM pick p ORDER BY e.id LIMIT 1)",
        "e.id = (SELECT pid FROM pick ORDER BY dept LIMIT 1)",
    ] {
        let joined = format!("SELECT e.id FROM {JOINED} WHERE {condition}");
        for sql in [
            format!("SELECT e.id FROM emp e WHERE {condition}"),
            format!("DELETE FROM emp WHERE id IN ({joined})"),
            joined,
        ] {
            let error = answer(&runtime, &sql, &[]).expect_err(&sql);
            assert!(error.contains("correlated"), "{sql}: {error}");
        }
    }
    let kept = "SELECT id FROM emp ORDER BY id";
    assert_eq!(rows(&runtime, kept), ["1", "2", "3", "4"]);

    // These read only their own tables. Each one gives id 3.
    for select in [
        "SELECT id FROM emp WHERE dept = 20",
        "SELECT pid AS dept FROM pick WHERE amt > 100 ORDER BY dept",
        "SELECT p.pid FROM pick p WHERE p.pid IN (SELECT eid FROM ev WHERE bonus > 300)",
        "SELECT p.pid FROM pick p JOIN ev x ON p.pid = x.eid WHERE bonus > 300",
        "SELECT pid FROM (SELECT * FROM pick) q WHERE amt > 100",
        "SELECT id FROM (SELECT pid AS id FROM pick) q WHERE id > 1",
        "SELECT pid FROM (SELECT pid, amt + 1 FROM pick) q WHERE pid > 1",
        "SELECT pid FROM v_pick WHERE pid > 1",
    ] {
        for from in ["emp e", JOINED] {
            let sql = format!("SELECT e.id FROM {from} WHERE e.id IN ({select})");
            assert_eq!(rows(&runtime, &sql), ["3"], "{sql}");
        }
    }
}

#[test]
fn a_view_and_a_prepared_statement_with_such_a_join_run_the_subquery() {
    let runtime = runtime();
    let left_out = format!("SELECT e.id FROM {JOINED} WHERE e.id NOT IN (SELECT pid FROM pick");
    rows(
        &runtime,
        &format!("CREATE VIEW v_left_out AS {left_out} WHERE amt > 0)"),
    );
    assert_eq!(rows(&runtime, "SELECT * FROM v_left_out"), ["2"]);

    let registry = PreparedRegistry::new();
    let run = |sql: &str, value: i64| {
        let prepared = registry.prepare(&runtime, sql).expect(sql);
        let values = vec![ParamValue::Int64(value)];
        QueryRequestExecutor::new(&runtime, &registry)
            .execute(QueryRequest::prepared(prepared.id, values))
            .expect(sql)
            .result
            .records
            .len()
    };
    let select = format!("{left_out} WHERE amt > $1)");
    for (value, found) in [(0, 1), (100, 3), (1000, 4), (0, 1)] {
        assert_eq!(run(&select, value), found, "{value}");
    }
    run(&format!("DELETE FROM emp WHERE id IN ({select})"), 0);
    let kept = "SELECT id FROM emp ORDER BY id";
    assert_eq!(rows(&runtime, kept), ["1", "3", "4"]);

    rows(&runtime, "DELETE FROM pick WHERE pid = 3");
    rows(
        &runtime,
        "DELETE FROM emp WHERE id IN (SELECT id FROM v_left_out)",
    );
    assert_eq!(rows(&runtime, kept), ["1", "4"]);
}

#[test]
fn a_joined_view_or_cte_runs_its_own_subqueries() {
    let runtime = runtime();
    // MAX(did) is 30. The employees 1 and 3 are in `pick`.
    let top = "SELECT eid, (SELECT MAX(did) FROM dep) AS top FROM ev";
    let picked = "SELECT eid FROM ev WHERE eid IN (SELECT pid FROM pick)";
    rows(&runtime, &format!("CREATE VIEW v_top AS {top}"));
    rows(&runtime, &format!("CREATE VIEW v_picked AS {picked}"));

    let everyone = ["1", "1", "2", "3"];
    let cases: [(&str, &[&str]); 10] = [
        ("SELECT e.id FROM emp e JOIN v_top y ON e.id = y.eid", &everyone),
        ("SELECT e.id FROM v_top y JOIN emp e ON y.eid = e.id", &everyone),
        (
            "SELECT e.id FROM emp e LEFT JOIN v_top y ON e.id = y.eid",
            &["1", "1", "2", "3", "4"],
        ),
        ("SELECT e.id FROM emp e JOIN v_top y ON e.dept = y.top", &["4"; 5]),
        (
            "SELECT e.id FROM emp e JOIN v_top y ON e.id = y.eid JOIN dep d ON d.did = e.dept",
            &everyone,
        ),
        (
            "SELECT e.id FROM emp e JOIN v_picked y ON e.id = y.eid",
            &["1", "1", "3"],
        ),
        (
            "SELECT e.id FROM v_picked y JOIN emp e ON y.eid = e.id",
            &["1", "1", "3"],
        ),
        (
            "SELECT e.id FROM emp e JOIN v_picked y ON e.id = y.eid WHERE e.id > 1",
            &["3"],
        ),
        (
            "WITH c AS (SELECT eid, (SELECT MAX(did) FROM dep) AS top FROM ev)              SELECT e.id FROM emp e JOIN c ON e.id = c.eid",
            &everyone,
        ),
        (
            "WITH c AS (SELECT eid FROM ev WHERE eid IN (SELECT pid FROM pick))              SELECT e.id FROM emp e JOIN c ON e.id = c.eid",
            &["1", "1", "3"],
        ),
    ];
    for (sql, expected) in cases {
        assert_eq!(sorted(rows(&runtime, sql)), expected, "{sql}");
    }
}

/// A nested SELECT with EXISTS kept no row, so NOT IN accepted every row of a
/// JOIN (B-425).
#[test]
fn exists_in_a_nested_select_picks_its_rows() {
    let nested = "SELECT pid FROM pick WHERE EXISTS (SELECT 1 FROM dep)";
    let own_row = "SELECT pid FROM pick WHERE EXISTS (SELECT 1 FROM ev WHERE ev.eid = pick.pid)";
    let no_match = "SELECT pid FROM pick WHERE NOT EXISTS (SELECT 1 FROM nothing)";
    let joined = format!("SELECT e.id FROM {JOINED} WHERE e.id NOT IN");
    let runtime_with_view = || {
        let runtime = runtime();
        rows(&runtime, &format!("CREATE VIEW v_exists AS {own_row}"));
        runtime
    };
    let runtime = runtime_with_view();
    for sql in [
        format!("SELECT pid FROM ({own_row}) q"),
        format!("WITH q AS ({own_row}) SELECT pid FROM q"),
        "SELECT * FROM v_exists".to_string(),
        "SELECT e.id FROM emp e JOIN v_exists y ON e.id = y.pid".to_string(),
        "SELECT e.id FROM v_exists y JOIN emp e ON y.pid = e.id".to_string(),
    ] {
        assert_eq!(sorted(rows(&runtime, &sql)), ["1", "3"], "{sql}");
    }
    for keep in [nested, own_row, no_match, "SELECT pid FROM v_exists"] {
        let sql = format!("{joined} ({keep})");
        assert_eq!(rows(&runtime, &sql), ["2"], "{sql}");
        for (write, read, left) in [
            (
                format!("DELETE FROM emp WHERE id NOT IN ({keep})"),
                "SELECT id FROM emp",
                &["1", "3"][..],
            ),
            (
                format!("DELETE FROM emp WHERE id IN ({joined} ({keep}))"),
                "SELECT id FROM emp",
                &["1", "3", "4"],
            ),
            (
                format!("UPDATE emp SET dept = 0 WHERE id IN ({joined} ({keep}))"),
                "SELECT id FROM emp WHERE dept = 0",
                &["2"],
            ),
            (
                format!("INSERT INTO nothing (pid) {joined} ({keep})"),
                "SELECT pid FROM nothing",
                &["2"],
            ),
        ] {
            let runtime = runtime_with_view();
            rows(&runtime, &write);
            assert_eq!(sorted(rows(&runtime, read)), left, "{write}");
        }
    }
    let outer = "SELECT id FROM emp WHERE EXISTS (SELECT 1 FROM ev WHERE ev.eid = emp.id)";
    assert_eq!(sorted(rows(&runtime, outer)), ["1", "2", "3"]);
    let unused = "DELETE FROM emp WHERE NOT EXISTS (SELECT 1 FROM ev WHERE ev.eid = emp.id)";
    rows(&runtime, unused);
    assert_eq!(
        sorted(rows(&runtime, "SELECT id FROM emp")),
        ["1", "2", "3"]
    );
}

#[test]
fn an_update_does_not_store_a_value_without_its_subquery() {
    let runtime = runtime();
    rows(
        &runtime,
        "CREATE TABLE seen (id INT PRIMARY KEY, name TEXT)",
    );
    rows(&runtime, "INSERT INTO seen (id, name) VALUES (1, 'ana')");
    for sql in [
        "UPDATE seen SET name = CASE WHEN id IN (SELECT pid FROM pick) THEN 'yes' ELSE 'no' END",
        "UPDATE seen SET name = (SELECT MAX(city) FROM dep)",
        "INSERT INTO seen (id, name) VALUES (1, 'bia') ON CONFLICT (id) DO UPDATE SET name = CASE WHEN id IN (SELECT pid FROM pick) THEN 'yes' ELSE 'no' END",
    ] {
        let error = answer(&runtime, sql, &[]).expect_err(sql);
        assert!(error.contains("SET name uses a subquery"), "{sql}: {error}");
        assert_eq!(rows(&runtime, "SELECT id, name FROM seen"), ["1 ana"], "{sql}");
    }
}
