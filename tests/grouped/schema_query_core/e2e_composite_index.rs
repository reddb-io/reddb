use crate::runtime_ext::RuntimeTestExt;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn open_runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn selected_ids(result: &reddb::runtime::RuntimeQueryResult) -> Vec<i64> {
    let mut ids = result
        .result
        .records
        .iter()
        .map(|record| match record.get("id") {
            Some(Value::Integer(id)) => *id,
            other => panic!("expected integer id, got {other:?}"),
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

fn assert_uses_index(rt: &RedDBRuntime, query: &str, expected_index: &str) {
    let explain = rt.explain_query(query).expect("query should explain");
    let mut nodes = vec![&explain.logical_plan.root];
    let mut observed = Vec::new();
    while let Some(node) = nodes.pop() {
        observed.push((node.operator.as_str(), node.details.get("index")));
        if node.operator == "index_seek"
            && node.details.get("index").map(String::as_str) == Some(expected_index)
        {
            return;
        }
        nodes.extend(&node.children);
    }
    panic!("expected index_seek on {expected_index}, got {observed:?}");
}

#[test]
fn composite_index_matches_and_eq_range() {
    let rt = open_runtime();
    rt.exec("CREATE TABLE users (id INT, city TEXT, age INT, score FLOAT)");
    rt.exec("CREATE INDEX idx_city_age ON users (city, age) USING BTREE");

    let cities = ["NYC", "LA", "CHI", "HOU", "PHX"];
    for i in 0..500 {
        let city = cities[i % cities.len()];
        let age = 18 + (i % 50);
        rt.exec(&format!(
            "INSERT INTO users (id, city, age, score) VALUES ({i}, '{city}', {age}, 0.0)"
        ));
    }
    let q = "SELECT * FROM users WHERE city = 'NYC' AND age BETWEEN 20 AND 40";
    let r = rt.exec(q);
    let expected = (0..500)
        .filter(|i| i % cities.len() == 0 && (20..=40).contains(&(18 + (i % 50))))
        .map(|i| i64::try_from(i).expect("fixture id fits i64"))
        .collect::<Vec<_>>();
    assert_eq!(selected_ids(&r), expected);
    assert_uses_index(&rt, q, "idx_city_age");
}

#[test]
fn composite_index_matches_and_eq_gt() {
    let rt = open_runtime();
    rt.exec("CREATE TABLE users (id INT, city TEXT, age INT)");
    rt.exec("CREATE INDEX idx_city_age ON users (city, age) USING BTREE");

    let cities = ["NYC", "LA", "CHI"];
    for i in 0..300 {
        let city = cities[i % cities.len()];
        let age = 18 + (i % 40);
        rt.exec(&format!(
            "INSERT INTO users (id, city, age) VALUES ({i}, '{city}', {age})"
        ));
    }
    let q = "SELECT * FROM users WHERE city = 'NYC' AND age > 30";
    let r = rt.exec(q);
    let expected = (0..300)
        .filter(|i| i % cities.len() == 0 && 18 + (i % 40) > 30)
        .map(|i| i64::try_from(i).expect("fixture id fits i64"))
        .collect::<Vec<_>>();
    assert_eq!(selected_ids(&r), expected);
    assert_uses_index(&rt, q, "idx_city_age");
}

#[test]
fn composite_returns_same_rows_as_no_index_baseline() {
    let rt_comp = open_runtime();
    rt_comp.exec("CREATE TABLE t (id INT, city TEXT, age INT)");
    rt_comp.exec("CREATE INDEX idx_city_age ON t (city, age) USING BTREE");
    let rt_plain = open_runtime();
    rt_plain.exec("CREATE TABLE t (id INT, city TEXT, age INT)");

    let cities = ["NYC", "LA"];
    for i in 0..200 {
        let city = cities[i % cities.len()];
        let age = 18 + (i % 30);
        let sql = format!("INSERT INTO t (id, city, age) VALUES ({i}, '{city}', {age})");
        rt_comp.exec(&sql);
        rt_plain.exec(&sql);
    }
    let q = "SELECT * FROM t WHERE city = 'NYC' AND age BETWEEN 22 AND 35";
    let r_comp = rt_comp.exec(q);
    let r_plain = rt_plain.exec(q);
    let expected = (0..200)
        .filter(|i| i % cities.len() == 0 && (22..=35).contains(&(18 + (i % 30))))
        .map(|i| i64::try_from(i).expect("fixture id fits i64"))
        .collect::<Vec<_>>();
    assert_eq!(selected_ids(&r_comp), expected);
    assert_eq!(selected_ids(&r_comp), selected_ids(&r_plain));
    assert_uses_index(&rt_comp, q, "idx_city_age");
}
