use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{RedDBOptions, RedDBRuntime};

#[test]
fn persistent_reopen_restores_indexed_query_results() {
    let dir = support::temp_data_dir("e2e-idx-replay");
    let path = dir.join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.exec("CREATE TABLE users (id INT, age INT, city TEXT)");
        for i in 0..50u32 {
            rt.exec(&format!(
                "INSERT INTO users (id, age, city) VALUES ({i}, {}, 'NYC')",
                20 + (i % 10)
            ));
        }
        rt.exec("CREATE INDEX idx_city ON users (city) USING HASH");
        rt.exec("CREATE INDEX idx_age ON users (age) USING BTREE");

        let pre = rt.exec("SELECT * FROM users WHERE city = 'NYC'");
        assert_eq!(pre.result.records.len(), 50);
    }

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    let total = rt.exec("SELECT * FROM users");
    assert_eq!(total.result.records.len(), 50);

    let post = rt.exec("SELECT * FROM users WHERE city = 'NYC'");
    assert_eq!(post.result.records.len(), 50);

    let range = rt.exec("SELECT * FROM users WHERE age >= 25");
    assert_eq!(range.result.records.len(), 25);
    let explain = rt.exec("EXPLAIN SELECT * FROM users WHERE city = 'NYC'");
    let plan_text = explain
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("op") {
            Some(reddb_types::Value::Text(t)) => Some(t.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(",");
    assert!(plan_text.contains("index_seek") || plan_text.contains("hash_index"));
}
