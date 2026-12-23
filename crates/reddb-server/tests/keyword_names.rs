//! A field may have the name of a keyword, such as `key`. Without quotes, an
//! index must find the same field that a condition finds.

use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_server::{RedDBOptions, RedDBRuntime};

const FORMS: [&str; 3] = ["key", "KEY", "\"key\""];

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) -> Vec<UnifiedRecord> {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
}

/// The statements that make a collection `t` and add a row, for a table and
/// for documents.
fn shapes() -> [(&'static str, fn(i64, &str) -> String); 2] {
    [
        ("CREATE TABLE t (no INT, \"key\" TEXT)", |no, key| {
            format!("INSERT INTO t (no, \"key\") VALUES ({no}, '{key}')")
        }),
        ("CREATE DOCUMENT t", |no, key| {
            format!("INSERT INTO t DOCUMENT VALUES ({{\"no\":{no},\"key\":\"{key}\"}})")
        }),
    ]
}

#[test]
fn a_unique_index_on_a_keyword_name_refuses_duplicates() {
    for (create, insert) in shapes() {
        for form in FORMS {
            let runtime = runtime();
            run(&runtime, create);
            run(
                &runtime,
                &format!("CREATE UNIQUE INDEX i ON t ({form}) USING HASH"),
            );
            run(&runtime, &insert(1, "a"));
            assert!(
                runtime.execute_query(&insert(2, "a")).is_err(),
                "{create}, {form}: a duplicate was stored"
            );
            run(&runtime, &insert(3, "b"));
            for target in FORMS {
                run(
                    &runtime,
                    &format!("{} ON CONFLICT ({target}) DO NOTHING", insert(4, "a")),
                );
            }
            assert_eq!(
                run(&runtime, "SELECT no FROM t").len(),
                2,
                "{create}, {form}"
            );
        }
    }
}

#[test]
fn a_unique_index_is_refused_while_there_are_duplicates() {
    for (create, insert) in shapes() {
        for form in FORMS {
            let runtime = runtime();
            run(&runtime, create);
            run(&runtime, &insert(1, "a"));
            run(&runtime, &insert(2, "a"));
            let sql = format!("CREATE UNIQUE INDEX i ON t ({form}) USING HASH");
            let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
            assert!(
                error.contains("share the same (key) key"),
                "{create}: {error}"
            );
        }
    }
}

#[test]
fn a_quoted_name_keeps_its_letters() {
    let runtime = runtime();
    run(&runtime, "CREATE DOCUMENT t");
    run(&runtime, "CREATE UNIQUE INDEX i ON t (\"KEY\") USING HASH");
    let insert = |no: i64, name: &str| {
        format!("INSERT INTO t DOCUMENT VALUES ({{\"no\":{no},\"{name}\":\"a\"}})")
    };
    run(&runtime, &insert(1, "KEY"));
    run(&runtime, &insert(2, "key"));
    run(&runtime, &insert(3, "key"));
    assert!(runtime.execute_query(&insert(4, "KEY")).is_err());
}

#[test]
fn kv_list_shows_the_entries_of_a_keyword_name() {
    let runtime = runtime();
    for name in ["k", "key", "code"] {
        run(&runtime, &format!("KV PUT {name}.a = 'one'"));
        run(&runtime, &format!("KV PUT {name}.b = 'two'"));
        assert_eq!(run(&runtime, &format!("KV LIST {name}")).len(), 2, "{name}");
    }
}
