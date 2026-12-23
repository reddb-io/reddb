//! Aggregates of `CA_REGISTER` and models of `MODEL_REGISTER` after a restart.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn scalar(runtime: &RedDBRuntime, call: &str) -> Value {
    let sql = format!("SELECT {call} AS v");
    let result = runtime.execute_query(&sql).expect(&sql).result;
    result.records[0].get("v").cloned().unwrap_or(Value::Null)
}

fn names(runtime: &RedDBRuntime, call: &str) -> Vec<String> {
    let Value::Array(items) = scalar(runtime, call) else {
        panic!("{call} is not a list");
    };
    let name = |item: &Value| item.as_text().expect("a name").to_string();
    let mut names: Vec<String> = items.iter().map(name).collect();
    names.sort();
    names
}

/// A model that gives `class` when the first feature is the larger one.
fn model(class: usize) -> String {
    let rows = ["[5.0,-5.0]", "[-5.0,5.0]"];
    format!(
        "MODEL_REGISTER('side', 'logreg', '{{\"lr\":0.1,\"l2\":0.0,\"epochs\":1,\"shuffle_seed\":1,\
         \"num_features\":2,\"num_classes\":2,\"samples_seen\":1,\"weights\":[{},{}],\
         \"biases\":[0.0,0.0]}}')",
        rows[class],
        rows[1 - class]
    )
}

#[test]
fn registrations_are_there_after_a_restart() {
    for checkpoint in [false, true] {
        let dir = tempfile::tempdir().expect("folder");
        let open = || {
            let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
            RedDBRuntime::with_options(options).expect("runtime")
        };
        let stop = |runtime: RedDBRuntime| {
            if checkpoint {
                runtime.checkpoint().expect("checkpoint");
            }
            drop(runtime);
        };
        let register = |runtime: &RedDBRuntime, name: &str, kind: &str| {
            let call = format!("CA_REGISTER('{name}', 'cpu', '5m', 'v', '{kind}', 'load')");
            assert_eq!(scalar(runtime, &call), Value::Boolean(true));
        };
        let class = "ML_CLASSIFY('side', [3.0, 0.1])";

        let runtime = open();
        for sql in [
            "CREATE TABLE cpu (id INT, ts BIGINT, load FLOAT)",
            "INSERT INTO cpu (id, ts, load) VALUES (1, 5000000000, 10.0), (2, 65000000000, 20.0)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        register(&runtime, "one", "avg");
        register(&runtime, "gone", "sum");
        register(&runtime, "changed", "min");
        register(&runtime, "changed", "max");
        scalar(&runtime, "CA_DROP('gone')");
        scalar(&runtime, &model(0));
        assert_eq!(scalar(&runtime, &model(1)), Value::Integer(2));
        assert_eq!(scalar(&runtime, class), Value::Integer(1));
        stop(runtime);

        // Twice, because the second start reads what the first one kept.
        for start in 1..=2 {
            let runtime = open();
            let case = format!("checkpoint {checkpoint}, start {start}");
            assert_eq!(names(&runtime, "CA_LIST()"), ["changed", "one"], "{case}");
            assert_eq!(names(&runtime, "LIST_MODELS()"), ["side"], "{case}");
            assert_eq!(scalar(&runtime, class), Value::Integer(1), "{case}");
            // The results are not stored, so a refresh has to come first.
            for (name, value) in [("one", 15.0), ("changed", 20.0)] {
                let query = format!("CA_QUERY('{name}', 0, 'v')");
                assert_eq!(scalar(&runtime, &query), Value::Null, "{case}");
                let refresh = format!("CA_REFRESH('{name}', 600000000000)");
                assert_eq!(scalar(&runtime, &refresh), Value::Integer(2), "{case}");
                assert_eq!(scalar(&runtime, &query), Value::Float(value), "{case}");
            }
            stop(runtime);
        }

        let runtime = open();
        assert_eq!(scalar(&runtime, &model(0)), Value::Integer(3));
        scalar(&runtime, "CA_DROP('one')");
        stop(runtime);
        let runtime = open();
        assert_eq!(names(&runtime, "CA_LIST()"), ["changed"]);
        assert_eq!(scalar(&runtime, class), Value::Integer(0));
        scalar(&runtime, "MODEL_DROP('side')");
        stop(runtime);
        let runtime = open();
        assert_eq!(names(&runtime, "LIST_MODELS()"), Vec::<String>::new());
        assert_eq!(scalar(&runtime, class), Value::Null);
    }
}

/// The list holds what the user passed to the functions, so it is not a setting
/// that `SHOW CONFIG` prints.
#[test]
fn registrations_are_no_settings() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    scalar(&runtime, &model(0));
    let settings = runtime.execute_query("SHOW CONFIG").expect("settings");
    let settings = format!("{:?}", settings.result.records);
    assert!(!settings.contains("num_features"), "{settings}");
}
