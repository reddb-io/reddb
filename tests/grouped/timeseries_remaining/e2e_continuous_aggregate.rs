use crate::runtime_ext::{rt, RuntimeTestExt};
use reddb::application::ExecuteQueryInput;
use reddb_types::Value;

#[test]
fn register_then_list_surfaces_aggregate() {
    let rt = rt();
    let q = &rt;
    q.execute(ExecuteQueryInput {
        query: "SELECT CA_REGISTER('five_min_load', 'metrics', '5m', \
                'avg_load', 'avg', 'load') AS ok"
            .into(),
    })
    .expect("");

    let r = q.exec("SELECT CA_LIST() AS names");
    let names = r.result.records[0].get("names").expect("");
    match names {
        Value::Array(items) => {
            assert_eq!(items.len(), 1);
            assert!(matches!(&items[0], Value::Text(s) if s.as_ref() == "five_min_load"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn state_returns_initial_watermark() {
    let rt = rt();
    let q = &rt;
    q.exec("SELECT CA_REGISTER('ca1', 'metrics', '1h', 'c', 'count', 'v') AS ok");

    let r = q.exec("SELECT CA_STATE('ca1') AS st");
    let st = r.result.records[0].get("st").expect("");
    match st {
        Value::Text(s) => {
            assert!(s.contains("last_refreshed_bucket_ns") && s.contains("bucket_count"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn drop_removes_aggregate_from_list() {
    let rt = rt();
    let q = &rt;
    q.exec("SELECT CA_REGISTER('ca2', 'metrics', '1m', 'c', 'sum', 'v') AS ok");
    q.exec("SELECT CA_DROP('ca2') AS ok");
    let r = q.exec("SELECT CA_LIST() AS names");
    let names = r.result.records[0].get("names").expect("");
    match names {
        Value::Array(items) => assert!(items.is_empty()),
        other => panic!("{other:?}"),
    }
}

#[test]
fn refresh_absorbs_rows_and_query_returns_aggregate() {
    let rt = rt();
    let q = &rt;
    q.exec("CREATE TABLE metrics (ts BIGINT, load DOUBLE)");
    q.exec("INSERT INTO metrics (ts, load) VALUES (1000000000, 10.0)");
    q.exec("INSERT INTO metrics (ts, load) VALUES (2000000000, 20.0)");
    q.execute(ExecuteQueryInput {
        query: "SELECT CA_REGISTER('avg_load', 'metrics', '5s', \
                'avg_load', 'avg', 'load', '0s', '365d') AS ok"
            .into(),
    })
    .expect("");
    let now_ns: i64 = 3_600_000_000_000;
    let r = q.exec(&format!(
        "SELECT CA_REFRESH('avg_load', {now_ns}) AS absorbed"
    ));
    let absorbed = r.result.records[0].get("absorbed").expect("");
    assert!(matches!(absorbed, Value::Integer(n) if *n >= 2));
    let r = q.exec("SELECT CA_QUERY('avg_load', 0, 'avg_load') AS v");
    let v = r.result.records[0].get("v").expect("");
    match v {
        Value::Float(f) => assert!((*f - 15.0).abs() < 0.01),
        other => panic!("{other:?}"),
    }
}

#[test]
fn state_returns_null_for_unknown() {
    let rt = rt();
    let q = &rt;
    let r = q.exec("SELECT CA_STATE('no_such_aggregate') AS st");
    let st = r.result.records[0].get("st").expect("");
    assert!(matches!(st, Value::Null));
}
