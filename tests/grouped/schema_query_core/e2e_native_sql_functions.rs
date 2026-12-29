//! Public-SQL contracts for every function in the native typed catalog.
//!
//! Pure functions use compact table-driven cases. Stateful and contextual
//! functions keep scenario assertions so the test checks behaviour, not just
//! that a function name parses. The catalog gate at the bottom makes adding a
//! function without adding a public SQL journey a test failure.

use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use reddb::auth::Role;
use reddb::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
};
use reddb::RedDBRuntime;
use reddb_types::function_catalog::FUNCTION_CATALOG;
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("in-memory runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"))
}

fn scalar(rt: &RedDBRuntime, sql: &str) -> Value {
    let result = exec(rt, sql);
    assert_eq!(result.result.records.len(), 1, "{sql}");
    result.result.records[0]
        .get("value")
        .unwrap_or_else(|| panic!("missing value column for {sql}: {result:?}"))
        .clone()
}

fn assert_float(actual: &Value, expected: f64, sql: &str) {
    let Value::Float(actual) = actual else {
        panic!("expected float {expected} for {sql}, got {actual:?}");
    };
    assert!(
        (actual - expected).abs() < 1e-12,
        "expected {expected} for {sql}, got {actual}"
    );
}

#[rustfmt::skip]
macro_rules! exact_function_cases {
    ($case:ident) => {
        $case!("ASCII", "SELECT ASCII('Red') AS value", Value::Integer(82));
        $case!("CHR", "SELECT CHR(82) AS value", Value::text("R"));
        $case!("SPLIT_PART", "SELECT SPLIT_PART('red.db', '.', 2) AS value", Value::text("db"));
        $case!("STRPOS", "SELECT STRPOS('abc', 'b') AS value", Value::Integer(2));
        $case!("STARTS_WITH", "SELECT STARTS_WITH('reddb', 'red') AS value", Value::Boolean(true));
        $case!("TRANSLATE", "SELECT TRANSLATE('red', 'rd', 'bd') AS value", Value::text("bed"));
        $case!("REGEXP_LIKE", "SELECT REGEXP_LIKE('abc', '^a') AS value", Value::Boolean(true));
        $case!("LEAST", "SELECT LEAST(3, 9, 1) AS value", Value::Integer(1));
        $case!("GREATEST", "SELECT GREATEST(3, 9, 1) AS value", Value::Integer(9));
        $case!("NULLIF", "SELECT NULLIF(3, 3) AS value", Value::Null);
        $case!("CARDINALITY", "SELECT CARDINALITY(ARRAY[1, 2]) AS value", Value::Integer(2));
        $case!("ARRAY_LENGTH", "SELECT ARRAY_LENGTH(ARRAY[1, 2], 1) AS value", Value::Integer(2));
        $case!("DATE_TRUNC", "SELECT DATE_TRUNC('day', CAST('1970-01-02T03:04:05Z' AS TIMESTAMPTZ)) AS value", Value::TimestampMs(86_400_000));
        $case!("EXTRACT", "SELECT EXTRACT(EPOCH FROM CAST('1970-01-02' AS DATE)) AS value", Value::DecimalText("86400".into()));
        $case!("UPPER", "SELECT UPPER('RedDB') AS value", Value::text("REDDB"));
        $case!(
            "CRON",
            "SELECT CRON('0 9 * * *', 'UTC') AS value",
            Value::Cron(std::sync::Arc::new(
                reddb_types::CronSchedule::new("0 9 * * *", "UTC").expect("schedule")
            ))
        );
        $case!(
            "CRON_NEXT",
            "SELECT CRON_NEXT(CRON('0 9 * * *', 'UTC'), CAST('2026-11-27T12:00:00Z' AS TIMESTAMPTZ)) AS value",
            Value::TimestampMs(1_795_856_400_000)
        );
        $case!(
            "CRON_OVERLAPS",
            "SELECT CRON_OVERLAPS(CRON('0 9 * * *', 'UTC'), CAST('2026-11-27T12:00:00Z' AS TIMESTAMPTZ), CAST('2026-11-28T12:00:00Z' AS TIMESTAMPTZ)) AS value",
            Value::Boolean(true)
        );
        $case!("LOWER", "SELECT LOWER('RedDB') AS value", Value::text("reddb"));
        $case!("LENGTH", "SELECT LENGTH('é') AS value", Value::Integer(1));
        $case!("CHAR_LENGTH", "SELECT CHAR_LENGTH('é') AS value", Value::Integer(1));
        $case!("CHARACTER_LENGTH", "SELECT CHARACTER_LENGTH('é') AS value", Value::Integer(1));
        $case!("OCTET_LENGTH", "SELECT OCTET_LENGTH('é') AS value", Value::Integer(2));
        $case!("BIT_LENGTH", "SELECT BIT_LENGTH('é') AS value", Value::Integer(16));
        $case!("SUBSTRING", "SELECT SUBSTRING('abcdef', 2, 3) AS value", Value::text("bcd"));
        $case!("SUBSTR", "SELECT SUBSTR('abcdef', 2, 3) AS value", Value::text("bcd"));
        $case!("POSITION", "SELECT POSITION('db', 'reddb') AS value", Value::Integer(4));
        $case!("TRIM", "SELECT TRIM('  red  ') AS value", Value::text("red"));
        $case!("LTRIM", "SELECT LTRIM('xxred', 'x') AS value", Value::text("red"));
        $case!("RTRIM", "SELECT RTRIM('redxx', 'x') AS value", Value::text("red"));
        $case!("BTRIM", "SELECT BTRIM('xxredxx', 'x') AS value", Value::text("red"));
        $case!("CONCAT", "SELECT CONCAT('red', NULL, 'db') AS value", Value::text("reddb"));
        $case!("CONCAT_WS", "SELECT CONCAT_WS('-', 'red', NULL, 'db') AS value", Value::text("red-db"));
        $case!("REVERSE", "SELECT REVERSE('RedDB') AS value", Value::text("BDdeR"));
        $case!("LEFT", "SELECT LEFT('reddb', 3) AS value", Value::text("red"));
        $case!("RIGHT", "SELECT RIGHT('reddb', 2) AS value", Value::text("db"));
        $case!("QUOTE_LITERAL", "SELECT QUOTE_LITERAL('O''Reilly') AS value", Value::text("'O''Reilly'"));
        $case!("COALESCE", "SELECT COALESCE(NULL, 'fallback') AS value", Value::text("fallback"));
        $case!("ABS", "SELECT ABS(-7) AS value", Value::Integer(7));
        $case!("TIME_BUCKET", "SELECT TIME_BUCKET('5s', 7000000000) AS value", Value::UnsignedInteger(5_000_000_000));
        $case!("MONEY", "SELECT MONEY('USD 12.34') AS value", Value::money("USD", 1_234, 2));
        $case!("MONEY_ASSET", "SELECT MONEY_ASSET(MONEY('USD 12.34')) AS value", Value::AssetCode("USD".to_string()));
        $case!("MONEY_MINOR", "SELECT MONEY_MINOR(MONEY('USD 12.34')) AS value", Value::BigInt(1_234));
        $case!("MONEY_SCALE", "SELECT MONEY_SCALE(MONEY('USD 12.34')) AS value", Value::Integer(2));
        $case!("TEMPERATURE", "SELECT TEMPERATURE('20 C') AS value", Value::Temperature(reddb_types::Temperature::new(20, 0, reddb_types::TemperatureUnit::Celsius).expect("valid temperature")));
        $case!("TEMPERATURE_UNIT", "SELECT TEMPERATURE_UNIT(TEMPERATURE('20 C')) AS value", Value::text("C"));
        $case!("JSON_PARSE", "SELECT JSON_PARSE('{\"a\":1}') AS value", Value::Json(br#"{"a":1}"#.to_vec()));
        $case!("JSON_EXTRACT", "SELECT JSON_EXTRACT('{\"a\":\"x\"}', '$.a') AS value", Value::text("\"x\""));
        $case!("JSON_EXTRACT_TEXT", "SELECT JSON_EXTRACT_TEXT('{\"a\":\"x\"}', '$.a') AS value", Value::text("x"));
        $case!("CONTAINS", "SELECT CONTAINS('{\"tags\":[\"red\",\"db\"]}', 'db') AS value", Value::Boolean(true));
        $case!("JSON_SET", "SELECT JSON_SET('{\"a\":1}', '$.b', 'x') AS value", Value::Json(br#"{"a":1,"b":"x"}"#.to_vec()));
        $case!("JSON_ARRAY_LENGTH", "SELECT JSON_ARRAY_LENGTH('[1,2,3]') AS value", Value::Integer(3));
        $case!("JSON_TYPEOF", "SELECT JSON_TYPEOF('{\"a\":1}') AS value", Value::text("object"));
        $case!("JSONB_TYPEOF", "SELECT JSONB_TYPEOF(CAST('[1,2]' AS JSONB)) AS value", Value::text("array"));
        $case!("JSON_BUILD_ARRAY", "SELECT JSON_BUILD_ARRAY(1, '2', true, NULL) AS value", Value::Json(br#"[1,"2",true,null]"#.to_vec()));
        $case!("JSON_BUILD_OBJECT", "SELECT JSON_BUILD_OBJECT('n', 42, 'x', NULL) AS value", Value::Json(br#"{"n":42,"x":null}"#.to_vec()));
        $case!("JSON_EXTRACT_PATH_TEXT", "SELECT JSON_EXTRACT_PATH_TEXT(CAST('{\"a\":{\"b\":5}}' AS JSON),'a','b') AS value", Value::text("5"));
        $case!("JSONB_EXTRACT_PATH_TEXT", "SELECT JSONB_EXTRACT_PATH_TEXT(CAST('[1,2]' AS JSONB),'-1') AS value", Value::text("2"));
        $case!("JSON_VALID", "SELECT JSON_VALID('{\"a\":1}') AS value", Value::Boolean(true));
        $case!("JSON_ARRAY", "SELECT JSON_ARRAY_LENGTH(JSON_ARRAY(1, 'x', true)) AS value", Value::Integer(3));
        $case!("JSON_OBJECT", "SELECT JSON_EXTRACT_TEXT(JSON_OBJECT('k', 'v'), '$.k') AS value", Value::text("v"));
    };
}

#[rustfmt::skip]
macro_rules! float_function_cases {
    ($case:ident) => {
        $case!("ROUND", "SELECT ROUND(1.6) AS value", 2.0);
        $case!("FLOOR", "SELECT FLOOR(1.6) AS value", 1.0);
        $case!("CEIL", "SELECT CEIL(1.1) AS value", 2.0);
        $case!("SQRT", "SELECT SQRT(9) AS value", 3.0);
        $case!("POWER", "SELECT POWER(2, 3) AS value", 8.0);
        $case!("POW", "SELECT POW(2, 4) AS value", 16.0);
        $case!("EXP", "SELECT EXP(0) AS value", 1.0);
        $case!("LN", "SELECT LN(EXP(1)) AS value", 1.0);
        $case!("LOG", "SELECT LOG(100) AS value", 2.0);
        $case!("LOG10", "SELECT LOG10(1000) AS value", 3.0);
        $case!("SIN", "SELECT SIN(0) AS value", 0.0);
        $case!("COS", "SELECT COS(0) AS value", 1.0);
        $case!("TAN", "SELECT TAN(0) AS value", 0.0);
        $case!("ASIN", "SELECT ASIN(0) AS value", 0.0);
        $case!("ARCSIN", "SELECT ARCSIN(0) AS value", 0.0);
        $case!("ACOS", "SELECT ACOS(1) AS value", 0.0);
        $case!("ARCCOS", "SELECT ARCCOS(1) AS value", 0.0);
        $case!("ATAN", "SELECT ATAN(1) AS value", std::f64::consts::FRAC_PI_4);
        $case!("ARCTAN", "SELECT ARCTAN(1) AS value", std::f64::consts::FRAC_PI_4);
        $case!("ATAN2", "SELECT ATAN2(1, 1) AS value", std::f64::consts::FRAC_PI_4);
        $case!("COT", "SELECT COT(RADIANS(45)) AS value", 1.0);
        $case!("DEGREES", "SELECT DEGREES(PI()) AS value", 180.0);
        $case!("RADIANS", "SELECT RADIANS(180) AS value", std::f64::consts::PI);
        $case!("PI", "SELECT PI() AS value", std::f64::consts::PI);
        $case!("TEMPERATURE_VALUE", "SELECT TEMPERATURE_VALUE(TEMPERATURE('20 C'), 'F') AS value", 68.0);
    };
}

#[test]
fn pure_native_functions_return_their_documented_values() {
    let rt = runtime();
    macro_rules! exact_case {
        ($name:expr, $sql:expr, $expected:expr) => {
            assert_eq!(scalar(&rt, $sql), $expected, "{}", $name)
        };
    }
    macro_rules! float_case {
        ($name:expr, $sql:expr, $expected:expr) => {
            assert_float(&scalar(&rt, $sql), $expected, $sql)
        };
    }
    exact_function_cases!(exact_case);
    float_function_cases!(float_case);
}

#[test]
fn json_paths_preserve_keys_and_distinguish_json_null_from_sql_null() {
    let rt = runtime();
    for (expression, expected) in [
        ("JSON_BUILD_ARRAY()", Value::Json(b"[]".to_vec())),
        ("JSON_BUILD_OBJECT()", Value::Json(b"{}".to_vec())),
        ("JSONB_TYPEOF(NULL)", Value::Null),
        ("JSONB_TYPEOF('null')", Value::text("null")),
        (
            r#"JSON_EXTRACT_PATH_TEXT('{"a.b":["x","y"]}', 'a.b', '-1')"#,
            Value::text("y"),
        ),
        (
            r#"JSON_EXTRACT_PATH_TEXT('{"a":1}', 'missing')"#,
            Value::Null,
        ),
        ("JSON_EXTRACT_PATH_TEXT('[null]', '0')", Value::Null),
        ("JSON_EXTRACT_PATH_TEXT('[1]', '2')", Value::Null),
        ("JSON_EXTRACT_PATH_TEXT('[1]', NULL)", Value::Null),
        (
            "JSON_EXTRACT_PATH_TEXT(JSON_BUILD_OBJECT('01', JSON_BUILD_ARRAY('003')), '01', '0')",
            Value::text("003"),
        ),
        (
            "JSON_BUILD_ARRAY(9007199254740993)",
            Value::Json(b"[9007199254740993]".to_vec()),
        ),
    ] {
        assert_eq!(
            scalar(&rt, &format!("SELECT {expression} AS value")),
            expected,
            "{expression}"
        );
    }
    for call in [
        "JSON_BUILD_OBJECT('k')",
        "JSON_BUILD_OBJECT(NULL,1)",
        "JSON_BUILD_ARRAY(JSON_BUILD_OBJECT(NULL,1))",
        "JSON_EXTRACT_PATH_TEXT('{}')",
        "JSONB_TYPEOF('1', '2')",
    ] {
        assert!(
            rt.execute_query(&format!("SELECT {call} AS value"))
                .is_err(),
            "{call}"
        );
    }
}

#[test]
fn json_paths_filter_and_project_document_columns() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT orders");
    exec(
        &rt,
        r#"INSERT INTO orders DOCUMENT VALUES ({"items":[{"sku":"A"}],"ship":{"city":"Rio"}})"#,
    );
    exec(&rt, r#"INSERT INTO orders DOCUMENT VALUES ({"items":[]})"#);
    assert!(rt
        .execute_query("SELECT JSON_BUILD_OBJECT(body.missing, 1) AS value FROM orders")
        .is_err());
    let city = "SELECT JSON_BUILD_OBJECT('city', JSON_EXTRACT_PATH_TEXT(body, 'ship', 'city')) \
                AS value FROM orders WHERE JSON_ARRAY_LENGTH(body.items) = 0";
    assert_eq!(scalar(&rt, city), Value::Json(br#"{"city":null}"#.to_vec()));
    let nested = "SELECT JSON_EXTRACT_PATH_TEXT(body,'ship','city') AS value \
                  FROM orders WHERE JSONB_EXTRACT_PATH_TEXT(body,'items','0','sku') = 'A'";
    assert_eq!(scalar(&rt, nested), Value::text("Rio"));
    let items = "SELECT JSONB_TYPEOF(body.items) AS value FROM orders \
                 WHERE JSON_EXTRACT_PATH_TEXT(body.items,'-1','sku') = 'A'";
    assert_eq!(scalar(&rt, items), Value::text("array"));
}

#[test]
fn json_document_mutations_only_touch_matching_arrays() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT orders");
    for doc in [
        r#"{"name":"empty","items":[]}"#,
        r#"{"name":"one","items":[{"sku":"A"}]}"#,
        r#"{"name":"two","items":[{"sku":"A"},{"sku":"B"}]}"#,
        r#"{"name":"missing"}"#,
        r#"{"name":"absent","items":null}"#,
    ] {
        exec(&rt, &format!("INSERT INTO orders DOCUMENT VALUES ({doc})"));
    }
    let changed = exec(
        &rt,
        "UPDATE orders SET name = 'changed' WHERE JSON_ARRAY_LENGTH(body.items) = 0",
    );
    assert_eq!(changed.affected_rows, 1);
    assert_eq!(
        scalar(
            &rt,
            "SELECT name AS value FROM orders WHERE JSON_ARRAY_LENGTH(body.items) = 0"
        ),
        Value::text("changed")
    );
    let removed = exec(
        &rt,
        "DELETE FROM orders WHERE JSONB_EXTRACT_PATH_TEXT(body.items,'-1','sku') = 'A'",
    );
    assert_eq!(removed.affected_rows, 1);
    let rows = exec(&rt, "SELECT name FROM orders ORDER BY name");
    let expected = ["absent", "changed", "missing", "two"];
    assert_eq!(rows.result.records.len(), expected.len());
    for (row, name) in rows.result.records.iter().zip(expected) {
        assert_eq!(row.get("name"), Some(&Value::text(name)));
    }
}

#[test]
fn null_json_paths_never_match_negated_comparisons_in_writes() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE targets (id INTEGER, n INTEGER)");
    exec(
        &rt,
        "INSERT INTO targets (id,n) VALUES (1,10),(2,20),(3,NULL)",
    );
    for (expr, count) in [
        ("JSON_EXTRACT_PATH_TEXT(JSON_BUILD_ARRAY(id,NULL),'1')", 3),
        (
            "JSONB_EXTRACT_PATH_TEXT(JSON_BUILD_OBJECT('n',n),'missing')",
            3,
        ),
        ("JSON_EXTRACT_PATH_TEXT(JSON_BUILD_ARRAY(n),'0')", 1),
    ] {
        let nulls = exec(&rt, &format!("SELECT id FROM targets WHERE {expr} IS NULL"));
        assert_eq!(nulls.result.records.len(), count);
        for filter in [
            format!("{expr} <> 'keep'"),
            format!("NOT ({expr} = 'keep')"),
        ] {
            let condition = format!("({filter}) AND n IS NULL");
            let query = if count == 3 { &filter } else { &condition };
            for prefix in [
                "SELECT id FROM targets",
                "UPDATE targets SET n=7",
                "DELETE FROM targets",
            ] {
                let sql = format!("{prefix} WHERE {query}");
                let answer = exec(&rt, &sql);
                assert!(answer.result.records.is_empty(), "{sql}");
                assert_eq!(answer.affected_rows, 0, "{sql}");
            }
        }
    }
    assert_eq!(exec(&rt, "SELECT id FROM targets").result.records.len(), 3);
}

#[test]
fn json_keys_and_path_types_are_checked_before_mutations() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT orders");
    exec(
        &rt,
        r#"INSERT INTO orders DOCUMENT VALUES ({"name":"only","items":[1]})"#,
    );
    for expression in [
        "JSON_BUILD_OBJECT(NULL,body)",
        "JSON_EXTRACT_PATH_TEXT('[1]',0)",
        "JSONB_EXTRACT_PATH_TEXT(body,'items',0)",
    ] {
        for sql in [
            format!("SELECT {expression} AS value FROM orders"),
            format!("SELECT name FROM orders WHERE {expression} IS NOT NULL"),
            format!("UPDATE orders SET name = 'changed' WHERE {expression} IS NULL"),
            format!("DELETE FROM orders WHERE {expression} IS NULL"),
        ] {
            assert!(rt.execute_query(&sql).is_err(), "{sql}");
        }
    }
    assert_eq!(
        scalar(&rt, "SELECT name AS value FROM orders"),
        Value::text("only")
    );
    assert_eq!(
        scalar(
            &rt,
            "SELECT JSON_EXTRACT_PATH_TEXT(JSON_BUILD_OBJECT('k',1,'k',2),'k') AS value"
        ),
        Value::text("2")
    );
}

#[test]
fn json_array_projection_keeps_nested_lengths_and_types() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE nested (id INTEGER, p TEXT)");
    exec(&rt, "INSERT INTO nested (id,p) VALUES (1,'[]'),(2,'[1]')");
    let rows = exec(
        &rt,
        "SELECT DISTINCT JSON_BUILD_ARRAY(JSON_ARRAY_LENGTH(p)) AS v FROM nested",
    );
    let mut arrays: Vec<_> = rows
        .result
        .records
        .iter()
        .map(|r| {
            let Some(Value::Json(bytes)) = r.get("v") else {
                panic!("expected array")
            };
            bytes.as_slice()
        })
        .collect();
    arrays.sort();
    assert_eq!(arrays, [b"[0]".as_slice(), b"[1]".as_slice()]);
    assert_eq!(scalar(&rt, "SELECT JSONB_TYPEOF(JSON_BUILD_ARRAY(JSON_ARRAY_LENGTH(p))) AS value FROM nested WHERE id=1"), Value::text("array"));
}

#[test]
fn document_json_paths_keep_numbers_distinct_from_tagged_objects() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":18446744073709551615,"a":[18446744073709551615],"obj":{"$decimal":"18446744073709551615"}})"#,
    );
    let Value::Json(wire) = scalar(&rt, "SELECT body AS value FROM docs") else {
        panic!("expected a JSON body");
    };
    let text = std::str::from_utf8(&wire).unwrap();
    assert_eq!(text.matches("$decimal").count(), 2, "{text}");
    for input in [
        "CAST(body AS JSONB)",
        "COALESCE(body,body)",
        "CASE WHEN body IS NOT NULL THEN body ELSE NULL END",
    ] {
        let expr = format!("JSON_EXTRACT_PATH_TEXT({input},'n')");
        let sql = format!("SELECT {expr} AS value FROM docs WHERE {expr}='18446744073709551615'");
        assert_eq!(scalar(&rt, &sql), Value::text("18446744073709551615"));
        let sql =
            format!("SELECT JSONB_EXTRACT_PATH_TEXT({input},'n','$decimal') AS value FROM docs");
        assert_eq!(scalar(&rt, &sql), Value::Null);
    }
    for path in ["'n'", "'a','0'", "'obj','$decimal'"] {
        let expr = format!("JSON_EXTRACT_PATH_TEXT(body,{path})");
        let sql = format!("SELECT {expr} AS value FROM docs WHERE {expr} = '18446744073709551615'");
        assert_eq!(scalar(&rt, &sql), Value::text("18446744073709551615"));
    }
    assert_eq!(
        scalar(
            &rt,
            "SELECT JSONB_EXTRACT_PATH_TEXT(body,'n','$decimal') AS value FROM docs"
        ),
        Value::Null
    );
}

#[test]
fn extract_calendar_fields_preserve_dates_before_and_after_the_epoch() {
    let rt = runtime();
    for (field, input, expected) in [
        ("YEAR", "TIMESTAMP '1969-12-31 23:59:59.999'", "1969"),
        ("month", "TIMESTAMP '1969-12-31 23:59:59.999'", "12"),
        ("DAY", "CAST('2024-02-29' AS DATE)", "29"),
        ("QUARTER", "TIMESTAMP '2024-04-01 00:00:00'", "2"),
        ("DOW", "CAST('1969-12-28' AS DATE)", "0"),
        ("ISODOW", "CAST('1969-12-28' AS DATE)", "7"),
        ("EPOCH", "TIMESTAMP '1969-12-31 23:59:59.999'", "-0.001000"),
    ] {
        let sql = format!("SELECT EXTRACT({field} FROM {input}) AS value");
        assert_eq!(
            scalar(&rt, &sql),
            Value::DecimalText(expected.into()),
            "{sql}"
        );
    }
    assert_eq!(
        scalar(&rt, "SELECT EXTRACT(YEAR FROM NULL) AS value"),
        Value::Null
    );
}

#[test]
fn extract_year_reads_signed_timestamp_columns_in_filters_and_projections() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE sampledates (n INTEGER, noted TIMESTAMP)");
    exec(
        &rt,
        "INSERT INTO sampledates (n, noted) VALUES \
         (1, -62167219200), (2, -1), (3, 0), (4, 1709251200), (5, NULL)",
    );
    let dates = exec(
        &rt,
        "SELECT EXTRACT(YEAR FROM noted) AS y FROM sampledates ORDER BY n",
    );
    let expected = [
        Value::DecimalText("-1".into()),
        Value::DecimalText("1969".into()),
        Value::DecimalText("1970".into()),
        Value::DecimalText("2024".into()),
        Value::Null,
    ];
    assert_eq!(dates.result.records.len(), expected.len());
    for (record, year) in dates.result.records.iter().zip(expected) {
        assert_eq!(record.get("y"), Some(&year));
    }
    assert_eq!(
        scalar(
            &rt,
            "SELECT n AS value FROM sampledates WHERE EXTRACT(YEAR FROM noted) = 1969"
        ),
        Value::Integer(2)
    );
}

#[test]
fn aggregate_functions_fold_real_rows_and_ignore_nulls() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE TABLE samples (id INTEGER, n FLOAT, label TEXT)",
    );
    exec(
        &rt,
        "INSERT INTO samples (id, n, label) VALUES \
         (1, 1.0, 'a'), (2, 2.0, 'b'), (3, 3.0, 'c'), (4, NULL, NULL)",
    );

    let result = exec(
        &rt,
        "SELECT COUNT(*) AS row_count, COUNT(n) AS present, SUM(n) AS total, AVG(n) AS mean, \
         MIN(n) AS least, MAX(label) AS greatest, VARIANCE(n) AS variance, \
         STDDEV(n) AS stddev, GROUP_CONCAT(label, '|') AS grouped, \
         STRING_AGG(label, '-') AS joined FROM samples",
    );
    let row = &result.result.records[0];
    assert_eq!(row.get("row_count"), Some(&Value::Integer(4)));
    assert_eq!(row.get("present"), Some(&Value::Integer(3)));
    assert_eq!(row.get("total"), Some(&Value::Float(6.0)));
    assert_eq!(row.get("mean"), Some(&Value::Float(2.0)));
    assert_eq!(row.get("least"), Some(&Value::Float(1.0)));
    assert_eq!(row.get("greatest"), Some(&Value::text("c")));
    assert_float(
        row.get("variance").expect("variance"),
        2.0 / 3.0,
        "VARIANCE(n)",
    );
    assert_float(
        row.get("stddev").expect("stddev"),
        (2.0_f64 / 3.0).sqrt(),
        "STDDEV(n)",
    );
    assert_eq!(row.get("grouped"), Some(&Value::text("a|b|c")));
    assert_eq!(row.get("joined"), Some(&Value::text("a-b-c")));
}

#[test]
fn geographic_and_h3_functions_preserve_spatial_relationships() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE places (id INTEGER, loc GEOPOINT)");
    exec(
        &rt,
        "INSERT INTO places (id, loc) VALUES (1, '38.76,-77.15')",
    );

    let cell = reddb::geo::h3::lat_lng_to_cell(38.76, -77.15, 9);
    assert_eq!(
        scalar(&rt, "SELECT H3_INDEX(38.76, -77.15, 9) AS value"),
        Value::UnsignedInteger(cell)
    );
    assert_eq!(
        scalar(&rt, "SELECT H3_CELL(loc, 9) AS value FROM places"),
        Value::UnsignedInteger(cell)
    );

    let parent = reddb::geo::h3::cell_to_parent(cell, 4);
    assert_eq!(
        scalar(
            &rt,
            "SELECT H3_PARENT(H3_CELL(loc, 9), 4) AS value FROM places",
        ),
        Value::UnsignedInteger(parent)
    );

    let centre = scalar(&rt, &format!("SELECT H3_TO_LATLNG({cell}) AS value"));
    let Value::Array(centre) = centre else {
        panic!("H3_TO_LATLNG must return [lat, lon]");
    };
    assert_eq!(centre.len(), 2);
    let Value::Float(lat) = &centre[0] else {
        panic!("latitude")
    };
    let Value::Float(lon) = &centre[1] else {
        panic!("longitude")
    };
    assert!((lat - 38.76).abs() < 0.01, "cell latitude {lat}");
    assert!((lon + 77.15).abs() < 0.01, "cell longitude {lon}");

    let ring = scalar(&rt, &format!("SELECT H3_RING({cell}, 1) AS value"));
    let Value::Array(ring) = ring else {
        panic!("H3_RING must return cells");
    };
    assert_eq!(ring.len(), 7);
    assert!(ring.contains(&Value::UnsignedInteger(cell)));

    let inside = exec(
        &rt,
        "SELECT id FROM places WHERE GEO_WITHIN(loc, \
         POLYGON((38.70 -77.20), (38.80 -77.20), (38.80 -77.05), (38.70 -77.05)))",
    );
    assert_eq!(inside.result.records.len(), 1);

    let distance = scalar(
        &rt,
        "SELECT GEO_DISTANCE(48.8566, 2.3522, 51.5074, -0.1278) AS value",
    );
    let haversine = scalar(
        &rt,
        "SELECT HAVERSINE(48.8566, 2.3522, 51.5074, -0.1278) AS value",
    );
    assert_eq!(distance, haversine);
    let Value::Float(distance) = distance else {
        panic!("distance")
    };
    assert!(
        (340.0..350.0).contains(&distance),
        "Paris-London: {distance}"
    );

    let vincenty = scalar(
        &rt,
        "SELECT VINCENTY(48.8566, 2.3522, 51.5074, -0.1278) AS value",
    );
    let Value::Float(vincenty) = vincenty else {
        panic!("vincenty")
    };
    assert!(
        (340.0..350.0).contains(&vincenty),
        "Paris-London: {vincenty}"
    );

    let bearing = scalar(&rt, "SELECT GEO_BEARING(0.0, 0.0, 1.0, 0.0) AS value");
    assert_float(&bearing, 0.0, "GEO_BEARING north");
}

struct ContextGuard;

impl Drop for ContextGuard {
    fn drop(&mut self) {
        clear_current_tenant();
        clear_current_auth_identity();
    }
}

/// Without parentheses these names read every collection, and the answer had one
/// row for each stored record.
#[test]
fn session_names_without_parentheses_return_one_value() {
    let _guard = ContextGuard;
    clear_current_tenant();
    clear_current_auth_identity();
    let rt = runtime();
    exec(&rt, "CREATE TABLE people (id INTEGER, user TEXT)");
    exec(
        &rt,
        "INSERT INTO people (id, user) VALUES (1, 'bob'), (2, 'eve'), (3, 'mallory')",
    );
    exec(
        &rt,
        "INSERT INTO notes DOCUMENT VALUES ({\"user\": \"trent\"})",
    );
    exec(&rt, "SET TENANT 'globex'");
    set_current_auth_identity("alice".to_string(), Role::Read);
    for (name, expected) in [
        ("CURRENT_USER", "alice"),
        ("current_user", "alice"),
        ("SESSION_USER", "alice"),
        ("USER", "alice"),
        ("CURRENT_ROLE", "read"),
        ("CURRENT_TENANT", "globex"),
        ("UPPER(CURRENT_USER)", "ALICE"),
    ] {
        assert_eq!(
            scalar(&rt, &format!("SELECT {name} AS value")),
            Value::text(expected),
            "{name}"
        );
    }
    let both = exec(&rt, "SELECT CURRENT_USER, current_role");
    assert_eq!(both.result.columns, ["CURRENT_USER", "current_role"]);
    assert_eq!(both.result.records.len(), 1);
    let user = exec(&rt, "SELECT user");
    assert_eq!(user.result.columns, ["user"]);
    assert_eq!(user.result.records.len(), 1);

    // With a source it is the column.
    assert_eq!(
        scalar(&rt, "SELECT user AS value FROM people WHERE id = 2"),
        Value::text("eve")
    );
    assert_eq!(
        scalar(&rt, "SELECT id AS value FROM people WHERE user = 'bob'"),
        Value::Integer(1)
    );
}

#[test]
fn volatile_session_and_password_functions_use_runtime_context() {
    let _guard = ContextGuard;
    clear_current_tenant();
    clear_current_auth_identity();
    let rt = runtime();

    let before_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_millis() as i64;
    for name in ["NOW", "CURRENT_TIMESTAMP"] {
        let Value::TimestampMs(value) = scalar(&rt, &format!("SELECT {name}() AS value")) else {
            panic!("{name} must return TimestampMs");
        };
        let after_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_millis() as i64;
        assert!((before_ms..=after_ms).contains(&value), "{name}: {value}");
    }
    assert!(matches!(
        scalar(&rt, "SELECT CURRENT_DATE() AS value"),
        Value::Date(_)
    ));

    exec(&rt, "SET TENANT 'native-functions'");
    exec(
        &rt,
        "CREATE TABLE accounts (username TEXT, password PASSWORD)",
    );
    exec(
        &rt,
        "INSERT INTO accounts (username, password) VALUES ('alice', PASSWORD('correct horse'))",
    );
    set_current_auth_identity("alice".to_string(), Role::Read);
    assert_eq!(
        scalar(&rt, "SELECT CURRENT_TENANT() AS value"),
        Value::text("native-functions")
    );
    assert_eq!(
        scalar(&rt, "SELECT CURRENT_USER() AS value"),
        Value::text("alice")
    );
    assert_eq!(
        scalar(&rt, "SELECT SESSION_USER() AS value"),
        Value::text("alice")
    );
    assert_eq!(
        scalar(&rt, "SELECT CURRENT_ROLE() AS value"),
        Value::text("read")
    );

    assert_eq!(
        scalar(
            &rt,
            "SELECT VERIFY_PASSWORD(password, 'correct horse') AS value FROM accounts",
        ),
        Value::Boolean(true)
    );
    assert_eq!(
        scalar(
            &rt,
            "SELECT VERIFY_PASSWORD(password, 'wrong') AS value FROM accounts",
        ),
        Value::Boolean(false)
    );
}

#[test]
fn uuid_functions_return_a_new_uuid_each_time() {
    let rt = runtime();
    for name in UUID_FUNCTIONS {
        let sql = format!("SELECT {name}() AS value");
        let (first, second) = (scalar(&rt, &sql), scalar(&rt, &sql));
        assert!(matches!(first, Value::Uuid(_)), "{name}: {first:?}");
        assert!(matches!(second, Value::Uuid(_)), "{name}: {second:?}");
        assert_ne!(first, second, "{name}");
    }
}

const AGGREGATE_FUNCTIONS: &[&str] = &[
    "AVG",
    "COUNT",
    "GROUP_CONCAT",
    "MAX",
    "MIN",
    "STDDEV",
    "STRING_AGG",
    "SUM",
    "VARIANCE",
];

const GEOGRAPHIC_FUNCTIONS: &[&str] = &[
    "GEO_BEARING",
    "GEO_DISTANCE",
    "GEO_WITHIN",
    "H3_CELL",
    "H3_INDEX",
    "H3_PARENT",
    "H3_RING",
    "H3_TO_LATLNG",
    "HAVERSINE",
    "POLYGON",
    "VINCENTY",
];

const CONTEXT_FUNCTIONS: &[&str] = &[
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_TENANT",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "NOW",
    "SESSION_USER",
    "VERIFY_PASSWORD",
];

const UUID_FUNCTIONS: &[&str] = &["GEN_RANDOM_UUID", "UUIDV7", "UUID_V7"];

#[test]
fn round_keeps_the_given_places_in_every_part_of_a_query() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE TABLE rounded (id INTEGER, f FLOAT, d DECIMAL, n INTEGER)",
    );
    exec(
        &rt,
        "INSERT INTO rounded (id, f, d, n) VALUES
         (1, 2.345, 2.345, 1250), (2, 2.341, 2.341, 1249), (3, NULL, NULL, NULL)",
    );

    for (sql, expected) in [
        ("SELECT ROUND(2.345, 2) AS value", Value::Float(2.35)),
        ("SELECT ROUND(1234, -2) AS value", Value::Integer(1200)),
        ("SELECT ROUND(2.345, NULL) AS value", Value::Null),
        (
            "SELECT ROUND(f, 2) AS value FROM rounded WHERE id = 1",
            Value::Float(2.35),
        ),
        (
            "SELECT ROUND(d, 2) AS value FROM rounded WHERE id = 1",
            Value::Decimal(23_500),
        ),
        (
            "SELECT ROUND(d) AS value FROM rounded WHERE id = 1",
            Value::Decimal(20_000),
        ),
        (
            "SELECT CEIL(d) AS value FROM rounded WHERE id = 1",
            Value::Decimal(30_000),
        ),
        (
            "SELECT ROUND(n, -2) AS value FROM rounded WHERE id = 1",
            Value::Integer(1300),
        ),
        (
            "SELECT ROUND(f, 2) AS value FROM rounded WHERE id = 3",
            Value::Null,
        ),
        (
            "SELECT id AS value FROM rounded WHERE ROUND(f, 2) = 2.35",
            Value::Integer(1),
        ),
        (
            "SELECT id AS value FROM rounded WHERE ROUND(n, -2) = 1200",
            Value::Integer(2),
        ),
        (
            "SELECT ROUND(a.f, 2) AS value FROM rounded a JOIN rounded b ON a.id = b.id
             WHERE a.id = 1",
            Value::Float(2.35),
        ),
    ] {
        assert_eq!(scalar(&rt, sql), expected, "{sql}");
    }

    // Both rows round to 2.3, so the second key decides.
    let sql = "SELECT id FROM rounded WHERE id < 3 ORDER BY ROUND(f, 1), id DESC";
    let ids: Vec<_> = exec(&rt, sql)
        .result
        .records
        .iter()
        .map(|row| row.get("id").cloned())
        .collect();
    assert_eq!(
        ids,
        [Some(Value::Integer(2)), Some(Value::Integer(1))],
        "{sql}"
    );

    for sql in [
        "SELECT ROUND(2.345, 1.5) AS value",
        "SELECT ROUND(f, 1.5) AS value FROM rounded",
        "SELECT id FROM rounded WHERE ROUND(f, 1.5) = 2.0",
        "SELECT id FROM rounded ORDER BY ROUND(f, 1.5)",
        "SELECT ROUND(a.f, 1.5) AS value FROM rounded a JOIN rounded b ON a.id = b.id",
    ] {
        let error = rt.execute_query(sql).expect_err(sql).to_string();
        assert!(
            error.contains("ROUND: the second argument must be a whole number"),
            "{sql}: {error}"
        );
    }

    // Text is refused when the view is read, not when it is stored.
    exec(&rt, "CREATE TABLE labels (id INTEGER, label TEXT)");
    exec(&rt, "INSERT INTO labels (id, label) VALUES (1, 'low')");
    exec(
        &rt,
        "CREATE VIEW rounded_labels AS SELECT ROUND(label, 2) AS value FROM labels",
    );
    let error = rt
        .execute_query("SELECT * FROM rounded_labels")
        .expect_err("text is not a number")
        .to_string();
    assert!(
        error.contains("ROUND: the first argument must be a number"),
        "{error}"
    );
}

#[test]
fn json_build_array_preserves_document_numbers_qualified_by_table_or_alias() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"docs":0,"d":0,"items":[1],"n":18446744073709551615})"#,
    );

    for sql in [
        "SELECT JSON_BUILD_ARRAY(docs.body.n,JSON_ARRAY_LENGTH(body.items)) AS value \
         FROM docs WHERE id=2",
        "SELECT JSON_BUILD_ARRAY(d.body.n,JSON_ARRAY_LENGTH(body.items)) AS value \
         FROM docs AS d WHERE id=2",
    ] {
        assert_eq!(
            scalar(&rt, sql),
            Value::Json(b"[18446744073709551615,1]".to_vec()),
            "{sql}"
        );
    }
    let sql = "SELECT JSON_EXTRACT_PATH_TEXT(\
        JSON_BUILD_ARRAY(docs.body.n,JSON_ARRAY_LENGTH(body.items)), '0') AS value \
        FROM docs WHERE id=2";
    assert_eq!(
        scalar(&rt, sql),
        Value::text("18446744073709551615"),
        "{sql}"
    );
}

#[test]
fn json_builders_keep_dotted_document_numbers_distinct_from_objects() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":18446744073709551615,"obj":{"$decimal":"18446744073709551615"}})"#,
    );
    let delete_tag = "DELETE FROM docs WHERE \
        JSONB_EXTRACT_PATH_TEXT(JSON_BUILD_ARRAY(body.n),'0','$decimal') IS NOT NULL";
    assert_eq!(exec(&rt, delete_tag).affected_rows, 0);
    assert_eq!(
        scalar(
            &rt,
            "SELECT JSON_BUILD_ARRAY(body.n,body.obj) AS value FROM docs"
        ),
        Value::Json(br#"[18446744073709551615,{"$decimal":"18446744073709551615"}]"#.to_vec())
    );
    let delete_number = "DELETE FROM docs WHERE \
        JSON_EXTRACT_PATH_TEXT(JSON_BUILD_OBJECT('v',docs.body.n),'v') = '18446744073709551615' \
        AND JSONB_EXTRACT_PATH_TEXT(JSON_BUILD_ARRAY(body.obj),'0','$decimal') = '18446744073709551615'";
    assert_eq!(exec(&rt, delete_number).affected_rows, 1);

    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"N":18446744073709551615,"OBJ":18446744073709551615,"obj":{"$decimal":"18446744073709551615"}})"#,
    );
    assert_eq!(exec(&rt, delete_tag).affected_rows, 0);
    assert_eq!(exec(&rt, delete_number).affected_rows, 1);

    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":18446744073709551615,"body.n":{"$decimal":"18446744073709551615"}})"#,
    );
    assert_eq!(exec(&rt, delete_tag).affected_rows, 1);
}

#[test]
fn json_types_and_builders_distinguish_qualified_numbers_from_tag_objects() {
    for predicate in [
        "JSONB_TYPEOF(body.n) = 'object'",
        "JSON_TYPEOF(docs.body.n) = 'object'",
        "JSONB_EXTRACT_PATH_TEXT(JSON_BUILD_ARRAY(docs.body.n),'0','$decimal') IS NOT NULL",
    ] {
        let rt = runtime();
        exec(&rt, "CREATE DOCUMENT docs");
        exec(
            &rt,
            r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"docs":0,"n":18446744073709551615})"#,
        );
        exec(
            &rt,
            r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"docs":0,"n":{"$decimal":"18446744073709551615"}})"#,
        );
        assert_eq!(
            scalar(
                &rt,
                "SELECT JSONB_TYPEOF(body.n) AS value FROM docs WHERE id = 1"
            ),
            Value::text("number")
        );
        assert_eq!(
            scalar(
                &rt,
                &format!("SELECT id AS value FROM docs WHERE {predicate}")
            ),
            Value::Integer(2),
        );
        assert_eq!(
            exec(&rt, &format!("UPDATE docs SET id = 9 WHERE {predicate}")).affected_rows,
            1
        );
        assert_eq!(
            scalar(
                &rt,
                "SELECT id AS value FROM docs WHERE JSONB_TYPEOF(docs.body.n) = 'object'"
            ),
            Value::Integer(9)
        );
        assert_eq!(
            exec(&rt, &format!("DELETE FROM docs WHERE {predicate}")).affected_rows,
            1
        );
        assert_eq!(
            scalar(&rt, "SELECT id AS value FROM docs"),
            Value::Integer(1)
        );
    }
}

#[test]
fn document_type_filters_preserve_json_scalars_and_distinguish_missing_fields() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    for (i, value) in [
        "1",
        "18446744073709551615",
        "1.5",
        "false",
        r#""1""#,
        r#""hello""#,
        "null",
        r#"{"$decimal":"18446744073709551615"}"#,
        "[]",
    ]
    .iter()
    .enumerate()
    {
        exec(
            &rt,
            &format!(
                r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{},"docs":0,"n":{value}}})"#,
                i + 1
            ),
        );
    }
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":10,"docs":0})"#,
    );
    for name in ["JSONB_TYPEOF", "JSON_TYPEOF"] {
        let result = exec(
            &rt,
            &format!("SELECT {name}(body.n) AS value FROM docs ORDER BY id"),
        );
        let kinds: Vec<_> = result
            .result
            .records
            .iter()
            .map(|row| row.get("value").and_then(Value::as_text))
            .collect();
        assert_eq!(
            kinds,
            [
                Some("number"),
                Some("number"),
                Some("number"),
                Some("boolean"),
                Some("string"),
                Some("string"),
                Some("null"),
                Some("object"),
                Some("array"),
                None
            ]
        );
        assert_eq!(
            scalar(
                &rt,
                &format!("SELECT id AS value FROM docs WHERE {name}(docs.body.n) IS NULL")
            ),
            Value::Integer(10)
        );
        assert_eq!(
            scalar(
                &rt,
                &format!("SELECT id AS value FROM docs WHERE {name}(body.n) = 'null'")
            ),
            Value::Integer(7)
        );
        assert_eq!(
            scalar(
                &rt,
                &format!("SELECT JSON_BUILD_ARRAY({name}(body.n)) AS value FROM docs WHERE id = 5")
            ),
            Value::Json(br#"["string"]"#.to_vec())
        );
    }
    assert_eq!(
        exec(
            &rt,
            "UPDATE docs SET id = 11 WHERE JSON_TYPEOF(body.n) = 'boolean'"
        )
        .affected_rows,
        1
    );
    assert_eq!(
        scalar(
            &rt,
            "SELECT id AS value FROM docs WHERE JSONB_TYPEOF(body.n)='boolean'"
        ),
        Value::Integer(11)
    );
    assert_eq!(
        exec(
            &rt,
            "DELETE FROM docs WHERE JSONB_TYPEOF(docs.body.n) = 'number'"
        )
        .affected_rows,
        3
    );
    let remaining = exec(&rt, "SELECT id FROM docs ORDER BY id");
    let ids: Vec<_> = remaining
        .result
        .records
        .iter()
        .map(|row| row.get("id").cloned().unwrap())
        .collect();
    assert_eq!(ids, [5, 6, 7, 8, 9, 10, 11].map(Value::Integer));
}

#[test]
fn wrapped_document_numbers_and_numeric_strings_keep_their_types() {
    for kind in [
        "JSONB_TYPEOF(COALESCE(body.n,body.n))",
        "JSON_TYPEOF(CASE WHEN body.n IS NOT NULL THEN body.n ELSE NULL END)",
    ] {
        let rt = runtime();
        exec(&rt, "CREATE DOCUMENT docs");
        for doc in [r#"{"id":1,"n":1}"#, r#"{"id":2,"n":"1"}"#] {
            exec(&rt, &format!("INSERT INTO docs DOCUMENT VALUES ({doc})"));
        }
        exec(&rt, &format!("UPDATE docs SET kind = {kind}"));
        for (id, expected) in [(1, "number"), (2, "string")] {
            for expr in [kind, "body.kind"] {
                let sql = format!("SELECT {expr} AS value FROM docs WHERE id = {id}");
                assert_eq!(scalar(&rt, &sql), Value::text(expected), "{sql}");
            }
        }
        let sql = format!("DELETE FROM docs WHERE {kind} = 'number'");
        assert_eq!(exec(&rt, &sql).affected_rows, 1, "{sql}");
        assert_eq!(
            scalar(&rt, "SELECT id AS value FROM docs"),
            Value::Integer(2)
        );
    }
}

#[test]
fn json_paths_do_not_reparse_document_strings_as_arrays() {
    for name in ["JSON_EXTRACT_PATH_TEXT", "JSONB_EXTRACT_PATH_TEXT"] {
        let rt = runtime();
        exec(&rt, "CREATE DOCUMENT docs");
        for doc in [r#"{"id":1,"items":[1]}"#, r#"{"id":2,"items":"[1]"}"#] {
            exec(&rt, &format!("INSERT INTO docs DOCUMENT VALUES ({doc})"));
        }
        for (id, expected) in [(1, Value::text("1")), (2, Value::Null)] {
            for path in ["body.items,'0'", "body,'items','0'"] {
                let sql = format!("SELECT {name}({path}) AS value FROM docs WHERE id = {id}");
                assert_eq!(scalar(&rt, &sql), expected, "{sql}");
            }
        }
        let predicate = format!("{name}(body.items,'0') = '1'");
        let update = format!("UPDATE docs SET id = 3 WHERE {predicate}");
        assert_eq!(exec(&rt, &update).affected_rows, 1, "{update}");
        let select = format!("SELECT id AS value FROM docs WHERE {predicate}");
        assert_eq!(scalar(&rt, &select), Value::Integer(3), "{select}");
        let delete = format!("DELETE FROM docs WHERE {predicate}");
        assert_eq!(exec(&rt, &delete).affected_rows, 1, "{delete}");
        let invalid = format!("DELETE FROM docs WHERE {name}(body.items,body.id) IS NULL");
        assert!(rt.execute_query(&invalid).is_err(), "{invalid}");
        assert_eq!(
            scalar(&rt, "SELECT id AS value FROM docs"),
            Value::Integer(2)
        );
    }
}

#[test]
fn json_functions_parse_identical_text_only_from_the_selected_sql_literal() {
    for input in [
        "COALESCE(body.candidate,'[1]')",
        "CASE WHEN id = 1 THEN body.items ELSE '[1]' END",
    ] {
        let rt = runtime();
        exec(&rt, "CREATE DOCUMENT docs");
        for doc in [
            r#"{"id":1,"items":"[1]","candidate":"[1]"}"#,
            r#"{"id":2,"items":"[1]"}"#,
        ] {
            exec(&rt, &format!("INSERT INTO docs DOCUMENT VALUES ({doc})"));
        }
        let path = format!("JSONB_EXTRACT_PATH_TEXT({input},'0')");
        for (id, kind, item) in [(1, "string", Value::Null), (2, "array", Value::text("1"))] {
            let sql = format!("SELECT JSON_TYPEOF({input}) AS value FROM docs WHERE id = {id}");
            assert_eq!(scalar(&rt, &sql), Value::text(kind), "{sql}");
            let sql = format!("SELECT {path} AS value FROM docs WHERE id = {id}");
            assert_eq!(scalar(&rt, &sql), item, "{sql}");
        }
        let sql = format!("DELETE FROM docs WHERE {path} = '1'");
        assert_eq!(exec(&rt, &sql).affected_rows, 1, "{sql}");
        assert_eq!(
            scalar(&rt, "SELECT id AS value FROM docs"),
            Value::Integer(1)
        );
    }
}

#[test]
fn native_json_projection_keeps_array_like_document_strings_as_text() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"n":"[1]","items":[1]})"#,
    );
    for family in ["JSON", "JSONB"] {
        let sql = format!(
            "SELECT n, body, JSON_BUILD_ARRAY({family}_TYPEOF(COALESCE(body.n,body.n)), \
             {family}_EXTRACT_PATH_TEXT(body.n,'0'), JSON_ARRAY_LENGTH(body.items)) AS value FROM docs"
        );
        assert_eq!(
            scalar(&rt, &sql),
            Value::Json(br#"["string",null,1]"#.to_vec()),
            "{sql}"
        );
    }
}

#[test]
fn document_assignments_keep_json_strings_distinct_from_sql_text_columns() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":1,"items":"[1]"})"#,
    );
    exec(
        &rt,
        r#"INSERT INTO docs DOCUMENT VALUES ({"id":2,"items":[1]})"#,
    );
    let update = "UPDATE docs SET first_item = JSON_EXTRACT_PATH_TEXT(body.items, '0')";
    assert_eq!(exec(&rt, update).affected_rows, 2);
    for (id, expected) in [(1, Value::Null), (2, Value::text("1"))] {
        let sql = format!("SELECT body.first_item AS value FROM docs WHERE id = {id}");
        assert_eq!(scalar(&rt, &sql), expected, "{sql}");
    }

    exec(
        &rt,
        "CREATE TABLE plain (id INTEGER, body JSON, n TEXT, label TEXT)",
    );
    exec(
        &rt,
        r#"INSERT INTO plain (id, body, n, label) VALUES (1, JSON_PARSE('{"n":"[1]"}'), '[1]', 'old')"#,
    );
    exec(&rt, "UPDATE plain SET label = JSONB_TYPEOF(plain.n)");
    assert_eq!(
        scalar(&rt, "SELECT label AS value FROM plain"),
        Value::text("array")
    );
    let sql = "SELECT body.body, body.n, JSON_BUILD_ARRAY(JSONB_TYPEOF(body.n), \
               JSONB_EXTRACT_PATH_TEXT(body.n,'0'), JSON_ARRAY_LENGTH(body.n)) AS value \
               FROM plain AS body";
    assert_eq!(
        scalar(&rt, sql),
        Value::Json(br#"["array","1",1]"#.to_vec())
    );
}

#[test]
fn document_json_functions_do_not_substitute_row_metadata_for_missing_fields() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    for doc in [
        r#"{"id":1,"label":"old","items":[1]}"#,
        r#"{"id":2,"label":"old","items":[1],"kind":"real"}"#,
        r#"{"id":3,"label":"old","items":[1],"kind":null}"#,
        r#"{"id":4,"label":"old","items":[1],"Kind":null}"#,
        r#"{"id":5,"label":"old","items":[1],"Kind":false,"N":1}"#,
    ] {
        exec(&rt, &format!("INSERT INTO docs DOCUMENT VALUES ({doc})"));
    }
    let update = "UPDATE docs SET label = CASE WHEN JSONB_TYPEOF(body.kind) = 'string' \
                  THEN 'changed' ELSE label END";
    assert_eq!(exec(&rt, update).affected_rows, 5);
    for (id, label, projected) in [
        (1, "old", "[null,1]"),
        (2, "changed", r#"["string",1]"#),
        (3, "old", r#"["null",1]"#),
        (4, "old", r#"["null",1]"#),
        (5, "old", r#"["boolean",1]"#),
    ] {
        let sql = format!("SELECT label AS value FROM docs WHERE id = {id}");
        assert_eq!(scalar(&rt, &sql), Value::text(label), "{sql}");
        let sql = format!(
            "SELECT id, body, JSON_BUILD_ARRAY(JSONB_TYPEOF(body.kind), \
                           JSON_ARRAY_LENGTH(body.items)) AS value FROM docs WHERE id = {id}"
        );
        assert_eq!(
            scalar(&rt, &sql),
            Value::Json(projected.as_bytes().to_vec()),
            "{sql}"
        );
    }
    let update = "UPDATE docs SET label = JSON_TYPEOF(COALESCE(docs.body.kind, '[1]'))";
    assert_eq!(exec(&rt, update).affected_rows, 5);
    for (id, kind) in [
        (1, "array"),
        (2, "string"),
        (3, "array"),
        (4, "array"),
        (5, "boolean"),
    ] {
        let sql = format!("SELECT label AS value FROM docs WHERE id = {id}");
        assert_eq!(scalar(&rt, &sql), Value::text(kind), "{sql}");
    }
    exec(
        &rt,
        "UPDATE docs SET label = JSONB_TYPEOF(body.n) WHERE id = 5",
    );
    assert_eq!(
        scalar(&rt, "SELECT label AS value FROM docs WHERE id = 5"),
        Value::text("number")
    );
    let delete = "DELETE FROM docs WHERE JSONB_TYPEOF(body.kind) = 'string'";
    assert_eq!(exec(&rt, delete).affected_rows, 1);
    for id in [1, 3, 4, 5] {
        let sql = format!("SELECT id AS value FROM docs WHERE id = {id}");
        assert_eq!(scalar(&rt, &sql), Value::Integer(id), "{sql}");
    }
}

#[test]
fn native_json_typeof_distinguishes_missing_fields_from_explicit_null() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT docs");
    for doc in [
        r#"{"id":1,"items":[1],"kind":"before"}"#,
        r#"{"id":2,"items":[1],"kind":"before","n":null}"#,
    ] {
        exec(&rt, &format!("INSERT INTO docs DOCUMENT VALUES ({doc})"));
    }
    let projection = "JSON_BUILD_ARRAY(JSON_TYPEOF(body.n),JSON_ARRAY_LENGTH(body.items))";
    exec(&rt, "UPDATE docs SET kind = JSON_TYPEOF(body.n)");
    for (id, json, kind) in [
        (1, "[null,1]", Value::Null),
        (2, r#"["null",1]"#, Value::text("null")),
    ] {
        let sql = format!("SELECT {projection} AS value FROM docs WHERE id = {id}");
        assert_eq!(
            scalar(&rt, &sql),
            Value::Json(json.as_bytes().to_vec()),
            "{sql}"
        );
        let sql = format!("SELECT body.kind AS value FROM docs WHERE id = {id}");
        assert_eq!(scalar(&rt, &sql), kind, "{sql}");
    }
    let delete = "DELETE FROM docs WHERE JSON_TYPEOF(body.n) = 'null'";
    assert_eq!(exec(&rt, delete).affected_rows, 1);
    assert_eq!(
        scalar(&rt, "SELECT id AS value FROM docs"),
        Value::Integer(1)
    );
    let delete = "DELETE FROM docs WHERE JSON_TYPEOF(body.n) IS NULL";
    assert_eq!(exec(&rt, delete).affected_rows, 1);
}

#[test]
fn every_catalog_function_has_a_public_sql_contract() {
    let catalog = FUNCTION_CATALOG
        .iter()
        .map(|entry| entry.name)
        .collect::<BTreeSet<_>>();
    let mut covered = BTreeSet::new();
    macro_rules! cover_case {
        ($name:expr, $sql:expr, $expected:expr) => {
            covered.insert($name)
        };
    }
    exact_function_cases!(cover_case);
    float_function_cases!(cover_case);
    covered.extend(AGGREGATE_FUNCTIONS);
    covered.extend(GEOGRAPHIC_FUNCTIONS);
    covered.extend(CONTEXT_FUNCTIONS);
    covered.extend(UUID_FUNCTIONS);

    assert_eq!(
        covered, catalog,
        "update the public-SQL journey whenever the native catalog changes"
    );
}

#[test]
fn json_ranges_use_the_decisive_bound_in_reads_and_writes() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE TABLE bounds_t (id INTEGER, p TEXT, flag BOOLEAN)",
    );
    exec(
        &rt,
        r#"INSERT INTO bounds_t (id,p,flag) VALUES (1,'["a"]',FALSE),(2,'["c"]',FALSE),(3,'[]',FALSE)"#,
    );
    let target = "JSON_EXTRACT_PATH_TEXT(p,'0')";
    let missing = "JSON_EXTRACT_PATH_TEXT(p,'9')";
    for (bounds, id) in [
        (format!("'b' AND {missing}"), 1),
        (format!("{missing} AND 'b'"), 2),
    ] {
        let predicate = format!("{target} NOT BETWEEN {bounds}");
        let read = format!("SELECT id AS value FROM bounds_t WHERE {predicate}");
        assert_eq!(scalar(&rt, &read), Value::Integer(id));
        let projected = format!("SELECT ({predicate}) AS value FROM bounds_t WHERE id={id}");
        assert_eq!(scalar(&rt, &projected), Value::Boolean(true));
        let unknown = format!("SELECT id FROM bounds_t WHERE ({predicate}) IS NULL");
        assert_eq!(exec(&rt, &unknown).result.records.len(), 2);
        let write = format!("UPDATE bounds_t SET flag=TRUE WHERE {predicate}");
        assert_eq!(exec(&rt, &write).affected_rows, 1);
        let remove = format!("DELETE FROM bounds_t WHERE ({predicate}) IS NULL AND id={id}");
        assert_eq!(exec(&rt, &remove).affected_rows, 0);
    }
    let check = format!(
        "SELECT ({missing} NOT BETWEEN 'a' AND JSON_TYPEOF(p)) AS value FROM bounds_t WHERE id=1"
    );
    assert_eq!(scalar(&rt, &check), Value::Null);
    let remove = format!("DELETE FROM bounds_t WHERE {target} NOT BETWEEN 'b' AND {missing}");
    assert_eq!(exec(&rt, &remove).affected_rows, 1);
    assert_eq!(
        scalar(&rt, "SELECT id AS value FROM bounds_t WHERE flag=TRUE"),
        Value::Integer(2)
    );
}

#[test]
fn json_coalesce_skips_unneeded_object_keys_and_checks_required_ones() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE choices (v TEXT, tagname TEXT)");
    exec(&rt, "INSERT INTO choices (v,tagname) VALUES ('kept',NULL)");
    let fallback = "JSON_EXTRACT_PATH_TEXT(JSON_BUILD_OBJECT(tagname,1),'x')";
    exec(&rt, &format!("UPDATE choices SET v=COALESCE(v,{fallback})"));
    assert!(rt
        .execute_query(&format!("UPDATE choices SET v=COALESCE(NULL,{fallback})"))
        .is_err());
    assert_eq!(
        scalar(&rt, "SELECT v AS value FROM choices"),
        Value::text("kept")
    );
}

#[test]
fn mixed_document_fields_do_not_abort_valid_json_path_filters() {
    let rt = runtime();
    exec(&rt, "CREATE DOCUMENT mixed_items");
    for doc in [
        r#"{"id":1,"items":[1]}"#,
        r#"{"id":2,"items":1}"#,
        r#"{"id":3,"items":"other"}"#,
        r#"{"id":4,"items":null}"#,
    ] {
        exec(
            &rt,
            &format!("INSERT INTO mixed_items DOCUMENT VALUES ({doc})"),
        );
    }
    let predicate = "JSON_EXTRACT_PATH_TEXT(body.items,'0')='1'";
    assert_eq!(
        exec(
            &rt,
            &format!("SELECT id FROM mixed_items WHERE {predicate}")
        )
        .result
        .records
        .len(),
        1
    );
    assert!(rt
        .execute_query("DELETE FROM mixed_items WHERE JSON_EXTRACT_PATH_TEXT(body.items,0) IS NULL")
        .is_err());
    assert_eq!(
        exec(
            &rt,
            &format!("DELETE FROM mixed_items WHERE NOT ({predicate})")
        )
        .affected_rows,
        0
    );
    assert_eq!(
        exec(&rt, &format!("DELETE FROM mixed_items WHERE {predicate}")).affected_rows,
        1
    );
    assert_eq!(
        exec(&rt, "SELECT id FROM mixed_items").result.records.len(),
        3
    );
}

#[test]
fn missing_json_paths_stay_unknown_in_negated_ranges_and_assignments() {
    let rt = runtime();
    exec(&rt, "CREATE TABLE t (id INTEGER, p TEXT, flag BOOLEAN)");
    exec(
        &rt,
        "INSERT INTO t (id,p,flag) VALUES (1,'[]',TRUE),(2,'[1]',FALSE)",
    );
    let deleted = exec(
        &rt,
        "DELETE FROM t WHERE JSON_EXTRACT_PATH_TEXT(p,'9') NOT BETWEEN 'a' AND JSON_TYPEOF(p)",
    );
    assert_eq!(deleted.affected_rows, 0);

    for (predicate, expected) in [
        ("JSON_EXTRACT_PATH_TEXT(p,'9') <> 'a'", Value::Null),
        ("'a' = JSON_EXTRACT_PATH_TEXT(p,'9')", Value::Null),
        ("NOT (JSON_EXTRACT_PATH_TEXT(p,'9') = 'a')", Value::Null),
        (
            "JSON_EXTRACT_PATH_TEXT(p,'9') = 'a' OR TRUE",
            Value::Boolean(true),
        ),
        (
            "JSON_EXTRACT_PATH_TEXT(p,'9') <> 'a' AND FALSE",
            Value::Boolean(false),
        ),
        (
            "JSON_EXTRACT_PATH_TEXT(p,'9') IS DISTINCT FROM 'a'",
            Value::Boolean(true),
        ),
    ] {
        let sql = format!("UPDATE t SET flag = {predicate}");
        exec(&rt, &sql);
        let rows = exec(&rt, "SELECT flag FROM t");
        assert_eq!(rows.result.records.len(), 2, "{sql}");
        for row in &rows.result.records {
            assert_eq!(row.get("flag"), Some(&expected), "{sql}");
        }
    }

    exec(
        &rt,
        r#"INSERT INTO t (id,p,flag) VALUES (3,'["abc"]',TRUE)"#,
    );
    for (bounds, expected) in [
        (
            "'a' AND JSON_TYPEOF(p)",
            [Value::Null, Value::Boolean(true), Value::Boolean(false)],
        ),
        (
            "'a' AND JSON_EXTRACT_PATH_TEXT(p,'9')",
            [Value::Null, Value::Boolean(true), Value::Null],
        ),
        (
            "JSON_EXTRACT_PATH_TEXT(p,'9') AND 'a'",
            [Value::Null, Value::Null, Value::Boolean(true)],
        ),
    ] {
        let sql = format!(
            "UPDATE t SET flag = LOWER(JSONB_EXTRACT_PATH_TEXT(p,'0')) NOT BETWEEN {bounds}"
        );
        exec(&rt, &sql);
        let rows = exec(&rt, "SELECT id, flag FROM t ORDER BY id");
        assert_eq!(rows.result.records.len(), expected.len(), "{sql}");
        for (row, flag) in rows.result.records.iter().zip(expected) {
            assert_eq!(row.get("flag"), Some(&flag), "{sql}");
        }
    }
}
