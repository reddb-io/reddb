//! Public value types — kept dependency-free on purpose so that
//! `reddb-client` does not force a serde version on consumers.
//!
//! Users that want to plug serde in can implement their own
//! conversions on top of these types. They mirror the JSON-RPC
//! shapes documented in `PLAN_DRIVERS.md`.

use std::fmt;

/// A small, hand-rolled JSON value used for `insert` / `bulk_insert`
/// payloads. We intentionally do not depend on `serde_json` so that
/// downstream crates can pick their own serde major version.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

impl JsonValue {
    pub fn null() -> Self {
        JsonValue::Null
    }

    pub fn bool(b: bool) -> Self {
        JsonValue::Bool(b)
    }

    pub fn number(n: impl Into<f64>) -> Self {
        JsonValue::Number(n.into())
    }

    pub fn string(s: impl Into<String>) -> Self {
        JsonValue::String(s.into())
    }

    pub fn object<I, K>(entries: I) -> Self
    where
        I: IntoIterator<Item = (K, JsonValue)>,
        K: Into<String>,
    {
        JsonValue::Object(entries.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }

    pub fn array<I>(items: I) -> Self
    where
        I: IntoIterator<Item = JsonValue>,
    {
        JsonValue::Array(items.into_iter().collect())
    }

    pub fn as_object(&self) -> Option<&[(String, JsonValue)]> {
        match self {
            JsonValue::Object(entries) => Some(entries.as_slice()),
            _ => None,
        }
    }

    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        write_json(self, &mut out);
        out
    }
}

fn write_json(value: &JsonValue, out: &mut String) {
    match value {
        JsonValue::Null => out.push_str("null"),
        JsonValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        JsonValue::Number(n) if n.is_finite() => {
            reddb_types::json::Value::Number(*n)
                .write_compact_to(out)
                .expect("finite number written to String");
        }
        // Preserve invalid input until the fallible parameter boundary rejects it.
        JsonValue::Number(n) => out.push_str(&n.to_string()),
        JsonValue::String(s) => {
            reddb_types::serde_json::write_quoted_string(out, s).expect("write to String");
        }
        JsonValue::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(item, out);
            }
            out.push(']');
        }
        JsonValue::Object(entries) => {
            out.push('{');
            for (i, (k, v)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                reddb_types::serde_json::write_quoted_string(out, k).expect("write to String");
                out.push(':');
                write_json(v, out);
            }
            out.push('}');
        }
    }
}

/// A scalar value as it comes out of a query. Mirrors the JSON-RPC
/// row shape but with native Rust types.
#[derive(Debug, Clone, PartialEq)]
pub enum ValueOut {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    String(String),
}

impl fmt::Display for ValueOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ValueOut::Null => f.write_str("null"),
            ValueOut::Bool(b) => write!(f, "{b}"),
            ValueOut::Integer(n) => write!(f, "{n}"),
            ValueOut::Float(n) => write!(f, "{n}"),
            ValueOut::String(s) => write!(f, "{s}"),
        }
    }
}

/// Shape returned by [`crate::Reddb::query`]. Field order matches
/// the JSON-RPC protocol so cross-language tests are trivial.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub statement: String,
    pub affected: u64,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<(String, ValueOut)>>,
    pub notice: Option<String>,
}

pub type Row = Vec<(String, ValueOut)>;

#[derive(Debug, Clone, Default)]
pub struct ListOptions<'a> {
    pub filter: Option<&'a str>,
    pub order_by: Option<&'a str>,
    pub limit: Option<u64>,
}

impl<'a> ListOptions<'a> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn filter(mut self, filter: &'a str) -> Self {
        self.filter = Some(filter);
        self
    }

    pub fn order_by(mut self, order_by: &'a str) -> Self {
        self.order_by = Some(order_by);
        self
    }

    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }
}

#[derive(Debug, Clone)]
pub struct ListResult {
    pub items: Vec<Row>,
    pub affected: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteResult {
    pub affected: u64,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistsResult {
    pub exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DocumentItem {
    pub rid: String,
    pub fields: Row,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KvItem {
    pub collection: String,
    pub key: String,
    pub value: ValueOut,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KvWatchEvent {
    pub key: String,
    pub op: String,
    pub before: serde_json::Value,
    pub after: serde_json::Value,
    pub lsn: u64,
    pub committed_at: u64,
    pub dropped_event_count: u64,
}

impl QueryResult {
    /// Build a `QueryResult` from the JSON envelope the server
    /// emits in a `Result` frame.
    pub fn from_envelope(value: serde_json::Value) -> Self {
        let Some(obj) = value.as_object() else {
            return Self {
                statement: String::new(),
                affected: 0,
                columns: Vec::new(),
                rows: Vec::new(),
                notice: None,
            };
        };
        let result_obj = obj.get("result").and_then(|v| v.as_object()).unwrap_or(obj);
        let canonical_query = obj.contains_key("query") && obj.contains_key("result");
        let statement = obj
            .get("statement_type")
            .or_else(|| {
                if canonical_query {
                    None
                } else {
                    obj.get("statement")
                }
            })
            .and_then(|v| v.as_str())
            // Canonical SELECT envelopes omit statement_type; their statement
            // field describes the result model (e.g. "table"), not the verb.
            .unwrap_or(if canonical_query { "select" } else { "" })
            .to_string();
        let affected = obj
            .get("affected")
            .or_else(|| obj.get("affected_rows"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let columns: Vec<String> = result_obj
            .get("columns")
            .and_then(|v| v.as_array())
            .map(|cols| {
                cols.iter()
                    .filter_map(|col| col.as_str().map(ToOwned::to_owned))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let row_values = result_obj
            .get("records")
            .or_else(|| result_obj.get("rows"))
            .and_then(|v| v.as_array());
        let rows = row_values
            .map(|records| {
                records
                    .iter()
                    .map(|record| parse_record(record, &columns))
                    .collect()
            })
            .unwrap_or_default();
        Self {
            statement,
            affected,
            columns,
            rows,
            notice: obj
                .get("notice")
                .and_then(|v| v.as_str())
                .map(ToOwned::to_owned),
        }
    }
}

fn parse_record(record: &serde_json::Value, columns: &[String]) -> Vec<(String, ValueOut)> {
    let Some(record_obj) = record.as_object() else {
        return Vec::new();
    };
    let values = record_obj
        .get("values")
        .and_then(|v| v.as_object())
        .unwrap_or(record_obj);
    if columns.is_empty() {
        return values
            .iter()
            .map(|(key, value)| (key.clone(), json_to_value_out(value)))
            .collect();
    }
    columns
        .iter()
        .map(|column| {
            (
                column.clone(),
                values
                    .get(column)
                    .map(json_to_value_out)
                    .unwrap_or(ValueOut::Null),
            )
        })
        .collect()
}

/// The largest whole number up to which a JSON number is exact in every client.
const MAX_JSON_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// A number that the server writes as an object of one text, because a JSON
/// number can't hold it. It does so only when it has to: `{"$int":"5"}` is a
/// document of the user.
fn exact_number(value: &serde_json::Value) -> Option<ValueOut> {
    let object = value.as_object().filter(|object| object.len() == 1)?;
    let (form, text) = object.iter().next()?;
    let text = text.as_str()?;
    match form.as_str() {
        "$int" => {
            let number: i64 = text.parse().ok()?;
            (number.unsigned_abs() > MAX_JSON_SAFE_INTEGER).then_some(ValueOut::Integer(number))
        }
        "$uint" => {
            let number: u64 = text.parse().ok()?;
            (number > MAX_JSON_SAFE_INTEGER).then(|| {
                i64::try_from(number)
                    .map_or_else(|_| ValueOut::String(number.to_string()), ValueOut::Integer)
            })
        }
        "$decimal" => serde_json::from_str::<serde_json::Number>(text)
            .is_ok()
            .then(|| ValueOut::String(text.to_string())),
        "$float" => match text {
            "NaN" => Some(ValueOut::Float(f64::NAN)),
            "Infinity" => Some(ValueOut::Float(f64::INFINITY)),
            "-Infinity" => Some(ValueOut::Float(f64::NEG_INFINITY)),
            _ => None,
        },
        _ => None,
    }
}

/// A list with its exact numbers as plain ones. The server writes no such forms
/// inside a document, so what looks like one there belongs to the user.
fn plain_list(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Array(items) => items.iter().map(plain_list).collect(),
        value => match exact_number(value) {
            Some(ValueOut::Integer(number)) => number.into(),
            Some(ValueOut::String(digits)) => match digits.parse::<u64>() {
                Ok(number) => number.into(),
                Err(_) => digits.into(),
            },
            _ => value.clone(),
        },
    }
}

pub(crate) fn json_to_value_out(value: &serde_json::Value) -> ValueOut {
    match value {
        serde_json::Value::Null => ValueOut::Null,
        serde_json::Value::Bool(value) => ValueOut::Bool(*value),
        serde_json::Value::Number(value) => {
            if let Some(n) = value.as_i64() {
                ValueOut::Integer(n)
            } else if let Some(n) = value.as_f64() {
                ValueOut::Float(n)
            } else {
                ValueOut::String(value.to_string())
            }
        }
        serde_json::Value::String(value) => ValueOut::String(value.clone()),
        serde_json::Value::Array(_) => ValueOut::String(plain_list(value).to_string()),
        serde_json::Value::Object(_) => {
            exact_number(value).unwrap_or_else(|| ValueOut::String(value.to_string()))
        }
    }
}

#[derive(Debug, Clone)]
pub struct InsertResult {
    pub affected: u64,
    /// Present when the engine surfaces an inserted RedDB ID.
    pub rid: Option<String>,
    /// Legacy alias for `rid`.
    pub id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkInsertResult {
    pub affected: u64,
    /// Present when the engine surfaces inserted RedDB IDs for the batch.
    pub rids: Vec<String>,
    /// Legacy alias for `rids`.
    pub ids: Vec<String>,
}

#[cfg(test)]
mod query_envelope_tests {
    use super::{json_to_value_out, QueryResult, ValueOut};
    use serde_json::json;

    /// B-1168: a program got `{"$int":"9007199254740993"}` as a text.
    #[test]
    fn numbers_that_json_cannot_hold_are_numbers() {
        let text = |text: &str| ValueOut::String(text.to_string());
        for (json, expected) in [
            (
                json!({"$int": "9007199254740993"}),
                ValueOut::Integer(9007199254740993),
            ),
            (
                json!({"$int": i64::MIN.to_string()}),
                ValueOut::Integer(i64::MIN),
            ),
            (
                json!({"$uint": "9007199254740993"}),
                ValueOut::Integer(9007199254740993),
            ),
            (
                json!({"$uint": u64::MAX.to_string()}),
                text("18446744073709551615"),
            ),
            (json!({"$decimal": "123.4567"}), text("123.4567")),
            (
                json!({"$float": "-Infinity"}),
                ValueOut::Float(f64::NEG_INFINITY),
            ),
            (json!(1e300), ValueOut::Float(1e300)),
            (
                json!([1, {"$int": "-9007199254740993"}, [{"$uint": u64::MAX.to_string()}]]),
                text("[1,-9007199254740993,[18446744073709551615]]"),
            ),
        ] {
            assert_eq!(json_to_value_out(&json), expected, "{json}");
        }
        let nan = json_to_value_out(&json!({"$float": "NaN"}));
        assert!(matches!(nan, ValueOut::Float(number) if number.is_nan()));
    }

    #[test]
    fn a_document_that_looks_like_a_number_stays_a_document() {
        for json in [
            json!({"$int": "5"}),
            json!({"$int": "x"}),
            json!({"$int": 9007199254740993_i64}),
            json!({"$uint": "7"}),
            json!({"$int": "9007199254740993", "unit": "m"}),
            json!({"size": {"$int": "9007199254740993"}}),
            json!([{"size": {"$int": "9007199254740993"}}, {"$int": "5"}]),
        ] {
            assert_eq!(json_to_value_out(&json), ValueOut::String(json.to_string()));
        }
    }

    #[test]
    fn canonical_dml_retains_verb_and_affected_count() {
        let result = QueryResult::from_envelope(json!({
            "ok": true, "query": "INSERT INTO t (id) VALUES (1)",
            "statement": "table", "statement_type": "insert", "affected_rows": 1,
            "result": {"columns": [], "records": []}
        }));
        assert_eq!(result.statement, "insert");
        assert_eq!(result.affected, 1);
    }

    #[test]
    fn canonical_select_uses_verb_instead_of_result_model() {
        let result = QueryResult::from_envelope(json!({
            "ok": true, "query": "SELECT id FROM t", "statement": "table",
            "result": {"columns": ["id"], "records": [{"values": {"id": 1}}]}
        }));
        assert_eq!(result.statement, "select");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.affected, 0);
    }

    #[test]
    fn legacy_summary_keeps_its_verb_and_affected_count() {
        let result = QueryResult::from_envelope(json!({"statement": "delete", "affected": 2}));
        assert_eq!(result.statement, "delete");
        assert_eq!(result.affected, 2);
    }
}
