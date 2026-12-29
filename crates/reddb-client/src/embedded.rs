use std::path::PathBuf;
use std::sync::Arc;

use reddb_server::api::RedDBOptions;
use reddb_server::runtime::RedDBRuntime;
use reddb_types::Value as SchemaValue;

use crate::error::{ClientError, ErrorCode, Result};
use crate::params::IntoParams;
use crate::types::{BulkInsertResult, InsertResult, JsonValue, QueryResult, ValueOut};

pub struct EmbeddedClient {
    runtime: Arc<RedDBRuntime>,
}

impl std::fmt::Debug for EmbeddedClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmbeddedClient").finish_non_exhaustive()
    }
}

impl EmbeddedClient {
    pub fn open(path: PathBuf) -> Result<Self> {
        let options = RedDBOptions::embedded_single_file(path)
            .map_err(|e| ClientError::new(ErrorCode::IoError, e.to_string()))?;
        Self::open_with_options(options)
    }

    pub fn open_with_options(options: RedDBOptions) -> Result<Self> {
        let runtime = RedDBRuntime::with_options(options)
            .map_err(|e| ClientError::new(ErrorCode::IoError, e.to_string()))?;
        Ok(Self {
            runtime: Arc::new(runtime),
        })
    }

    pub fn in_memory() -> Result<Self> {
        Self::open_with_options(RedDBOptions::memory_only())
    }

    pub fn temporary() -> Result<Self> {
        Self::open_with_options(RedDBOptions::temporary())
    }

    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        let qr = self
            .runtime
            .execute_query(sql)
            .map_err(|e| ClientError::new(ErrorCode::QueryError, e.to_string()))?;
        Ok(query_result_from_runtime(&qr))
    }

    pub fn query_with<P: IntoParams>(&self, sql: &str, params: P) -> Result<QueryResult> {
        let params = params.into_params();
        if params.is_empty() {
            return self.query(sql);
        }
        let binds: Vec<SchemaValue> = params
            .into_iter()
            .map(crate::params::Value::into_schema_value)
            .collect();
        let qr = self
            .runtime
            .execute_query_with_params(sql, &binds)
            .map_err(|e| ClientError::new(ErrorCode::QueryError, e.to_string()))?;
        Ok(query_result_from_runtime(&qr))
    }

    pub fn execute_with<P: IntoParams>(&self, sql: &str, params: P) -> Result<QueryResult> {
        self.query_with(sql, params)
    }

    pub fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        let object = payload.as_object().ok_or_else(|| {
            ClientError::new(
                ErrorCode::QueryError,
                "insert payload must be a JSON object".to_string(),
            )
        })?;
        let column_names: Vec<String> = object.iter().map(|(k, _)| k.clone()).collect();
        let row: Vec<SchemaValue> = object
            .iter()
            .map(|(_, v)| json_value_to_schema_value(v))
            .collect();
        let outputs = reddb_server::RuntimeEntityPort::create_rows_batch_columnar_with_outputs(
            self.runtime.as_ref(),
            collection.to_string(),
            Arc::new(column_names),
            vec![row],
        )
        .map_err(|e| ClientError::new(ErrorCode::QueryError, e.to_string()))?;
        let rid = outputs.first().map(|output| output.id.raw().to_string());
        Ok(InsertResult {
            affected: outputs.len() as u64,
            rid: rid.clone(),
            id: rid,
        })
    }

    pub fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        if payloads.is_empty() {
            return Ok(BulkInsertResult {
                affected: 0,
                rids: Vec::new(),
                ids: Vec::new(),
            });
        }

        let objects: Vec<&[(String, JsonValue)]> = payloads
            .iter()
            .map(|p| {
                p.as_object().ok_or_else(|| {
                    ClientError::new(
                        ErrorCode::QueryError,
                        "bulk_insert payloads must be JSON objects".to_string(),
                    )
                })
            })
            .collect::<Result<_>>()?;

        if uniform_schema(&objects) {
            let column_names: Vec<String> = objects[0].iter().map(|(k, _)| k.clone()).collect();
            let ncols = column_names.len();
            let mut rows: Vec<Vec<SchemaValue>> = Vec::with_capacity(objects.len());
            for obj in &objects {
                let mut values = Vec::with_capacity(ncols);
                for (_, v) in obj.iter() {
                    values.push(json_value_to_schema_value(v));
                }
                rows.push(values);
            }
            let outputs = reddb_server::RuntimeEntityPort::create_rows_batch_columnar_with_outputs(
                self.runtime.as_ref(),
                collection.to_string(),
                Arc::new(column_names),
                rows,
            )
            .map_err(|e| ClientError::new(ErrorCode::QueryError, e.to_string()))?;
            let rids: Vec<String> = outputs
                .iter()
                .map(|output| output.id.raw().to_string())
                .collect();
            return Ok(BulkInsertResult {
                affected: outputs.len() as u64,
                rids: rids.clone(),
                ids: rids,
            });
        }

        let mut affected = 0u64;
        let mut ids = Vec::with_capacity(objects.len());
        for object in &objects {
            let payload = JsonValue::Object(object.to_vec());
            let result = self.insert(collection, &payload)?;
            affected += result.affected;
            if let Some(id) = result.id {
                ids.push(id);
            }
        }
        Ok(BulkInsertResult {
            affected,
            rids: ids.clone(),
            ids,
        })
    }

    pub fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        let rid = rid.replace('\'', "''");
        let sql = format!("DELETE FROM {collection} WHERE rid = '{rid}'");
        let qr = self
            .runtime
            .execute_query(&sql)
            .map_err(|e| ClientError::new(ErrorCode::QueryError, e.to_string()))?;
        Ok(qr.affected_rows)
    }

    pub fn close(&self) -> Result<()> {
        self.runtime
            .checkpoint()
            .map_err(|e| ClientError::new(ErrorCode::IoError, e.to_string()))
    }

    pub fn version() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }
}

fn uniform_schema(objects: &[&[(String, JsonValue)]]) -> bool {
    let Some((first, rest)) = objects.split_first() else {
        return true;
    };
    let ncols = first.len();
    for row in rest {
        if row.len() != ncols {
            return false;
        }
        for ((k1, _), (k2, _)) in first.iter().zip(row.iter()) {
            if k1 != k2 {
                return false;
            }
        }
    }
    true
}

fn json_value_to_schema_value(v: &JsonValue) -> SchemaValue {
    match v {
        JsonValue::Null => SchemaValue::Null,
        JsonValue::Bool(b) => SchemaValue::Boolean(*b),
        JsonValue::Number(n) => {
            if n.is_finite() && n.fract() == 0.0 && *n >= i64::MIN as f64 && *n <= i64::MAX as f64 {
                SchemaValue::Integer(*n as i64)
            } else {
                SchemaValue::Float(*n)
            }
        }
        JsonValue::String(s) => SchemaValue::Text(std::sync::Arc::from(s.as_str())),
        JsonValue::Array(_) | JsonValue::Object(_) => {
            SchemaValue::Text(std::sync::Arc::from(v.to_json_string()))
        }
    }
}

pub fn query_result_from_runtime(qr: &reddb_server::runtime::RuntimeQueryResult) -> QueryResult {
    let columns = if qr.result.columns.is_empty() {
        qr.result
            .records
            .first()
            .map(|record| {
                let mut keys: Vec<String> = record
                    .column_names()
                    .iter()
                    .map(|key| key.to_string())
                    .collect();
                keys.sort();
                keys
            })
            .unwrap_or_default()
    } else {
        qr.result.columns.clone()
    };

    let rows = qr
        .result
        .records
        .iter()
        .map(|record| {
            columns
                .iter()
                .map(|column| {
                    let value = record
                        .get(column)
                        .map(schema_value_to_value_out)
                        .unwrap_or(ValueOut::Null);
                    (column.clone(), value)
                })
                .collect()
        })
        .collect();

    QueryResult {
        statement: qr.statement_type.to_string(),
        affected: qr.affected_rows,
        columns,
        rows,
        notice: qr.notice.clone(),
    }
}

fn schema_value_to_value_out(v: &SchemaValue) -> ValueOut {
    match v {
        SchemaValue::Null => ValueOut::Null,
        SchemaValue::Boolean(b) => ValueOut::Bool(*b),
        SchemaValue::Integer(n) => ValueOut::Integer(*n),
        SchemaValue::UnsignedInteger(n) => i64::try_from(*n)
            .map(ValueOut::Integer)
            .unwrap_or_else(|_| ValueOut::String(n.to_string())),
        SchemaValue::Float(n) => ValueOut::Float(*n),
        SchemaValue::DecimalText(s) => ValueOut::String(s.clone()),
        SchemaValue::BigInt(n) => ValueOut::Integer(*n),
        SchemaValue::TimestampMs(n) | SchemaValue::Timestamp(n) | SchemaValue::Duration(n) => {
            ValueOut::Integer(*n)
        }
        SchemaValue::Decimal(_) => ValueOut::String(v.display_string()),
        SchemaValue::Password(_) | SchemaValue::Secret(_) => ValueOut::String("***".to_string()),
        SchemaValue::Json(bytes) => {
            reddb_server::json::from_slice::<reddb_server::json::Value>(bytes)
                .ok()
                .and_then(|json| reddb_server::json::to_string(&json).ok())
                .map(ValueOut::String)
                .unwrap_or(ValueOut::Null)
        }
        SchemaValue::Text(s) => ValueOut::String(s.to_string()),
        SchemaValue::Email(s)
        | SchemaValue::Url(s)
        | SchemaValue::NodeRef(s)
        | SchemaValue::EdgeRef(s) => ValueOut::String(s.clone()),
        other => ValueOut::String(format!("{other}")),
    }
}

#[cfg(test)]
mod value_out_tests {
    use super::*;

    #[test]
    fn conversion_preserves_the_arms_the_cli_relied_on() {
        assert_eq!(
            schema_value_to_value_out(&SchemaValue::DecimalText("1.250".to_string())),
            ValueOut::String("1.250".to_string()),
        );
        assert_eq!(
            schema_value_to_value_out(&SchemaValue::Decimal(1_234_567)),
            ValueOut::String("123.4567".to_string()),
        );
        assert_eq!(
            schema_value_to_value_out(&SchemaValue::Json(b"{\"b\": 2, \"a\": 1}".to_vec())),
            ValueOut::String("{\"a\":1,\"b\":2}".to_string()),
        );
        assert_eq!(
            schema_value_to_value_out(&SchemaValue::UnsignedInteger(7)),
            ValueOut::Integer(7),
        );
        assert_eq!(
            schema_value_to_value_out(&SchemaValue::UnsignedInteger(u64::MAX)),
            ValueOut::String(u64::MAX.to_string()),
        );
    }
}
