use super::{
    entity_payload, CreateEntityOutput, CreateRowInput, CreateRowsBatchInput, EntityUseCases,
};
use crate::json::Value as JsonValue;
use crate::json_field::SerializedJsonField;
use crate::runtime::batch_insert::{
    insert_durable_receipt, lock_durable_commit, lookup_durable_receipt, unix_time_ms,
    BatchInsertError, BatchTransaction, DurableReceipt,
};
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use reddb_types::Value;

#[derive(Debug)]
pub(crate) enum BatchOutcome {
    Inserted {
        count: usize,
        receipt_body: Option<Vec<u8>>,
    },
    Replayed(DurableReceipt),
    Rejected(BatchInsertError),
    Failed(RedDBError),
}

pub(crate) fn execute(
    runtime: &RedDBRuntime,
    collection: &str,
    items: &[JsonValue],
    idempotency_key: Option<&str>,
) -> BatchOutcome {
    let config = runtime.batch_insert_config();
    let key = idempotency_key.filter(|k| !k.is_empty());
    let lookup = |key: &str| match lookup_durable_receipt(runtime, collection, key, unix_time_ms())
    {
        Ok(Some(receipt)) => Some(BatchOutcome::Replayed(receipt)),
        Ok(None) => None,
        Err(error) => Some(BatchOutcome::Failed(error)),
    };
    if let Some(key) = key {
        let connection_id = crate::runtime::execution_context::current_connection_id();
        if runtime.connection_in_transaction(connection_id) {
            return BatchOutcome::Failed(RedDBError::invalid_op(
                "batch Idempotency-Key is autocommit-only",
            ));
        }
        if let Some(hit) = lookup(key) {
            return hit;
        }
    }
    let count = items.len();
    if count > config.max_rows {
        return BatchOutcome::Rejected(BatchInsertError::BatchTooLarge {
            limit: config.max_rows,
            got: count,
        });
    }
    let mut rows = Vec::with_capacity(count);
    let store = runtime.db().store();
    for (index, item) in items.iter().enumerate() {
        let input = match entity_payload::parse_create_row_input(collection.to_string(), item) {
            Ok(input) => input,
            Err(err) => {
                return BatchOutcome::Rejected(BatchInsertError::RowParseFailure {
                    index,
                    reason: err.to_string(),
                });
            }
        };
        if let Some(reason) = schema_validate_row(store.as_ref(), &input) {
            return BatchOutcome::Rejected(BatchInsertError::RowSchemaRejected { index, reason });
        }
        rows.push(input);
    }
    let Some(key) = key else {
        return match create_rows_batch(runtime, collection, rows) {
            Ok(_) => BatchOutcome::Inserted {
                count,
                receipt_body: None,
            },
            Err(error) => BatchOutcome::Failed(error),
        };
    };
    let _commit = lock_durable_commit(collection, key);
    if let Some(hit) = lookup(key) {
        return hit;
    }
    let body = inserted_body(count);
    let window_ms = u64::try_from(config.idempotency_window.as_millis()).unwrap_or(u64::MAX);
    let expires_at_ms = unix_time_ms().saturating_add(window_ms);
    match commit_with_receipt(runtime, collection, rows, key, &body, expires_at_ms) {
        Ok(()) => BatchOutcome::Inserted {
            count,
            receipt_body: Some(body),
        },
        Err(error) => match lookup_durable_receipt(runtime, collection, key, unix_time_ms()) {
            Ok(Some(receipt)) => BatchOutcome::Replayed(receipt),
            _ => BatchOutcome::Failed(error),
        },
    }
}

pub(crate) fn create_rows_batch(
    runtime: &RedDBRuntime,
    collection: &str,
    rows: Vec<CreateRowInput>,
) -> RedDBResult<Vec<CreateEntityOutput>> {
    EntityUseCases::new(runtime).create_rows_batch(CreateRowsBatchInput {
        collection: collection.to_string(),
        rows,
        suppress_events: false,
    })
}

fn commit_with_receipt(
    runtime: &RedDBRuntime,
    collection: &str,
    rows: Vec<CreateRowInput>,
    idempotency_key: &str,
    body: &[u8],
    expires_at_ms: u64,
) -> RedDBResult<()> {
    let transaction = BatchTransaction::begin(runtime)?;
    runtime.with_deferred_store_wal_if_transaction(|| {
        create_rows_batch(runtime, collection, rows)?;
        insert_durable_receipt(
            runtime,
            collection,
            idempotency_key,
            200,
            body,
            expires_at_ms,
        )
    })?;
    transaction.commit().map(|_| ())
}

fn schema_validate_row(
    store: &crate::storage::unified::UnifiedStore,
    input: &CreateRowInput,
) -> Option<String> {
    use crate::runtime::analytics_schema_registry as reg;
    let text_field = |name: &str| {
        input.fields.iter().find_map(|(k, v)| match v {
            Value::Text(t) if k.eq_ignore_ascii_case(name) => Some(t.to_string()),
            _ => None,
        })
    };
    let event_name = text_field("event_name")?;
    reg::latest(store, &event_name)?;
    let payload_json = text_field("payload").unwrap_or_else(|| "{}".to_string());
    reg::validate(store, &event_name, &payload_json)
        .err()
        .map(|err| reg::validation_error_to_reddb(err).to_string())
}

fn inserted_body(count: usize) -> Vec<u8> {
    crate::json!({ "ok": true, "count": count as f64 })
        .to_string_compact()
        .into_bytes()
}

impl BatchOutcome {
    pub(crate) fn into_json(self) -> Vec<u8> {
        let body = match self {
            Self::Inserted {
                count,
                receipt_body,
            } => return receipt_body.unwrap_or_else(|| inserted_body(count)),
            Self::Replayed(receipt) => return receipt.body,
            Self::Rejected(error) => {
                let mut object =
                    crate::json_map!({ "ok": false, "code": error.code().to_string() });
                let message = SerializedJsonField::tainted(&error.message());
                object.insert("error".to_string(), message.clone());
                object.insert("message".to_string(), message);
                if let Some(index) = error.row_index() {
                    object.insert("row_index".to_string(), JsonValue::Number(index as f64));
                }
                JsonValue::Object(object)
            }
            Self::Failed(error) => crate::json!({
                "ok": false,
                "error": SerializedJsonField::tainted(&error.to_string()),
            }),
        };
        body.to_string_compact().into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::execution_context::{current_connection_id, SessionTenantGuard};

    #[test]
    fn fresh_batch_reports_count_and_only_encodes_a_durable_receipt_when_keyed() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE events (id INTEGER)");
        let rows = [crate::json!({ "fields": crate::json!({ "id": 1 }) })];
        let plain = execute(&runtime, "events", &rows, None);
        assert!(matches!(
            plain,
            BatchOutcome::Inserted {
                count: 1,
                receipt_body: None
            }
        ));
        let connection = current_connection_id();
        let saved = execute(&runtime, "events", &rows, Some("key"));
        assert!(matches!(
            saved,
            BatchOutcome::Inserted {
                count: 1,
                receipt_body: Some(_)
            }
        ));
        assert_eq!(current_connection_id(), connection);
        assert_eq!(saved.into_json(), plain.into_json());
    }

    #[test]
    fn replay_precedes_validation_but_respects_the_transaction_and_tenant() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE events (id INTEGER)");
        let receipt = br#"{"ok":true, "count":7}"#;
        insert_durable_receipt(&runtime, "events", "token", 200, receipt, u64::MAX)
            .expect("seed the existing durable receipt");
        let retry = || execute(&runtime, "events", &[JsonValue::Null], Some("token"));
        assert_eq!(retry().into_json(), receipt.to_vec());
        runtime.exec("BEGIN");
        assert!(matches!(
            retry(),
            BatchOutcome::Failed(RedDBError::InvalidOperation(message))
                if message.contains("autocommit-only")
        ));
        runtime.exec("ROLLBACK");
        let _tenant = SessionTenantGuard::install(Some("other".to_string()));
        assert!(matches!(
            retry(),
            BatchOutcome::Rejected(BatchInsertError::RowParseFailure { index: 0, .. })
        ));
    }
}
