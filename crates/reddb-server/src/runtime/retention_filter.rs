use crate::physical::CollectionContract;
use crate::storage::query::unified::UnifiedRecord;
use reddb_types::Value;

pub(crate) fn apply(records: &mut Vec<UnifiedRecord>, contract: Option<&CollectionContract>) {
    if let Some(retained) = retained_rows(contract) {
        records.retain(retained);
    }
}

pub(super) fn retained_rows(
    contract: Option<&CollectionContract>,
) -> Option<impl Fn(&UnifiedRecord) -> bool> {
    let contract = contract?;
    if contract.retention_column.is_some() {
        return None;
    }
    let retention_ms = contract.retention_duration_ms?;
    let ts_column = resolve_timestamp_column(contract)?;
    let now_ms = current_unix_ms();
    let cutoff = now_ms.saturating_sub(retention_ms as u128);

    Some(move |record: &UnifiedRecord| match record.get(&ts_column) {
        Some(value) => envelope_as_unix_ms(&ts_column, value)
            .or_else(|| value_as_unix_ms(value))
            .map(|ts| (ts as u128) >= cutoff)
            .unwrap_or(true),
        None => true,
    })
}

pub(crate) fn explicit_policy_expired(
    contract: &CollectionContract,
    entity: &crate::storage::UnifiedEntity,
    now_ms: u64,
) -> bool {
    let Some((column, retention_ms)) = contract
        .retention_column
        .as_deref()
        .zip(contract.retention_duration_ms)
    else {
        return false;
    };
    let timestamp = entity
        .data
        .as_row()
        .and_then(|row| row.get_field(column))
        .and_then(|value| match value {
            Value::Timestamp(seconds) => Some(i128::from(*seconds) * 1_000),
            Value::TimestampMs(millis) => Some(i128::from(*millis)),
            Value::Date(days) => Some(i128::from(*days) * 86_400_000),
            _ => None,
        });
    timestamp.is_some_and(|ts| ts + i128::from(retention_ms) <= i128::from(now_ms))
}

pub(crate) fn resolve_timestamp_column(contract: &CollectionContract) -> Option<String> {
    if let Some(column) = &contract.retention_column {
        return Some(column.clone());
    }
    if contract.timestamps_enabled {
        return Some("created_at".to_string());
    }
    contract
        .declared_columns
        .iter()
        .find(|column| is_temporal_data_type(&column.data_type))
        .map(|column| column.name.clone())
}

fn is_temporal_data_type(data_type: &str) -> bool {
    matches!(
        data_type.to_ascii_uppercase().as_str(),
        "TIMESTAMP" | "TIMESTAMPMS" | "TIMESTAMP_MS" | "DATETIME" | "DATE"
    )
}

fn envelope_as_unix_ms(column: &str, value: &Value) -> Option<i64> {
    const FIRST_STORED_MS: u64 = 100_000_000_000;
    match value {
        Value::UnsignedInteger(seconds)
            if matches!(column, "created_at" | "updated_at") && *seconds < FIRST_STORED_MS =>
        {
            Some(*seconds as i64 * 1_000 + 999)
        }
        _ => None,
    }
}

fn value_as_unix_ms(value: &Value) -> Option<i64> {
    match value {
        Value::TimestampMs(v) => Some(*v),
        Value::Timestamp(v) => Some(v.saturating_mul(1_000)),
        Value::BigInt(v) => Some(*v),
        Value::UnsignedInteger(v) => i64::try_from(*v).ok(),
        Value::Integer(v) => Some(*v),
        _ => None,
    }
}

fn current_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{CollectionModel, SchemaMode};
    use crate::physical::{CollectionContract, ContractOrigin, DeclaredColumnContract};
    use crate::storage::query::unified::{sys_key_created_at, UnifiedRecord};
    use std::sync::Arc;

    #[test]
    fn explicit_retention_sweeps_at_the_deadline() {
        let runtime = crate::RedDBRuntime::in_memory().unwrap();
        let now_ms = super::current_unix_ms() as u64;
        let event_time = now_ms + 3_600_000;
        for sql in [
            "CREATE TABLE retention_boundary (id INT, occurred_at TIMESTAMPMS NOT NULL)"
                .to_string(),
            format!("INSERT INTO retention_boundary (id, occurred_at) VALUES (1, {event_time})"),
            "ALTER COLLECTION retention_boundary SET RETENTION 1500 ms ON occurred_at".to_string(),
        ] {
            runtime
                .execute_query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let select = "SELECT id FROM retention_boundary";
        runtime.sweep_retention_tick_at(1024, event_time + 1_499);
        assert_eq!(
            runtime.execute_query(select).unwrap().result.records.len(),
            1
        );
        runtime.sweep_retention_tick_at(1024, event_time + 1_500);
        runtime
            .execute_query("ALTER COLLECTION retention_boundary UNSET RETENTION")
            .unwrap();
        assert!(runtime
            .execute_query(select)
            .unwrap()
            .result
            .records
            .is_empty());
    }

    #[test]
    fn explicit_retention_rechecks_each_locked_candidate_in_a_mixed_batch() {
        let runtime = crate::RedDBRuntime::in_memory().unwrap();
        let event = super::current_unix_ms() as u64 + 3_600_000;
        for sql in [
            "CREATE TABLE deadlines (id INT, at_ms TIMESTAMPMS NOT NULL)".to_string(),
            format!(
                "INSERT INTO deadlines (id, at_ms) VALUES (1, {}), (2, {event}), (3, {})",
                event - 1,
                event + 1
            ),
            "ALTER COLLECTION deadlines SET RETENTION 1500 ms ON at_ms".to_string(),
        ] {
            runtime.execute_query(&sql).unwrap();
        }
        runtime.sweep_retention_tick_at(1024, event + 1_500);
        runtime
            .execute_query("ALTER COLLECTION deadlines UNSET RETENTION")
            .unwrap();
        let rows = runtime
            .execute_query("SELECT id FROM deadlines")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("id"), Some(&Value::Integer(3)));
    }

    #[test]
    fn per_row_ttl_sweeps_at_the_projected_deadline() {
        let runtime = crate::RedDBRuntime::in_memory().unwrap();
        runtime
            .execute_query("CREATE TABLE ttl_boundary (id INT)")
            .unwrap();
        let before_ms = super::current_unix_ms() as u64;
        runtime
            .execute_query("INSERT INTO ttl_boundary (id) VALUES (1) WITH TTL 1 h")
            .unwrap();
        let after_ms = super::current_unix_ms() as u64;
        runtime
            .execute_query("INSERT INTO ttl_boundary (id) VALUES (2)")
            .unwrap();
        let db = runtime.db();
        let manager = db.store().get_collection("ttl_boundary").unwrap();
        let entries = manager.metadata_expiry_entries();
        assert_eq!(entries.len(), 1);
        let (deadline, id) = entries[0];
        let entity = manager.get(id).unwrap();
        assert!(
            deadline >= before_ms.saturating_add(3_600_000)
                && deadline <= after_ms.saturating_add(3_600_000),
            "expected authoritative millisecond deadline in [{}, {}], got {deadline}",
            before_ms.saturating_add(3_600_000),
            after_ms.saturating_add(3_600_000)
        );
        assert!(!db
            .try_entity_expired_at("ttl_boundary", &entity, deadline - 1)
            .unwrap());
        assert!(db
            .try_entity_expired_at("ttl_boundary", &entity, deadline)
            .unwrap());
        assert_eq!(runtime.sweep_individual_ttl_tick_at(1024, deadline - 1), 0);
        assert_eq!(runtime.sweep_individual_ttl_tick_at(1024, deadline), 1);
        let rows = runtime
            .execute_query("SELECT id FROM ttl_boundary")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("id"), Some(&Value::Integer(2)));
    }

    #[test]
    fn a_stream_shows_the_events_that_carry_no_time_of_their_own() {
        let runtime = crate::RedDBRuntime::in_memory().unwrap();
        for sql in [
            "CREATE COLLECTION clicks KIND stream",
            "INSERT INTO clicks (page) VALUES ('a'), ('b')",
            "ALTER COLLECTION clicks SET RETENTION 7 d",
        ] {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let rows = |sql: &str| runtime.execute_query(sql).unwrap().result.records.len();
        assert_eq!(rows("SELECT * FROM clicks"), 2);
        assert_eq!(rows("SELECT page FROM clicks"), 2);
        assert_eq!(rows("SELECT page FROM clicks WHERE page = 'a'"), 1);
        assert_eq!(rows("SELECT page FROM clicks ORDER BY page"), 2);

        let later = super::current_unix_ms() as u64 + 8 * 86_400_000;
        runtime.sweep_retention_tick_at(64, later);
        runtime
            .execute_query("ALTER COLLECTION clicks UNSET RETENTION")
            .unwrap();
        assert_eq!(rows("SELECT * FROM clicks"), 0);
    }

    #[test]
    fn the_envelope_time_is_read_in_seconds() {
        let contract = base_contract();
        let now = current_unix_ms() as u64;
        let record =
            |value| UnifiedRecord::with_schema(Arc::new(vec![sys_key_created_at()]), vec![value]);
        let mut records = vec![
            record(Value::UnsignedInteger((now - 10_000) / 1_000)),
            record(Value::UnsignedInteger(now - 10_000)),
            record(Value::UnsignedInteger((now - 120_000) / 1_000)),
            record(Value::UnsignedInteger(now - 120_000)),
        ];
        apply(&mut records, Some(&contract));
        assert_eq!(records.len(), 2);
    }

    fn base_contract() -> CollectionContract {
        CollectionContract {
            graph_contract: None,
            name: "events".to_string(),
            description: None,
            description_generated: false,
            declared_model: CollectionModel::TABLE,
            schema_mode: SchemaMode::SemiStructured,
            origin: ContractOrigin::Explicit,
            version: 1,
            created_at_unix_ms: 0,
            updated_at_unix_ms: 0,
            default_ttl_ms: None,
            vector_dimension: None,
            vector_metric: None,
            vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
            context_index_fields: Vec::new(),
            declared_columns: Vec::new(),
            table_def: None,
            timestamps_enabled: true,
            context_index_enabled: false,
            metrics_raw_retention_ms: None,
            pg_publications: Vec::new(),
            metrics_rollup_policies: Vec::new(),
            metrics_tenant_identity: None,
            metrics_namespace: None,
            append_only: false,
            subscriptions: Vec::new(),
            analytics_config: Vec::new(),
            session_key: None,
            session_gap_ms: None,
            retention_duration_ms: Some(60_000),
            retention_column: None,
            analytical_storage: None,

            ai_policy: None,
        }
    }

    fn record_with_created_at(ts_ms: i64) -> UnifiedRecord {
        let schema = Arc::new(vec![sys_key_created_at()]);
        UnifiedRecord::with_schema(schema, vec![Value::BigInt(ts_ms)])
    }

    #[test]
    fn drops_expired_keeps_fresh() {
        let contract = base_contract();
        let now = current_unix_ms() as i64;
        let mut records = vec![
            record_with_created_at(now - 10_000),
            record_with_created_at(now - 120_000),
        ];
        apply(&mut records, Some(&contract));
        assert_eq!(records.len(), 1, "exactly the fresh row should survive");
    }

    #[test]
    fn no_policy_leaves_records_alone() {
        let mut contract = base_contract();
        contract.retention_duration_ms = None;
        let mut records = vec![record_with_created_at(0), record_with_created_at(0)];
        apply(&mut records, Some(&contract));
        assert_eq!(records.len(), 2);
    }

    #[test]
    fn missing_column_does_not_filter() {
        let mut contract = base_contract();
        contract.timestamps_enabled = false;
        contract.declared_columns.push(DeclaredColumnContract {
            name: "ts".to_string(),
            description: None,
            description_generated: false,
            data_type: "TIMESTAMP".to_string(),
            sql_type: None,
            not_null: false,
            default: None,
            generated: None,
            check: None,
            masking: None,
            compress: None,
            unique: false,
            primary_key: false,
            enum_variants: Vec::new(),
            array_element: None,
            decimal_precision: None,
        });
        let schema = Arc::new(vec![Arc::<str>::from("other_col")]);
        let mut records = vec![UnifiedRecord::with_schema(schema, vec![Value::text("v")])];
        apply(&mut records, Some(&contract));
        assert_eq!(records.len(), 1);
    }

    #[test]
    fn resolves_declared_temporal_column_name() {
        let mut contract = base_contract();
        contract.timestamps_enabled = false;
        contract.declared_columns.push(DeclaredColumnContract {
            name: "ts".to_string(),
            description: None,
            description_generated: false,
            data_type: "TIMESTAMPMS".to_string(),
            sql_type: None,
            not_null: false,
            default: None,
            generated: None,
            check: None,
            masking: None,
            compress: None,
            unique: false,
            primary_key: false,
            enum_variants: Vec::new(),
            array_element: None,
            decimal_precision: None,
        });
        assert_eq!(resolve_timestamp_column(&contract).as_deref(), Some("ts"));
    }
}
