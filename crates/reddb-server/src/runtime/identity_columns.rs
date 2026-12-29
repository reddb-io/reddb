//! The counters behind `SERIAL` and identity columns.

use reddb_types::{ColumnDef, Value};

use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::physical::CollectionContract;
use crate::storage::unified::StoreError;
use crate::storage::UnifiedStore;

/// Numbers for the rows of one statement or load, without a gap.
pub(super) struct SqlIdentityRange {
    pub(super) column: String,
    pub(super) first: i64,
}

/// Counters that can be behind their rows, and the event since when that is so.
struct OpenCounters<'a> {
    event: String,
    columns: Vec<(&'a ColumnDef, String)>,
}

/// The same counters, each with the highest number that its column stores.
struct HighestNumbers {
    event: String,
    counters: Vec<(String, i64)>,
}

/// The identity columns of a table: `ALWAYS` or `BY DEFAULT`.
pub(super) fn identity_columns(
    contract: &CollectionContract,
) -> impl Iterator<Item = (&ColumnDef, &str)> {
    let columns = contract.table_def.iter().flat_map(|table| &table.columns);
    columns.filter_map(|column| {
        let generation = column.metadata.get("identity_generation")?;
        Some((column, generation.as_str()))
    })
}

/// One statement at a time compares a counter with its rows. Others that need a
/// number wait, instead of reading the same table too.
static COMPARING: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// When changes from an archive were added to this database.
const RESTORED: &str = "sql.identity.restored";

/// Changes from an archive were added to `store`.
pub(crate) fn note_restore(store: &UnifiedStore) -> Result<(), StoreError> {
    let now = i64::try_from(crate::utils::now_unix_millis()).unwrap_or(i64::MAX);
    store.publish_sql_identity_current(RESTORED, now.max(1))
}

fn counter_key(column: &ColumnDef) -> RedDBResult<String> {
    let sequence = column.metadata.get("identity_sequence").ok_or_else(|| {
        RedDBError::Internal("identity column is missing its sequence metadata".into())
    })?;
    Ok(format!("sql.identity.{sequence}"))
}

fn counter(store: &UnifiedStore, key: &str) -> RedDBResult<Option<i64>> {
    match store.try_get_storage_metadata(key)? {
        None => Ok(None),
        Some(Value::Text(value)) => value
            .parse::<i64>()
            .ok()
            .filter(|&value| value > 0)
            .map(Some)
            .ok_or_else(|| RedDBError::Internal("invalid SQL identity counter".into())),
        _ => Err(RedDBError::Internal("invalid SQL identity counter".into())),
    }
}

/// The last number that fits into `column`.
fn maximum(column: &ColumnDef) -> i64 {
    match column.metadata.get("ddl_data_type").map(String::as_str) {
        Some("SMALLINT" | "INT2" | "SMALLSERIAL" | "SERIAL2") => i64::from(i16::MAX),
        _ if column.data_type == reddb_types::DataType::BigInt => i64::MAX,
        _ => i64::from(i32::MAX),
    }
}

fn explicit_identity_value(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(number) | Value::BigInt(number) if *number > 0 => Some(*number),
        Value::UnsignedInteger(number) if *number > 0 => {
            Some(i64::try_from(*number).unwrap_or(i64::MAX))
        }
        _ => None,
    }
}

impl RedDBRuntime {
    /// The caller has checked the rights, and has rows. Numbers are used up
    /// even if the rows are not stored in the end.
    pub(super) fn allocate_identity_ranges(
        &self,
        table: &str,
        columns: &[&ColumnDef],
        row_count: usize,
    ) -> RedDBResult<Vec<SqlIdentityRange>> {
        if UnifiedStore::deferred_store_wal_capture_active() {
            return Err(RedDBError::InvalidOperation(
                "cannot allocate a SQL identity inside an active store publication".into(),
            ));
        }
        let row_count = i64::try_from(row_count).map_err(|_| {
            RedDBError::Query("identity batch exceeds the sequence capacity".into())
        })?;
        let store = self.db().store();
        // The look at the counters is in the same turn at the lock as the
        // numbers, because all writers queue for it.
        let _publication = loop {
            let turn = store.vault_publication_lock.lock();
            if self.open_counters(columns)?.is_none() {
                break turn;
            }
            drop(turn);
            self.raise_identity_counters(table, columns)?;
        };
        let mut ranges = Vec::with_capacity(columns.len());
        for column in columns {
            let key = counter_key(column)?;
            let previous = counter(&store, &key)?.unwrap_or(0);
            let last = previous
                .checked_add(row_count)
                .filter(|&last| last <= maximum(column))
                .ok_or_else(|| {
                    RedDBError::Query(format!(
                        "identity sequence for '{}' is exhausted",
                        column.name
                    ))
                })?;
            store.publish_sql_identity_current(&key, last)?;
            ranges.push(SqlIdentityRange {
                column: column.name.clone(),
                first: previous + 1,
            });
        }
        Ok(ranges)
    }

    /// The rows of a primary reach its replicas and its archive, the counter
    /// does not (B-1188). So before the first number after a time as a replica,
    /// or after a restore from the archive, each counter goes above the highest
    /// number that is stored in its column. The key `….checked` says for which
    /// of these events that was done.
    ///
    /// The caller doesn't hold the publication lock: this can read all rows.
    fn raise_identity_counters(&self, table: &str, columns: &[&ColumnDef]) -> RedDBResult<()> {
        let _one = COMPARING.lock();
        let Some(HighestNumbers { event, counters }) = self.unchecked_counters(table, columns)?
        else {
            return Ok(());
        };
        let store = self.db().store();
        let _publication = store.vault_publication_lock.lock();
        for (key, highest) in counters {
            if highest > counter(&store, &key)?.unwrap_or(0) {
                store.publish_sql_identity_current(&key, highest)?;
            }
            store.publish_sql_identity_checked(&key, &event)?;
        }
        Ok(())
    }

    /// Those of `columns`.
    fn open_counters<'a>(
        &self,
        columns: &[&'a ColumnDef],
    ) -> RedDBResult<Option<OpenCounters<'a>>> {
        let store = self.db().store();
        let applied = match store.try_get_config("replication.last_applied_lsn")? {
            Some(Value::Integer(lsn)) => lsn.max(0) as u64,
            Some(Value::UnsignedInteger(lsn)) => lsn,
            _ => 0,
        };
        let restored = counter(&store, RESTORED)?.unwrap_or(0);
        if applied == 0 && restored == 0 {
            return Ok(None);
        }
        let event = format!("{applied}/{restored}");
        let mut open = Vec::new();
        for column in columns {
            let key = counter_key(column)?;
            let checked = store.try_get_storage_metadata(&format!("{key}.checked"))?;
            if checked != Some(Value::text(event.clone())) {
                open.push((*column, key));
            }
        }
        Ok((!open.is_empty()).then_some(OpenCounters {
            event,
            columns: open,
        }))
    }

    fn unchecked_counters(
        &self,
        table: &str,
        columns: &[&ColumnDef],
    ) -> RedDBResult<Option<HighestNumbers>> {
        let Some(OpenCounters { event, columns }) = self.open_counters(columns)? else {
            return Ok(None);
        };
        let store = self.db().store();
        let mut open: Vec<_> = columns
            .into_iter()
            .map(|(column, key)| {
                let end = self
                    .index_store_ref()
                    .highest_whole_number(&store, table, &column.name)
                    .filter(|number| *number < maximum(column));
                (column, key, end)
            })
            .collect();
        if open.iter().any(|(_, _, highest)| highest.is_none()) {
            self.read_highest_numbers(table, &mut open)?;
        }
        let counters = open.into_iter().map(|(column, key, highest)| {
            let highest = highest.unwrap_or(0);
            if highest < maximum(column) {
                return (key, highest);
            }
            // A value that somebody gave. The counter can't go above it.
            tracing::warn!(
                table,
                column = %column.name,
                "an identity column stores the last number of its type; \
                 its next numbers can already be in use"
            );
            (key, 0)
        });
        Ok(Some(HighestNumbers {
            event,
            counters: counters.collect(),
        }))
    }

    /// Without an index that ends with the highest number, only the rows tell.
    fn read_highest_numbers(
        &self,
        table: &str,
        columns: &mut [(&ColumnDef, String, Option<i64>)],
    ) -> RedDBResult<()> {
        let Some(manager) = self.db().store().get_collection(table) else {
            return Ok(());
        };
        let snapshots = self.snapshot_manager();
        manager.try_for_each_entity_unordered(usize::MAX, |entity| {
            if snapshots.is_aborted(entity.xmin) {
                return true;
            }
            if let Some(row) = entity.data.as_row() {
                for (column, _, highest) in columns.iter_mut() {
                    if let Some(Value::Integer(number) | Value::BigInt(number)) =
                        row.get_field(&column.name)
                    {
                        *highest = (*highest).max(Some(*number));
                    }
                }
            }
            true
        })?;
        Ok(())
    }

    /// The identity columns of `table`, and the last number of each that is in
    /// use.
    pub fn identity_values(&self, table: &str) -> RedDBResult<Vec<(String, i64)>> {
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return Ok(Vec::new());
        };
        let columns: Vec<_> = identity_columns(&contract)
            .map(|(column, _)| column)
            .collect();
        let open = self.unchecked_counters(table, &columns)?;
        let open = open.map(|open| open.counters).unwrap_or_default();
        let store = self.db().store();
        let mut values = Vec::with_capacity(columns.len());
        for column in columns {
            let key = counter_key(column)?;
            let last = counter(&store, &key)?.unwrap_or(0);
            let stored = open.iter().find(|(open, _)| *open == key);
            let last = last.max(stored.map_or(0, |(_, highest)| *highest));
            values.push((column.name.clone(), last));
        }
        Ok(values)
    }

    /// Scan `rows` for the highest positive explicit integer supplied for each
    /// `SERIAL` / `BIGSERIAL` / identity column of `table`. Returns empty with
    /// zero storage I/O when `table` has no identity columns.
    pub(crate) fn collect_explicit_identity_maxes(
        &self,
        table: &str,
        rows: &[crate::application::entity::CreateRowInput],
    ) -> Vec<(String, i64)> {
        if rows.is_empty() {
            return Vec::new();
        }
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return Vec::new();
        };
        let mut maxes: Vec<(String, Option<i64>)> = identity_columns(&contract)
            .map(|(column, _)| (column.name.clone(), None))
            .collect();
        if maxes.is_empty() {
            return Vec::new();
        }
        for row in rows {
            for (field_name, value) in &row.fields {
                let Some(explicit) = explicit_identity_value(value) else {
                    continue;
                };
                if let Some((_, highest)) = maxes
                    .iter_mut()
                    .find(|(col_name, _)| col_name.eq_ignore_ascii_case(field_name))
                {
                    *highest = Some(highest.map_or(explicit, |current| current.max(explicit)));
                }
            }
        }
        maxes
            .into_iter()
            .filter_map(|(name, highest)| highest.map(|value| (name, value)))
            .collect()
    }

    /// Advance each identity counter of `table` to at least the explicit
    /// maximum value inserted via `bulk_insert`, clamped to the column type's
    /// maximum and durably published in `red.storage.metadata` so subsequent
    /// `INSERT` statements allocate strictly higher values both in-memory and
    /// after checkpoint + reopen.
    pub(crate) fn advance_identity_counters_for_explicit_values(
        &self,
        table: &str,
        explicit_maxes: &[(String, i64)],
    ) -> RedDBResult<()> {
        if explicit_maxes.is_empty() {
            return Ok(());
        }
        if UnifiedStore::deferred_store_wal_capture_active() {
            return Err(RedDBError::InvalidOperation(
                "cannot advance a SQL identity inside an active store publication".into(),
            ));
        }
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return Ok(());
        };
        let columns: Vec<&ColumnDef> = identity_columns(&contract)
            .map(|(column, _)| column)
            .collect();
        if columns.is_empty() {
            return Ok(());
        }
        let store = self.db().store();
        let _publication = store.vault_publication_lock.lock();
        for (column_name, inserted_max) in explicit_maxes {
            if *inserted_max <= 0 {
                continue;
            }
            let Some(column) = columns
                .iter()
                .copied()
                .find(|column| column.name.eq_ignore_ascii_case(column_name))
            else {
                continue;
            };
            let key = counter_key(column)?;
            let current = counter(&store, &key)?.unwrap_or(0);
            let target = (*inserted_max).min(maximum(column));
            if target > current {
                store.publish_sql_identity_current(&key, target)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use reddb_types::Value;

    use crate::api::RedDBOptions;
    use crate::rpc_stdio::EmbeddedRpcSession;
    use crate::RedDBRuntime;

    fn read_id_for_name(runtime: &RedDBRuntime, table: &str, name: &str) -> i64 {
        let sql = format!("SELECT id FROM {table} WHERE name = '{name}'");
        let answer = runtime
            .execute_query(&sql)
            .expect("invariant: query inserted row");
        assert_eq!(
            answer.result.records.len(),
            1,
            "expected 1 row for '{name}'"
        );
        match answer.result.records[0].get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            other => panic!("expected integer id for '{name}', got {other:?}"),
        }
    }

    #[test]
    fn bulk_insert_advances_serial_counter_immediately_and_across_checkpoint_reopen() {
        let dir = tempfile::tempdir().expect("invariant: create temp dir");
        let path = dir.path().join("bulk_serial.rdb");

        {
            let rt = Arc::new(
                RedDBRuntime::with_options(
                    RedDBOptions::embedded_single_file(&path)
                        .expect("invariant: embedded single-file options"),
                )
                .expect("invariant: open embedded runtime"),
            );
            rt.execute_query("CREATE TABLE items (id SERIAL PRIMARY KEY, name TEXT)")
                .expect("invariant: create SERIAL table");

            let mut session = EmbeddedRpcSession::new(Arc::clone(&rt));

            // Explicit SERIAL values inserted out of order via bulk_insert.
            let (resp, closed) = session.handle(
                r#"{"jsonrpc":"2.0","id":1,"method":"bulk_insert","params":{"collection":"items","payloads":[{"id":500,"name":"mid"},{"id":3175705,"name":"high"},{"id":100,"name":"low"}]}}"#,
            );
            assert!(!closed, "bulk_insert must not close session");
            assert!(
                resp.contains("\"affected\":3") && !resp.contains("\"error\""),
                "unexpected bulk_insert response: {resp}"
            );

            // Next normal INSERT without explicit id must allocate 3_175_706.
            rt.execute_query("INSERT INTO items (name) VALUES ('after_bulk')")
                .expect("invariant: insert after bulk_insert");
            assert_eq!(read_id_for_name(&rt, "items", "after_bulk"), 3_175_706);

            // A subsequent bulk_insert with a smaller explicit id must not move
            // the sequence counter backwards.
            let (resp_lower, _) = session.handle(
                r#"{"jsonrpc":"2.0","id":2,"method":"bulk_insert","params":{"collection":"items","payloads":[{"id":42,"name":"older"}]}}"#,
            );
            assert!(
                resp_lower.contains("\"affected\":1") && !resp_lower.contains("\"error\""),
                "unexpected lower bulk_insert response: {resp_lower}"
            );
            rt.execute_query("INSERT INTO items (name) VALUES ('after_lower')")
                .expect("invariant: insert after lower bulk_insert");
            assert_eq!(read_id_for_name(&rt, "items", "after_lower"), 3_175_707);

            // A failed bulk_insert (duplicate PK 100) must not advance the counter.
            let (resp_fail, _) = session.handle(
                r#"{"jsonrpc":"2.0","id":3,"method":"bulk_insert","params":{"collection":"items","payloads":[{"id":9999999,"name":"rolled_back"},{"id":100,"name":"dup_pk"}]}}"#,
            );
            assert!(
                resp_fail.contains("\"error\""),
                "duplicate PK bulk_insert must fail: {resp_fail}"
            );
            rt.execute_query("INSERT INTO items (name) VALUES ('after_failed')")
                .expect("invariant: insert after failed bulk_insert");
            assert_eq!(read_id_for_name(&rt, "items", "after_failed"), 3_175_708);

            drop(session);
            rt.checkpoint()
                .expect("invariant: checkpoint before reopen");
        }

        // Reopen from disk and confirm the advanced SERIAL counter persisted.
        let reopened = RedDBRuntime::with_options(
            RedDBOptions::embedded_single_file(&path)
                .expect("invariant: reopen embedded single-file options"),
        )
        .expect("invariant: reopen embedded runtime");
        reopened
            .execute_query("INSERT INTO items (name) VALUES ('after_reopen')")
            .expect("invariant: insert after checkpoint + reopen");
        assert_eq!(
            read_id_for_name(&reopened, "items", "after_reopen"),
            3_175_709
        );
        assert_eq!(
            reopened
                .identity_values("items")
                .expect("invariant: read persisted identity values"),
            vec![("id".to_string(), 3_175_709)]
        );
    }

    #[test]
    fn bulk_insert_advances_bigserial_and_ignores_non_positive_values() {
        let rt = Arc::new(RedDBRuntime::memory_only().expect("invariant: memory_only runtime"));
        rt.execute_query("CREATE TABLE events (id BIGSERIAL PRIMARY KEY, name TEXT)")
            .expect("invariant: create BIGSERIAL table");

        let mut session = EmbeddedRpcSession::new(Arc::clone(&rt));

        // Non-positive explicit ids must not corrupt the identity metadata.
        let (resp_nonpos, _) = session.handle(
            r#"{"jsonrpc":"2.0","id":1,"method":"bulk_insert","params":{"collection":"events","payloads":[{"id":0,"name":"zero"},{"id":-7,"name":"neg"}]}}"#,
        );
        assert!(
            resp_nonpos.contains("\"affected\":2") && !resp_nonpos.contains("\"error\""),
            "unexpected non-positive bulk_insert response: {resp_nonpos}"
        );
        rt.execute_query("INSERT INTO events (name) VALUES ('first_gen')")
            .expect("invariant: first generated BIGSERIAL");
        assert_eq!(read_id_for_name(&rt, "events", "first_gen"), 1);

        // Explicit 64-bit value beyond i32::MAX must advance BIGSERIAL cleanly.
        let (resp_big, _) = session.handle(
            r#"{"jsonrpc":"2.0","id":2,"method":"bulk_insert","params":{"collection":"events","payloads":[{"id":5000000000,"name":"big"}]}}"#,
        );
        assert!(
            resp_big.contains("\"affected\":1") && !resp_big.contains("\"error\""),
            "unexpected BIGSERIAL bulk_insert response: {resp_big}"
        );
        rt.execute_query("INSERT INTO events (name) VALUES ('after_big')")
            .expect("invariant: generated BIGSERIAL above 5e9");
        assert_eq!(read_id_for_name(&rt, "events", "after_big"), 5_000_000_001);
    }
}
