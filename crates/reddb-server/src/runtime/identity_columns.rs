//! The counters behind `SERIAL` and identity columns. Every way to write rows
//! takes its numbers from them (B-1187).

use std::sync::Arc;

use reddb_types::{ColumnDef, Value};

use super::write_gate::WriteKind;
use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::application::entity::CreateRowInput;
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
        Some("SMALLINT" | "INT2") => i64::from(i16::MAX),
        _ if column.data_type == reddb_types::DataType::BigInt => i64::MAX,
        _ => i64::from(i32::MAX),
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

    /// Until the servers of a cluster share a counter, each would start at 1
    /// for the rows that it stores (B-1189).
    fn check_load_counts(&self, table: &str, column: &ColumnDef) -> RedDBResult<()> {
        if self.has_cluster_coordinator() {
            return Err(RedDBError::InvalidOperation(format!(
                "in a cluster, a load can't number the rows of '{table}': name the column `{}` \
                 and give its values",
                column.name
            )));
        }
        Ok(())
    }

    /// The identity columns that a load doesn't name get numbers. Values that
    /// it brings stay, also for `GENERATED ALWAYS`, as with `COPY` in
    /// PostgreSQL.
    ///
    /// The caller has checked the rights and holds no lock.
    pub(crate) fn fill_identity_columns(
        &self,
        table: &str,
        names: &mut Arc<Vec<String>>,
        rows: &mut [Vec<Value>],
    ) -> RedDBResult<()> {
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return Ok(());
        };
        let missing: Vec<_> = identity_columns(&contract)
            .map(|(column, _)| column)
            .filter(|column| !names.contains(&column.name))
            .collect();
        if missing.is_empty() || rows.is_empty() {
            return Ok(());
        }
        // A row of another length is refused later, with a better text.
        if rows.iter().any(|row| row.len() != names.len()) {
            return Ok(());
        }
        self.check_load_counts(table, missing[0])?;
        self.check_write(WriteKind::Dml)?;
        self.check_batch_size(rows.len())?;
        // Rows in the order of the table are not sorted again.
        let declared = &contract.declared_columns;
        let place = |name: &str| declared.iter().position(|column| column.name == name);
        let mut all = names.as_ref().clone();
        for range in self.allocate_identity_ranges(table, &missing, rows.len())? {
            let later = |name: &String| place(name) > place(&range.column);
            let at = all.iter().position(later).unwrap_or(all.len());
            for (number, row) in (range.first..).zip(rows.iter_mut()) {
                row.reserve_exact(1);
                row.insert(at, Value::Integer(number));
            }
            all.insert(at, range.column);
        }
        *names = Arc::new(all);
        Ok(())
    }

    /// The same for rows that each have their own fields.
    pub(crate) fn fill_identity_fields(
        &self,
        table: &str,
        rows: &mut [CreateRowInput],
    ) -> RedDBResult<()> {
        let Some(contract) = self.db().collection_contract_arc(table) else {
            return Ok(());
        };
        for (column, _) in identity_columns(&contract) {
            let lacks =
                |row: &CreateRowInput| !row.fields.iter().any(|(name, _)| *name == column.name);
            let count = rows.iter().filter(|row| lacks(row)).count();
            if count == 0 {
                continue;
            }
            self.check_load_counts(table, column)?;
            self.check_write(WriteKind::Dml)?;
            self.check_batch_size(rows.len())?;
            for range in self.allocate_identity_ranges(table, &[column], count)? {
                let missing = rows.iter_mut().filter(|row| lacks(row));
                for (number, row) in (range.first..).zip(missing) {
                    let value = Value::Integer(number);
                    row.fields.push((range.column.clone(), value));
                }
            }
        }
        Ok(())
    }
}
