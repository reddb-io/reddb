//! `SERIAL` and identity columns. Every way to write rows takes its numbers from
//! the counter of the table (B-1187).

use std::sync::Arc;

use reddb_types::{ColumnDef, Value};

use super::write_gate::WriteKind;
use super::RedDBRuntime;
use crate::api::{RedDBError, RedDBResult};
use crate::application::entity::CreateRowInput;
use crate::physical::CollectionContract;
use crate::storage::UnifiedStore;

/// Numbers for the rows of one statement or load, without a gap.
pub(super) struct SqlIdentityRange {
    pub(super) column: String,
    pub(super) first: i64,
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

impl RedDBRuntime {
    /// The caller has checked the rights, and has rows. Numbers are used up
    /// even if the rows are not stored in the end.
    pub(super) fn allocate_identity_ranges(
        &self,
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
        let _publication = store.vault_publication_lock.lock();
        let mut ranges = Vec::with_capacity(columns.len());
        for column in columns {
            let sequence = column.metadata.get("identity_sequence").ok_or_else(|| {
                RedDBError::Internal("identity column is missing its sequence metadata".into())
            })?;
            let key = format!("sql.identity.{sequence}");
            let previous = match store.try_get_storage_metadata(&key)? {
                None => 0,
                Some(Value::Text(value)) => value
                    .parse::<i64>()
                    .ok()
                    .filter(|&value| value > 0)
                    .ok_or_else(|| RedDBError::Internal("invalid SQL identity counter".into()))?,
                _ => return Err(RedDBError::Internal("invalid SQL identity counter".into())),
            };
            let maximum = match column.metadata.get("ddl_data_type").map(String::as_str) {
                Some("SMALLINT" | "INT2") => i64::from(i16::MAX),
                _ if column.data_type == reddb_types::DataType::BigInt => i64::MAX,
                _ => i64::from(i32::MAX),
            };
            let last = previous
                .checked_add(row_count)
                .filter(|&last| last <= maximum)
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
        self.check_write(WriteKind::Dml)?;
        self.check_batch_size(rows.len())?;
        // Rows in the order of the table are not sorted again.
        let declared = &contract.declared_columns;
        let place = |name: &str| declared.iter().position(|column| column.name == name);
        let mut all = names.as_ref().clone();
        for range in self.allocate_identity_ranges(&missing, rows.len())? {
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
            self.check_write(WriteKind::Dml)?;
            self.check_batch_size(rows.len())?;
            for range in self.allocate_identity_ranges(&[column], count)? {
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
