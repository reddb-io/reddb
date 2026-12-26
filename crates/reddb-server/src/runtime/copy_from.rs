//! `COPY <table> FROM '<file>'`: a CSV file of the server's host, stored by the
//! same statement path as `INSERT`.

use super::lock_order::ThisCollection;
use super::memory_admission::WritePaceScope;
use super::statement_frame::lock_statement;
use super::write_gate::WriteKind;
use super::{RedDBRuntime, RuntimeQueryResult};
use crate::api::{RedDBError, RedDBResult};
use crate::storage::import::csv::{guess_value, CsvField, CsvRecords};
use reddb_rql::ast::{CopyFromQuery, InsertEntityType, InsertQuery, QueryExpr};
use reddb_types::{DataType, Value};

/// Every batch commits on its own, so a checkpoint can run between two of them.
const BATCH_ROWS: usize = 2_000;

/// How the text of a field becomes a value.
enum Column {
    /// Text, which `INSERT` turns into the declared type.
    Declared,
    /// `INSERT` takes no text for a JSON column.
    Json,
    Undeclared,
}

thread_local! {
    static STORING_A_FILE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks the rows of a file, as long as it lives.
struct StoringAFile;

impl StoringAFile {
    fn start() -> Self {
        STORING_A_FILE.set(true);
        Self
    }
}

impl Drop for StoringAFile {
    fn drop(&mut self) {
        STORING_A_FILE.set(false);
    }
}

/// Whether this thread stores the rows of a file. An export has the values of
/// generated columns too.
pub(super) fn storing_a_file() -> bool {
    STORING_A_FILE.get()
}

impl RedDBRuntime {
    /// Reads the whole file before it stores a row: a file that can't be read
    /// changes nothing. A refused batch keeps the batches before it.
    ///
    /// Only a batch keeps definitions waiting, not the whole file. So each one
    /// looks whether the table is still the one that `COPY` began with.
    pub(super) fn execute_copy_from(
        &self,
        raw_query: &str,
        copy: &CopyFromQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let start = std::time::Instant::now();
        let _write = self.enter_write(WriteKind::Dml)?;
        let Some(table) = ThisCollection::named(&self.db().store(), &copy.table) else {
            return Err(RedDBError::NotFound(copy.table.clone()));
        };
        let failed =
            |reason: String| RedDBError::Query(format!("COPY FROM `{}`: {reason}", copy.path));
        let text =
            std::fs::read_to_string(&copy.path).map_err(|error| failed(error.to_string()))?;
        let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
        let mut records = CsvRecords::new(text, copy.delimiter.unwrap_or(','), '"');

        let contract = self.db().collection_contract_arc(&copy.table);
        let declared = contract
            .as_ref()
            .map_or(&[][..], |contract| contract.declared_columns.as_slice());
        let names: Vec<String> = if copy.has_header {
            let header = records.next().unwrap_or(Ok(Vec::new())).map_err(failed)?;
            header
                .into_iter()
                .map(|field| field.text.into_owned())
                .collect()
        } else if !declared.is_empty() {
            declared
                .iter()
                .filter(|column| column.generated.is_none())
                .map(|column| column.name.clone())
                .collect()
        } else {
            let first = records.clone().next().unwrap_or(Ok(Vec::new()));
            (0..first.map_err(failed)?.len())
                .map(|number| format!("c{number}"))
                .collect()
        };
        for (number, record) in records.clone().enumerate() {
            let found = record.map_err(failed)?.len();
            if found != names.len() {
                return Err(failed(format!(
                    "row {} has {found} values, expected {}",
                    number + 1,
                    names.len()
                )));
            }
        }

        let columns: Vec<Column> = names
            .iter()
            .map(|name| match declared.iter().find(|c| &c.name == name) {
                None => Column::Undeclared,
                Some(c) if DataType::from_sql_name(&c.data_type) == Some(DataType::Json) => {
                    Column::Json
                }
                Some(_) => Column::Declared,
            })
            .collect();
        let batch_rows = self
            .inner
            .resource_limits
            .max_batch_size
            .map_or(BATCH_ROWS, |limit| BATCH_ROWS.min(limit as usize).max(1));
        let mut stored = 0;
        let mut truncations = 0;
        loop {
            let mut values = Vec::new();
            for record in records.by_ref().take(batch_rows) {
                let record = record.map_err(failed)?;
                values.push(
                    record
                        .iter()
                        .zip(&columns)
                        .map(|(field, column)| value(field, column))
                        .collect::<RedDBResult<Vec<_>>>()
                        .map_err(|error| stopped(error, stored))?,
                );
            }
            if values.is_empty() {
                break;
            }
            let rows = values.len();
            let insert = QueryExpr::Insert(InsertQuery {
                table: copy.table.clone(),
                entity_type: InsertEntityType::Row,
                columns: names.clone(),
                values,
                value_exprs: Vec::new(),
                source: None,
                on_conflict: None,
                returning: None,
                // The names of the file are exact.
                keyword_names: Vec::new(),
                ttl_ms: None,
                expires_at_ms: None,
                with_metadata: Vec::new(),
                auto_embed: None,
                suppress_events: false,
            });
            #[cfg(test)]
            if stored > 0 {
                super::lock_order::before_storing();
            }
            let _lock = self
                .checkpoint_before_statement_for(WritePaceScope::Collection(&copy.table))
                .and_then(|()| lock_statement(self, &insert))
                .map_err(|error| stopped(error, stored))?;
            let now = match self.db().store().get_collection(&copy.table) {
                Some(rows) if table.has(&rows) => rows.truncations(),
                _ => {
                    return Err(RedDBError::NotFound(format!(
                    "{} (COPY stopped: the table was dropped, and nothing of the file is stored)",
                    copy.table
                )))
                }
            };
            if stored > 0 && now != truncations {
                return Err(RedDBError::Query(format!(
                    "COPY stopped: TRUNCATE removed the first {stored} rows of the file from `{}`, \
                     and the rest isn't stored",
                    copy.table
                )));
            }
            truncations = now;
            let _storing = StoringAFile::start();
            self.execute_query_expr(insert)
                .map_err(|error| stopped(error, stored))?;
            stored += rows;
        }
        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "COPY imported {stored} rows into {} ({}ms)",
                copy.table,
                start.elapsed().as_millis()
            ),
            "copy_from",
        ))
    }
}

fn value(field: &CsvField<'_>, column: &Column) -> RedDBResult<Value> {
    if field.text.is_empty() && !field.quoted {
        return Ok(Value::Null);
    }
    match column {
        Column::Undeclared => Ok(guess_value(field, true)),
        Column::Declared => Ok(Value::text(field.text.as_ref())),
        Column::Json => crate::json::from_str::<crate::json::Value>(&field.text)
            .and_then(|value| crate::json::to_vec(&value))
            .map(Value::Json)
            .map_err(|error| RedDBError::Query(format!("invalid JSON value: {error}"))),
    }
}

/// Adds the number of stored rows to the error of a later batch.
fn stopped(error: RedDBError, stored: usize) -> RedDBError {
    let add = |reason: String| {
        format!("{reason} (COPY stopped: the first {stored} rows of the file are stored)")
    };
    match error {
        RedDBError::Query(reason) => RedDBError::Query(add(reason)),
        RedDBError::InvalidOperation(reason) => RedDBError::InvalidOperation(add(reason)),
        RedDBError::NotFound(reason) => RedDBError::NotFound(add(reason)),
        RedDBError::ReadOnly(reason) => RedDBError::ReadOnly(add(reason)),
        RedDBError::Engine(reason) => RedDBError::Engine(add(reason)),
        RedDBError::Internal(reason) => RedDBError::Internal(add(reason)),
        // The last batch is in this server, but maybe not in enough replicas.
        RedDBError::CommitUncertain { lsn, detail } => RedDBError::CommitUncertain {
            lsn,
            detail: add(detail),
        },
        other => other,
    }
}
