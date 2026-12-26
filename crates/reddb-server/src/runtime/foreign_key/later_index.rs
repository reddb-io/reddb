//! An index for the referenced keys of tables that an older version created.
//!
//! A new table gives the keys that it refers to an index. A table that exists
//! already gets it when a check has read the parents one by one, beside the
//! statements that go on.

use std::time::{Duration, Instant};

use super::*;
use crate::runtime::write_gate::WriteKind;

/// A pass over fewer rows takes less time than an index saves.
const ROWS_WORTH_AN_INDEX: usize = 1_000;
/// A build that finds too many changes ends with an error and is repeated.
const BETWEEN_TRIES: Duration = Duration::from_secs(60);

/// When the last build of each index began, by its name.
#[derive(Default)]
pub(in crate::runtime) struct LaterIndexes(parking_lot::Mutex<HashMap<String, Instant>>);

impl RedDBRuntime {
    /// A check has to read all `rows` rows of `table` to find the key `columns`.
    pub(super) fn index_key_later(&self, table: &str, columns: &[String], rows: usize) {
        let gate = self.write_gate();
        if rows < ROWS_WORTH_AN_INDEX
            // A replica gets the index of its primary. In a cluster each server
            // would decide for itself.
            || gate.is_replica()
            || gate.is_read_only()
            || self.has_cluster_coordinator()
            || !self.is_referenced_key(table, columns)
            || self.has_index_on(table, columns)
        {
            return;
        }
        let name = key_index_name(table, columns);
        {
            let mut begun = self.inner.later_key_indexes.0.lock();
            let last = begun.get(&name);
            if last.is_some_and(|last| last.elapsed() < BETWEEN_TRIES) {
                return;
            }
            begun.insert(name.clone(), Instant::now());
        }
        let index = reddb_rql::ast::CreateIndexQuery {
            concurrently: true,
            name,
            table: table.to_string(),
            columns: columns.to_vec(),
            keyword_columns: Vec::new(),
            method: reddb_rql::ast::IndexMethod::BTree,
            unique: false,
            if_not_exists: true,
        };
        let runtime = self.clone();
        let started = std::thread::Builder::new()
            .name("red-key-index".into())
            .spawn(move || {
                let built = runtime
                    .check_write(WriteKind::IndexBuild)
                    .and_then(|()| runtime.create_admitted_index("", &index, false));
                match built {
                    Ok(_) => tracing::info!(
                        table = %index.table,
                        index = %index.name,
                        "a referenced key has an index now"
                    ),
                    Err(error) => tracing::warn!(
                        table = %index.table,
                        index = %index.name,
                        %error,
                        "no index for a referenced key yet: each change reads the table"
                    ),
                }
            });
        if let Err(error) = started {
            tracing::warn!(%error, "no thread for the index of a referenced key");
        }
    }

    fn is_referenced_key(&self, table: &str, columns: &[String]) -> bool {
        self.db().contract_cache_map().values().any(|contract| {
            keys(contract).any(|key| {
                key.ref_table.as_deref() == Some(table)
                    && key.ref_columns.as_deref() == Some(columns)
            })
        })
    }

    /// Whether an index on `columns` exists. The check can have read all rows
    /// for another reason.
    fn has_index_on(&self, table: &str, columns: &[String]) -> bool {
        use crate::runtime::index_store::IndexMethodKind;
        let indexes = self.index_store_ref().list_indices(table);
        indexes.iter().any(|index| {
            matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
                && index.columns.len() == columns.len()
                && columns.iter().all(|column| index.columns.contains(column))
        })
    }
}
