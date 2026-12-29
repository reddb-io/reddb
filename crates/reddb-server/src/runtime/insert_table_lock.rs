//! Why an `INSERT` locks its whole table and not only its key.
//!
//! A row with one key needs the lock of that key alone. All other rows still
//! take the lock of the table, and then every `INSERT` waits for the one before
//! it. The counters say which form or which rule of a table costs that.

use std::cell::Cell;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use reddb_engine::catalog::enforcement::UniquenessRule;

use crate::RedDBRuntime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableLockReason {
    /// Inside `BEGIN`.
    Transaction,
    OnConflict,
    SeveralRows,
    /// More than one `UNIQUE` or `PRIMARY KEY`.
    SecondUnique,
    /// One rule over several columns.
    SeveralKeyColumns,
    ForeignKey,
    /// Row policies or tenancy.
    Policy,
    Check,
    Events,
    Versioned,
    Identity,
    /// Everything rare, and a key that only the disk can rule out.
    Other,
}

use TableLockReason::*;

const NAMES: [(TableLockReason, &str); 12] = [
    (Transaction, "transaction"),
    (OnConflict, "on_conflict"),
    (SeveralRows, "several_rows"),
    (SecondUnique, "second_unique"),
    (SeveralKeyColumns, "several_key_columns"),
    (ForeignKey, "foreign_key"),
    (Policy, "policy"),
    (Check, "check"),
    (Events, "events"),
    (Versioned, "versioned"),
    (Identity, "identity"),
    (Other, "other"),
];

static COUNTS: [AtomicU64; NAMES.len()] = [const { AtomicU64::new(0) }; NAMES.len()];

thread_local! {
    static REASON: Cell<Option<TableLockReason>> = const { Cell::new(None) };
    #[cfg(test)]
    static ON_THIS_THREAD: Cell<Option<TableLockReason>> = const { Cell::new(None) };
}

/// Until dropped, a lock of a table on this thread is counted for `reason`.
pub(crate) struct InsertTableLock(Option<TableLockReason>);

impl InsertTableLock {
    pub(crate) fn because(reason: TableLockReason) -> Self {
        Self(REASON.replace(Some(reason)))
    }
}

/// Whether nobody above this call has said why a lock of a table is taken.
pub(crate) fn is_unexplained() -> bool {
    REASON.get().is_none()
}

impl RedDBRuntime {
    /// What the uniqueness rules of `table` say about a plain `INSERT`.
    pub(crate) fn insert_table_lock_reason(
        &self,
        table: &str,
        rules: &[UniquenessRule],
        rows: usize,
    ) -> TableLockReason {
        if self.needs_constraint_publication(table) {
            ForeignKey
        } else if rules.len() > 1 || self.index_store_ref().unique_indexes(table).len() > 1 {
            SecondUnique
        } else if rules.iter().any(|rule| rule.columns.len() > 1) {
            SeveralKeyColumns
        } else if rows > 1 {
            SeveralRows
        } else {
            Other
        }
    }
}

impl Drop for InsertTableLock {
    fn drop(&mut self) {
        REASON.set(self.0);
    }
}

/// This thread takes the lock of a table.
#[inline]
pub(crate) fn note() {
    if let Some(reason) = REASON.get() {
        COUNTS[reason as usize].fetch_add(1, Relaxed);
        #[cfg(test)]
        ON_THIS_THREAD.set(Some(reason));
    }
}

pub(crate) fn render(body: &mut String) {
    let name = "reddb_insert_table_locks_total";
    let _ = writeln!(
        body,
        "# HELP {name} INSERTs that locked their whole table and not only a key, by reason."
    );
    let _ = writeln!(body, "# TYPE {name} counter");
    for (reason, label) in NAMES {
        let count = COUNTS[reason as usize].load(Relaxed);
        let _ = writeln!(body, "{name}{{reason=\"{label}\"}} {count}");
    }
}

#[cfg(test)]
mod tests;
