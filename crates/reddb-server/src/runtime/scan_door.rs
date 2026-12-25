//! A door for new scans, closed for a moment so that a save gets its table.
//!
//! A save needs a moment in which nobody reads the table it writes. It leaves a
//! table that is read for the next save and keeps the log for its changes.
//! Scans that overlap without a gap would keep the log for ever. So when saves
//! have left a table too often and the log is nearly full, new scans of it wait
//! until the running ones have ended and the save has the table.
//!
//! Writers, reads that an index answers, and statements inside a transaction
//! never wait here. A statement waits before it holds anything, and once for
//! all its tables, so it can't keep another one waiting.

#![cfg_attr(target_family = "wasm", allow(dead_code))]

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use reddb_rql::ast::{BinOp, Expr, FieldRef, QueryExpr, SelectItem, TableQuery, TableSource};
use reddb_rql::sql_lowering::filter_to_expr;

use super::RedDBRuntime;

/// What a save with the door closed waits for the scans that already run.
pub(super) const LAST_SCANS_WAIT: Duration = Duration::from_secs(8);
/// What it waits at least: a statement that has just passed the door doesn't
/// read its table yet.
pub(super) const PASSING_WAIT: Duration = Duration::from_millis(20);
/// A new scan never waits longer than this, whatever the save does.
const SCAN_WAIT_MAX: Duration = Duration::from_secs(10);
/// The door stays open nine times as long as it was closed.
const REST: u32 = 9;
/// With this many scans waiting, another one goes on: each keeps a thread.
const WAITING_MAX: usize = 256;
/// A `LIMIT` up to this many rows is no long read.
const FEW_ROWS: u64 = 1_000;

#[derive(Default)]
pub(super) struct ScanDoor {
    /// All that a statement looks at while the door is open.
    closed: AtomicBool,
    state: parking_lot::Mutex<State>,
    changed: parking_lot::Condvar,
}

#[derive(Default)]
struct State {
    closed: Option<Closed>,
    rests_until: Option<Instant>,
    waiting: usize,
}

struct Closed {
    tables: Vec<String>,
    since: Instant,
}

/// The door is closed until this is dropped.
pub(super) struct ClosedDoor<'a>(&'a ScanDoor);

impl ScanDoor {
    /// Close the door for new scans of `tables`. `None`: there are none, it is
    /// closed already, or it was closed too short a time ago.
    pub(super) fn close(&self, tables: Vec<String>) -> Option<ClosedDoor<'_>> {
        let since = Instant::now();
        let mut state = self.state.lock();
        let rests = state.rests_until.is_some_and(|until| since < until);
        if tables.is_empty() || rests || state.closed.is_some() {
            return None;
        }
        state.closed = Some(Closed { tables, since });
        self.closed.store(true, Ordering::Release);
        Some(ClosedDoor(self))
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Wait until the door opens, if it is closed for one of `tables`. What
    /// `lend_slot` returns is kept for as long as that takes.
    fn wait<T>(&self, tables: &[String], lend_slot: impl FnOnce() -> T) {
        let mut state = self.state.lock();
        let Some(since) = state
            .closed
            .as_ref()
            .filter(|closed| tables.iter().any(|table| closed.tables.contains(table)))
            .map(|closed| closed.since)
        else {
            return;
        };
        if state.waiting >= WAITING_MAX {
            return;
        }
        state.waiting += 1;
        let _slot = lend_slot();
        let until = since + SCAN_WAIT_MAX;
        while state
            .closed
            .as_ref()
            .is_some_and(|closed| closed.since == since)
        {
            if self.changed.wait_until(&mut state, until).timed_out() {
                break;
            }
        }
        state.waiting -= 1;
    }

    #[cfg(test)]
    fn waiting(&self) -> usize {
        self.state.lock().waiting
    }
}

impl Drop for ClosedDoor<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        if let Some(closed) = state.closed.take() {
            state.rests_until = Some(Instant::now() + closed.since.elapsed() * REST);
        }
        self.0.closed.store(false, Ordering::Release);
        self.0.changed.notify_all();
    }
}

thread_local! {
    static STATEMENTS: Cell<u32> = const { Cell::new(0) };
}

/// This thread runs a statement. One that starts inside another doesn't wait.
pub(crate) struct InStatement(());

impl InStatement {
    fn enter() -> (Self, bool) {
        let outer = STATEMENTS.with(|depth| depth.replace(depth.get() + 1));
        (Self(()), outer == 0)
    }
}

impl Drop for InStatement {
    fn drop(&mut self) {
        STATEMENTS.with(|depth| depth.set(depth.get() - 1));
    }
}

impl RedDBRuntime {
    /// Call it before a client's statement takes any lock, and keep the answer
    /// until the statement has ended.
    #[inline]
    pub(crate) fn pass_scan_door(&self, sql: &str, expr: Option<&QueryExpr>) -> InStatement {
        let (statement, outermost) = InStatement::enter();
        #[cfg(not(target_family = "wasm"))]
        if outermost && self.inner.scan_door.is_closed() {
            self.wait_at_scan_door(sql, expr);
        }
        #[cfg(target_family = "wasm")]
        let _ = (outermost, sql, expr);
        statement
    }

    #[cfg(not(target_family = "wasm"))]
    #[cold]
    fn wait_at_scan_door(&self, sql: &str, expr: Option<&QueryExpr>) {
        // Others can be waiting for what this thread or its transaction holds.
        let in_transaction = self
            .inner
            .transaction_state
            .in_transaction(super::execution_context::current_connection_id());
        if in_transaction
            || super::execution_context::capture_current_snapshot().is_some()
            || super::lock_manager::LockManager::thread_holds_fast_intent()
            || self
                .db()
                .store()
                .vault_publication_lock
                .is_owned_by_current_thread()
        {
            return;
        }
        let mut sql = sql;
        while let Ok(Some((_, inner))) = super::within_clause::try_strip_within_prefix(sql) {
            sql = inner;
        }
        let parsed;
        let expr = match expr {
            Some(expr) => expr,
            None if super::statement_frame::statement_is_write(sql) => return,
            None => match super::query_request::parse_client_statement(sql) {
                Some(expr) => {
                    parsed = expr;
                    &parsed
                }
                None => return,
            },
        };
        if !matches!(expr, QueryExpr::Table(_) | QueryExpr::Join(_)) {
            return;
        }
        // An error shows when the statement runs.
        let Ok(tables) = self.tables_of_statement(sql, Some(expr)) else {
            return;
        };
        let indexed: std::collections::HashSet<String> = tables
            .iter()
            .flat_map(|table| self.index_store_ref().indexed_columns_set(table))
            .collect();
        let is_indexed =
            |column: &str| matches!(column, "rid" | "entity_id") || indexed.contains(column);
        if picks_few_rows(expr, &is_indexed) {
            return;
        }
        // Another statement, a write for example, runs in the place of this one.
        let admission = self.execution_admission();
        self.inner.scan_door.wait(&tables, || admission.lend_slot());
    }
}

/// Whether a read is likely short: an index finds its rows, or a `LIMIT` ends
/// it. In doubt it is.
fn picks_few_rows(expr: &QueryExpr, is_indexed: &dyn Fn(&str) -> bool) -> bool {
    match expr {
        QueryExpr::Table(query) => {
            let condition = match (&query.where_expr, &query.filter) {
                (Some(condition), _) => Some(condition.clone()),
                (None, Some(filter)) => Some(filter_to_expr(filter)),
                (None, None) => None,
            };
            let inner = match &query.source {
                Some(TableSource::Subquery(inner)) => picks_few_rows(inner, is_indexed),
                _ => false,
            };
            inner
                || ends_early(query, condition.is_none(), is_indexed)
                || condition.is_some_and(|condition| is_answered_by_index(&condition, is_indexed))
        }
        QueryExpr::Join(join) => {
            picks_few_rows(&join.left, is_indexed)
                || picks_few_rows(&join.right, is_indexed)
                || join
                    .filter
                    .as_ref()
                    .is_some_and(|filter| is_answered_by_index(&filter_to_expr(filter), is_indexed))
        }
        _ => false,
    }
}

/// Whether a small `LIMIT` ends the read of the table itself.
fn ends_early(query: &TableQuery, reads_all: bool, is_indexed: &dyn Fn(&str) -> bool) -> bool {
    let small = query.limit.map_or(query.limit_param.is_some(), |limit| {
        limit <= FEW_ROWS && query.offset.unwrap_or(0) <= FEW_ROWS
    });
    let one_row_each = query.group_by.is_empty()
        && query.group_by_exprs.is_empty()
        && query.grouping_sets.is_empty()
        && query.distinct_on.is_empty()
        && !query.distinct
        && query.sessionize.is_none()
        && !matches!(
            query.source,
            Some(TableSource::Subquery(_) | TableSource::SetOperation { .. })
        )
        && query.select_items.iter().all(|item| {
            matches!(
                item,
                SelectItem::Wildcard
                    | SelectItem::Expr {
                        expr: Expr::Column { .. } | Expr::Literal { .. },
                        ..
                    }
            )
        });
    let in_order = match query.order_by.first() {
        None => reads_all,
        Some(first) => match (&first.expr, &first.field) {
            (Some(expr), _) => column(expr).is_some_and(is_indexed),
            (None, FieldRef::TableColumn { column, .. }) => is_indexed(column),
            _ => false,
        },
    };
    small && one_row_each && in_order
}

fn column(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column {
            field: FieldRef::TableColumn { column, .. },
            ..
        } => Some(column),
        _ => None,
    }
}

/// Whether an equality, a list or a range with two ends on an indexed column
/// limits the rows.
fn is_answered_by_index(condition: &Expr, is_indexed: &dyn Fn(&str) -> bool) -> bool {
    let mut parts = Vec::new();
    let mut pending = vec![condition];
    while let Some(part) = pending.pop() {
        match part {
            Expr::BinaryOp {
                op: BinOp::And,
                lhs,
                rhs,
                ..
            } => pending.extend([lhs.as_ref(), rhs.as_ref()]),
            part => parts.push(part),
        }
    }
    let (mut from, mut to) = (Vec::new(), Vec::new());
    for part in parts {
        match part {
            Expr::BinaryOp { op, lhs, rhs, .. } => match op {
                BinOp::Or
                    if is_answered_by_index(lhs, is_indexed)
                        && is_answered_by_index(rhs, is_indexed) =>
                {
                    return true;
                }
                BinOp::Eq => {
                    // `a = b` picks nothing. `x IN (…)` can be `x IN (…) = TRUE`.
                    let picks = match (column(lhs), column(rhs)) {
                        (Some(name), None) | (None, Some(name)) => is_indexed(name),
                        (None, None) => is_answered_by_index(lhs, is_indexed),
                        (Some(_), Some(_)) => false,
                    };
                    if picks {
                        return true;
                    }
                }
                BinOp::Gt | BinOp::Ge => {
                    from.extend(column(lhs));
                    to.extend(column(rhs));
                }
                BinOp::Lt | BinOp::Le => {
                    to.extend(column(lhs));
                    from.extend(column(rhs));
                }
                _ => {}
            },
            Expr::InList {
                target,
                values,
                negated: false,
                ..
            } => {
                let listed = !matches!(values.as_slice(), [Expr::Subquery { .. }]);
                if listed && column(target).is_some_and(is_indexed) {
                    return true;
                }
            }
            Expr::Between {
                target,
                negated: false,
                ..
            } if column(target).is_some_and(is_indexed) => return true,
            _ => {}
        }
    }
    from.iter()
        .any(|&name| to.contains(&name) && is_indexed(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_reads_pass_and_scans_wait() {
        let is_indexed = |column: &str| matches!(column, "id" | "at");
        let passes = |sql: &str| {
            let expr = super::super::query_request::parse_client_statement(sql).expect(sql);
            picks_few_rows(&expr, &is_indexed)
        };
        for sql in [
            "SELECT * FROM t WHERE id = 5",
            "SELECT * FROM t WHERE id = $1",
            "SELECT name FROM t WHERE score > 3 AND id IN (1, 2, 3)",
            "SELECT * FROM t WHERE id = 1 OR id = 2",
            "SELECT SUM(score) FROM t WHERE at BETWEEN 10 AND 20",
            "SELECT SUM(score) FROM t WHERE at >= 10 AND at < 20",
            "SELECT * FROM t LIMIT 10",
            "SELECT * FROM t WHERE score > 3 ORDER BY id DESC LIMIT 20",
            "SELECT * FROM (SELECT * FROM t WHERE id = 5) AS one",
            "SELECT t.name FROM t JOIN u ON t.id = u.t WHERE t.id = 5",
        ] {
            assert!(passes(sql), "{sql}");
        }
        for sql in [
            "SELECT * FROM t",
            "SELECT COUNT(*) FROM t",
            "SELECT * FROM t WHERE score = 5",
            "SELECT * FROM t WHERE id > 5",
            "SELECT * FROM t WHERE id = 1 OR score = 2",
            "SELECT * FROM t WHERE score > 3 LIMIT 10",
            "SELECT * FROM t ORDER BY score LIMIT 10",
            "SELECT * FROM t LIMIT 100000",
            "SELECT score, COUNT(*) FROM t GROUP BY score LIMIT 10",
            "SELECT * FROM t WHERE id NOT IN (1, 2)",
            "SELECT t.name FROM t JOIN u ON t.id = u.t",
        ] {
            assert!(!passes(sql), "{sql}");
        }
    }

    #[test]
    fn the_door_is_closed_for_a_tenth_of_the_time_at_most() {
        let door = ScanDoor::default();
        let tables = vec!["t".to_string()];
        assert!(door.close(Vec::new()).is_none(), "nothing to close it for");
        let closed = door.close(tables.clone()).expect("first time");
        assert!(door.close(tables.clone()).is_none(), "closed already");
        std::thread::sleep(Duration::from_millis(100));
        drop(closed);
        assert!(!door.is_closed());
        let opened = Instant::now();
        assert!(door.close(tables.clone()).is_none(), "it has to rest");
        while door.close(tables.clone()).is_none() {
            assert!(opened.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(opened.elapsed() >= Duration::from_millis(890));
    }

    #[test]
    fn a_scan_waits_for_its_own_tables_and_only_until_the_door_opens() {
        let door = ScanDoor::default();
        let tables = |name: &str| vec!["other".to_string(), name.to_string()];
        let closed = door.close(vec!["t".to_string()]).expect("closed");
        let unwanted: fn() = || panic!("not behind this door");
        door.wait(&tables("u"), unwanted);
        std::thread::scope(|scope| {
            let scan = scope.spawn(|| door.wait(&tables("t"), || ()));
            while door.waiting() == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(Duration::from_millis(50));
            assert!(!scan.is_finished());
            drop(closed);
            scan.join().expect("scan");
        });
        assert_eq!(door.waiting(), 0);
    }
}
