//! A primary that becomes a replica ends the open transactions with changes.
//!
//! Their rows have ids that the new primary gives to other rows, so they must be
//! gone before the first row of the new primary arrives. The change of role
//! takes them back for the clients. A client that comes back gets an error for
//! every statement until its ROLLBACK or COMMIT.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use super::execution_context::current_connection_id;
use super::statement_frame::StatementIdentity;
use super::RedDBRuntime;
use crate::storage::UnifiedStore;
use crate::{RedDBError, RedDBResult};

const PAUSE: Duration = Duration::from_millis(1);

thread_local! {
    /// The connection whose turn this thread has. A statement can run others.
    static HELD: Cell<Option<u64>> = const { Cell::new(None) };
}

/// One transaction that has changed something.
#[derive(Default)]
struct Turn {
    /// Statements that change something, or end the transaction, right now.
    running: AtomicUsize,
    /// This server became a replica. No statement may start any more.
    ended: AtomicBool,
    undo_finished: AtomicBool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum DemotionPhase {
    #[default]
    Idle,
    Fenced,
    Marked,
    Refused,
}

#[derive(Default)]
pub(crate) struct TransactionTurns {
    turns: parking_lot::RwLock<HashMap<u64, Arc<Turn>>>,
    /// How many of them have ended. Statements look only here.
    ended: AtomicUsize,
    demotion: parking_lot::Mutex<DemotionPhase>,
    failed_demotion: OnceLock<String>,
    #[cfg(test)]
    pub(super) fail_next_version_undo: AtomicBool,
}

impl TransactionTurns {
    pub(super) fn begin_demotion(&self) -> Demotion<'_> {
        *self.demotion.lock() = DemotionPhase::Fenced;
        Demotion(self)
    }

    fn needs_marker(&self) -> RedDBResult<bool> {
        match *self.demotion.lock() {
            DemotionPhase::Idle | DemotionPhase::Marked => Ok(false),
            DemotionPhase::Fenced => Ok(true),
            DemotionPhase::Refused => Err(self.demotion_error()),
        }
    }

    pub(super) fn publish_demotion_control(
        &self,
        store: &UnifiedStore,
        state: &crate::serde_json::Value,
    ) -> RedDBResult<()> {
        let result = if store.is_read_only() {
            Err(RedDBError::ReadOnly(
                "cannot persist primary demotion".into(),
            ))
        } else {
            UnifiedStore::outside_deferred_capture(|| {
                UnifiedStore::without_deferred_fsyncs(|| {
                    store
                        .publish_replica_control(None, state)
                        .map_err(RedDBError::from)
                })
            })
        };
        result.inspect_err(|error| {
            self.fail_demotion(format!("failed to persist primary demotion: {error}"));
        })
    }

    pub(super) fn fail_demotion(&self, reason: String) {
        self.failed_demotion.get_or_init(|| {
            tracing::error!(%reason, "incomplete primary demotion prevents replication");
            reason
        });
    }

    fn demotion_error(&self) -> RedDBError {
        let reason = self
            .failed_demotion
            .get()
            .map_or("primary demotion did not complete", String::as_str);
        RedDBError::Internal(format!(
            "{reason}. Rebuild the replica from a fresh primary snapshot before rejoining"
        ))
    }

    pub(super) fn check_demotion(&self) -> RedDBResult<()> {
        if self.failed_demotion.get().is_some() {
            return Err(self.demotion_error());
        }
        Ok(())
    }

    fn get(&self, connection: u64) -> Option<Arc<Turn>> {
        self.turns.read().get(&connection).cloned()
    }

    fn is_current(&self, connection: u64, turn: &Arc<Turn>) -> bool {
        let turns = self.turns.read();
        turns
            .get(&connection)
            .is_some_and(|now| Arc::ptr_eq(now, turn))
    }

    fn remove(&self, connection: u64, turn: &Arc<Turn>) {
        let mut turns = self.turns.write();
        let current = turns.get(&connection);
        if current.is_some_and(|now| Arc::ptr_eq(now, turn)) {
            turns.remove(&connection);
            if turn.ended.load(Ordering::SeqCst) {
                self.ended.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }
}

pub(super) struct Demotion<'a>(&'a TransactionTurns);

impl Demotion<'_> {
    pub(super) fn complete(self) {
        *self.0.demotion.lock() = DemotionPhase::Idle;
    }
}

impl Drop for Demotion<'_> {
    fn drop(&mut self) {
        if *self.0.demotion.lock() != DemotionPhase::Idle {
            self.0
                .fail_demotion("primary demotion did not complete".into());
        }
    }
}

/// The change of role waits while this lives.
pub(crate) struct RunningTurn<'a> {
    turns: &'a TransactionTurns,
    connection: u64,
    turn: Arc<Turn>,
    ends: bool,
    held_before: Option<u64>,
}

impl Drop for RunningTurn<'_> {
    fn drop(&mut self) {
        HELD.with(|held| held.set(self.held_before));
        if self.ends {
            self.turns.remove(self.connection, &self.turn);
        }
        self.turn.running.fetch_sub(1, Ordering::SeqCst);
    }
}

fn ended() -> RedDBError {
    RedDBError::ReadOnly(
        "this server became a replica and rolled the transaction back: \
         send ROLLBACK and repeat the transaction on the primary"
            .to_string(),
    )
}

/// COMMIT and ROLLBACK, but not ROLLBACK TO SAVEPOINT.
fn ends_transaction(statement: &StatementIdentity<'_>) -> bool {
    use reddb_rql::ast::{QueryExpr, TxnControl};
    match statement {
        StatementIdentity::Expr(expr) => matches!(
            expr,
            QueryExpr::TransactionControl(TxnControl::Commit | TxnControl::Rollback)
        ),
        StatementIdentity::Text(text) | StatementIdentity::UncachedText(text) => {
            let mut words = text
                .split(|c: char| c.is_whitespace() || c == ';')
                .filter(|word| !word.is_empty());
            let first = words.next().unwrap_or_default();
            ["COMMIT", "END", "ROLLBACK", "ABORT"]
                .iter()
                .any(|word| first.eq_ignore_ascii_case(word))
                && !words.any(|word| word.eq_ignore_ascii_case("TO"))
        }
    }
}

impl RedDBRuntime {
    pub(super) fn prepare_demotion_undo(&self) -> RedDBResult<()> {
        let turns = &self.inner.transaction_turns;
        if !turns.needs_marker()? {
            return Ok(());
        }
        let db = self.db();
        let store = db.store();
        let _publication = store.vault_publication_lock.lock();
        if !turns.needs_marker()? {
            return Ok(());
        }
        if db.options().mode.is_persistent() {
            turns
                .publish_demotion_control(&store, &crate::json!({"demotion_pending": true}))
                .inspect_err(|_| *turns.demotion.lock() = DemotionPhase::Refused)?;
        }
        *turns.demotion.lock() = DemotionPhase::Marked;
        Ok(())
    }

    pub(super) fn note_demotion_undo_failure(
        &self,
        connection: u64,
        error: &impl std::fmt::Display,
    ) {
        let turns = &self.inner.transaction_turns;
        let active = *turns.demotion.lock() != DemotionPhase::Idle;
        if active && turns.get(connection).is_some() && self.prepare_demotion_undo().is_ok() {
            turns.fail_demotion(format!(
                "transaction rollback failed for connection {connection}: {error}"
            ));
        }
    }

    fn run_turn(&self, connection: u64, turn: Arc<Turn>, ends: bool) -> Option<RunningTurn<'_>> {
        turn.running.fetch_add(1, Ordering::SeqCst);
        if turn.ended.load(Ordering::SeqCst) && !turn.undo_finished.load(Ordering::SeqCst) {
            turn.running.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(RunningTurn {
            turns: &self.inner.transaction_turns,
            connection,
            turn,
            ends,
            held_before: HELD.with(|held| held.replace(Some(connection))),
        })
    }

    /// A statement of an open transaction is about to change something.
    pub(crate) fn turn_to_write(&self) -> RedDBResult<Option<RunningTurn<'_>>> {
        let connection = current_connection_id();
        if HELD.with(Cell::get) == Some(connection)
            || !self.inner.transaction_state.in_transaction(connection)
        {
            return Ok(None);
        }
        let turns = &self.inner.transaction_turns;
        let turn = turns.get(connection).unwrap_or_else(|| {
            let mut turns = turns.turns.write();
            Arc::clone(turns.entry(connection).or_default())
        });
        if turn.ended.load(Ordering::SeqCst) {
            return Err(ended());
        }
        let running = self.run_turn(connection, turn, false).ok_or_else(ended)?;
        // A change of role that began before this turn was listed did not see it.
        if self.inner.write_gate.is_replica() || running.turn.ended.load(Ordering::SeqCst) {
            return Err(ended());
        }
        Ok(Some(running))
    }

    /// SAVEPOINT and COMMIT. Without a turn there is nothing to protect.
    pub(crate) fn turn_to_end(
        &self,
        connection: u64,
        ends: bool,
    ) -> RedDBResult<Option<RunningTurn<'_>>> {
        if HELD.with(Cell::get) == Some(connection) {
            return Ok(None);
        }
        let Some(turn) = self.inner.transaction_turns.get(connection) else {
            return Ok(None);
        };
        if turn.ended.load(Ordering::SeqCst) {
            return Err(ended());
        }
        self.run_turn(connection, turn, ends)
            .map(Some)
            .ok_or_else(ended)
    }

    /// ROLLBACK, also of a connection that closes. It waits while the change of
    /// role takes the same changes back.
    pub(crate) fn turn_to_roll_back(&self, connection: u64) -> Option<RunningTurn<'_>> {
        if HELD.with(Cell::get) == Some(connection) {
            return None;
        }
        let turn = self.inner.transaction_turns.get(connection)?;
        loop {
            match self.run_turn(connection, Arc::clone(&turn), true) {
                Some(running) => return Some(running),
                None => std::thread::sleep(PAUSE),
            }
        }
    }

    /// The error of a transaction that the change of role has ended.
    pub(crate) fn refuse_ended_transaction(&self) -> RedDBResult<()> {
        let turns = &self.inner.transaction_turns;
        if turns.ended.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let connection = current_connection_id();
        // A statement that was already running may finish.
        if HELD.with(Cell::get) == Some(connection) {
            return Ok(());
        }
        match turns.get(connection) {
            Some(turn) if turn.ended.load(Ordering::SeqCst) => Err(ended()),
            _ => Ok(()),
        }
    }

    pub(super) fn refuse_statement_of_ended_transaction(
        &self,
        statement: &StatementIdentity<'_>,
    ) -> RedDBResult<()> {
        self.refuse_ended_transaction().or_else(|error| {
            if ends_transaction(statement) {
                Ok(())
            } else {
                Err(error)
            }
        })
    }

    /// Takes back every open transaction with changes. The role is a replica
    /// already. Statements that run now end first: one can wait for a row of
    /// another transaction, so all of them are looked at again and again.
    pub(crate) fn end_transactions_of_the_former_primary(&self) -> RedDBResult<()> {
        self.prepare_demotion_undo()?;
        let turns = &self.inner.transaction_turns;
        let mut left: Vec<(u64, Arc<Turn>)> = {
            let listed = turns.turns.write();
            for turn in listed.values() {
                if !turn.ended.swap(true, Ordering::SeqCst) {
                    turns.ended.fetch_add(1, Ordering::SeqCst);
                }
            }
            listed
                .iter()
                .filter(|(_, turn)| !turn.undo_finished.load(Ordering::SeqCst))
                .map(|(connection, turn)| (*connection, Arc::clone(turn)))
                .collect()
        };
        loop {
            left.retain(|(connection, turn)| {
                if turn.running.load(Ordering::SeqCst) != 0 {
                    return true;
                }
                // Its own COMMIT or ROLLBACK can have ended it meanwhile.
                if turns.is_current(*connection, turn) {
                    self.end_transaction_for_its_client(*connection);
                }
                turn.undo_finished.store(true, Ordering::SeqCst);
                false
            });
            if left.is_empty() {
                return turns.check_demotion();
            }
            std::thread::sleep(PAUSE);
        }
    }

    fn end_transaction_for_its_client(&self, connection: u64) {
        let state = &self.inner.transaction_state;
        let isolation = state.characteristics(connection);
        let tenant = state.local_tenant(connection);
        if let Err(error) = self.undo_connection(connection) {
            self.note_demotion_undo_failure(connection, &error);
        }
        // Until the client ends it, its next statement must not run on its own.
        if let Some((isolation, _)) = isolation {
            state.begin_with_access_mode(connection, isolation, true);
            if let Some(tenant) = tenant {
                state.set_local_tenant(connection, tenant);
            }
        }
    }
}

#[cfg(test)]
mod tests;
