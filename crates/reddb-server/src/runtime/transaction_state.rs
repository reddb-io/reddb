//! Native compatibility path and error classification for shared transaction state.
use reddb_engine::transaction::state::SavepointError;
pub(crate) use reddb_engine::transaction::state::TransactionState;

impl super::RedDBRuntime {
    pub(crate) fn transaction_characteristics(
        &self,
    ) -> Option<(crate::storage::transaction::IsolationLevel, bool)> {
        self.inner
            .transaction_state
            .characteristics(super::execution_context::current_connection_id())
    }

    pub(crate) fn check_transaction_write(&self) -> crate::RedDBResult<()> {
        self.refuse_ended_transaction()?;
        if self
            .transaction_characteristics()
            .is_some_and(|(_, read_only)| read_only)
        {
            return Err(crate::RedDBError::ReadOnly(
                "cannot execute a write in a read-only transaction".into(),
            ));
        }
        Ok(())
    }
}

impl From<SavepointError> for crate::api::RedDBError {
    fn from(error: SavepointError) -> Self {
        Self::Query(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBError;
    use crate::storage::transaction::IsolationLevel;

    #[test]
    fn missing_savepoints_preserve_native_error_classification() {
        let state = TransactionState::new();
        state.begin(1, IsolationLevel::SnapshotIsolation);
        for error in [
            state.release_savepoint(1, "missing").err(),
            state.rollback_to_savepoint(1, "missing").err(),
        ] {
            let native: RedDBError = error.expect("missing savepoint fails").into();
            assert!(
                matches!(native, RedDBError::Query(message) if message == "savepoint missing does not exist")
            );
        }
    }
}
