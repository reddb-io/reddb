//! Row policies and tenancy of queues.
//!
//! A message is protected like a row of a table. A caller reads the messages
//! that SELECT admits, removes those that DELETE admits as well, and adds those
//! that INSERT admits. A message that the caller may not see stays in the queue,
//! and a command that names it answers as if it did not exist. Queues without
//! policies or tenancy, and callers whom no policy limits, skip every check.

use reddb_rql::ast::{PolicyAction, QueueCommand};
use reddb_types::Value;

use super::execution_context::{
    current_tenant, row_policies_limit_caller, snapshot_bundle, with_snapshot_bundle,
    SnapshotBundle,
};
use super::impl_dml_support::{dotted_tail_already_set, merge_dotted_tenant};
use super::impl_queue::{find_queue_dedup, row_text, QUEUE_META_COLLECTION};
use super::rls_injection::{entity_passes_rls_action, RowPolicyScope};
use crate::storage::unified::entity::QueueMessageData;
use crate::storage::{EntityData, EntityId, EntityKind, UnifiedEntity, UnifiedStore};
use crate::{RedDBError, RedDBResult, RedDBRuntime};

/// What a caller needs on a message to take it out of the queue.
pub(super) const TAKE_MESSAGE: &[PolicyAction] = &[PolicyAction::Select, PolicyAction::Delete];

/// Run work that the server does on its own behalf, which the row policies of
/// the caller don't limit. The tenant stays, because it selects who is woken.
pub(super) fn as_server<R>(run: impl FnOnce() -> R) -> R {
    let server = SnapshotBundle {
        auth: None,
        auth_principal: None,
        anonymous: false,
        ..snapshot_bundle()
    };
    with_snapshot_bundle(&server, run)
}

/// What a push finds out about its deduplication key.
pub(super) enum KnownKey {
    /// This message has it, so the push is a duplicate.
    Duplicate(EntityId),
    /// The key is free. `rows` are those of the key that don't count.
    Free { rows: Vec<EntityId> },
}

impl RedDBRuntime {
    pub(super) fn checks_queue_messages(&self, queue: &str) -> bool {
        self.is_rls_enabled(queue) && row_policies_limit_caller()
    }

    /// Resolve the policies that `cmd` checks, before it takes a lock. A READ
    /// does this for each probe, see `group_read_arbitrated`.
    pub(super) fn prepare_queue_policies(
        &self,
        cmd: &QueueCommand,
    ) -> RedDBResult<Option<RowPolicyScope>> {
        use PolicyAction::{Insert, Select};
        let (queue, actions): (&str, &[PolicyAction]) = match cmd {
            QueueCommand::Push {
                queue,
                dedup_key: Some(_),
                ..
            } => (queue, &[Insert, Select]),
            QueueCommand::Push { queue, .. } | QueueCommand::PushBatch { queue, .. } => {
                (queue, &[Insert])
            }
            QueueCommand::Pop { queue, .. }
            | QueueCommand::Purge { queue }
            | QueueCommand::Ack { queue, .. }
            | QueueCommand::AckBatch { queue, .. }
            | QueueCommand::Move { source: queue, .. } => (queue, TAKE_MESSAGE),
            QueueCommand::Peek { queue, .. }
            | QueueCommand::Len { queue }
            | QueueCommand::GroupRead { queue, .. }
            | QueueCommand::Pending { queue, .. }
            | QueueCommand::Claim { queue, .. }
            | QueueCommand::Extend { queue, .. }
            | QueueCommand::Nack { queue, .. } => (queue, &[Select]),
            QueueCommand::GroupCreate { .. } | QueueCommand::GroupSeek { .. } => return Ok(None),
        };
        let scope = self.row_policy_scope();
        self.prepare_entity_policies(queue, actions)?;
        if let QueueCommand::Move { destination, .. } = cmd {
            self.prepare_entity_policies(destination, &[Insert])?;
        }
        Ok(scope)
    }

    /// Add the tenant of the caller to pushed objects that lack it, as INSERT
    /// does for the rows of a table. `None` when there is nothing to add.
    pub(super) fn fill_message_tenant(&self, cmd: &QueueCommand) -> Option<QueueCommand> {
        let (QueueCommand::Push { queue, .. } | QueueCommand::PushBatch { queue, .. }) = cmd else {
            return None;
        };
        if !self.checks_queue_messages(queue) {
            return None;
        }
        let column = self.tenant_column(queue)?;
        let (root, path) = column.split_once('.')?;
        if !root.eq_ignore_ascii_case("payload") {
            return None;
        }
        let tenant = current_tenant()?;
        let mut filled = cmd.clone();
        let messages = match &mut filled {
            QueueCommand::Push { value, .. } => std::slice::from_mut(value),
            QueueCommand::PushBatch { values, .. } => values.as_mut_slice(),
            _ => return None,
        };
        for message in messages {
            if matches!(message, Value::Json(_)) && !dotted_tail_already_set(message, path) {
                // Not an object: the policy check refuses it.
                if let Ok(merged) = merge_dotted_tenant(message.clone(), path, &tenant) {
                    *message = merged;
                }
            }
        }
        Some(filled)
    }

    /// `None` when the message is no longer in the queue.
    fn queue_message_access(
        &self,
        queue: &str,
        message_id: EntityId,
        actions: &[PolicyAction],
    ) -> RedDBResult<Option<bool>> {
        let store = self.db().store();
        let Some(message) = store.try_get(queue, message_id, usize::MAX)? else {
            return Ok(None);
        };
        for action in actions {
            if !entity_passes_rls_action(self, queue, *action, &message)? {
                return Ok(Some(false));
            }
        }
        Ok(Some(true))
    }

    /// Whether the policies admit the message for every one of `actions`. One
    /// that is gone has nothing to hide, and the command handles it as always.
    pub(super) fn queue_message_admitted(
        &self,
        queue: &str,
        message_id: EntityId,
        actions: &[PolicyAction],
    ) -> bool {
        if !self.checks_queue_messages(queue) {
            return true;
        }
        match self.queue_message_access(queue, message_id, actions) {
            Ok(admitted) => admitted.unwrap_or(true),
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(queue, error = %error, "row policy of a queue message failed; the message stays hidden");
                false
            }
        }
    }

    /// Refuse a delivery whose message the caller may not see, with the answer
    /// for a delivery that does not exist.
    pub(super) fn check_queue_delivery(
        &self,
        queue: &str,
        group: &str,
        message_id: EntityId,
        delivery_id: Option<&str>,
    ) -> RedDBResult<()> {
        if self.queue_message_admitted(queue, message_id, &[PolicyAction::Select]) {
            return Ok(());
        }
        Err(match delivery_id {
            Some(id) => RedDBError::Query(format!(
                "delivery_id '{id}' does not resolve to a live pending delivery"
            )),
            None => RedDBError::NotFound(format!(
                "no pending delivery for message '{}' on queue '{queue}' (group '{group}')",
                message_id.raw()
            )),
        })
    }

    /// Refuse to acknowledge a message that the caller sees but may not remove.
    pub(super) fn check_queue_ack(&self, queue: &str, message_id: EntityId) -> RedDBResult<()> {
        if self.queue_message_admitted(queue, message_id, &[PolicyAction::Select])
            && !self.queue_message_admitted(queue, message_id, &[PolicyAction::Delete])
        {
            return Err(RedDBError::Query(format!(
                "delete from queue '{queue}' denied by row-level security"
            )));
        }
        Ok(())
    }

    /// Refuse all `messages` (payload and priority) when the policies of
    /// `queue` don't admit one of them. Call it before the first one is stored.
    pub(super) fn check_queue_push<'a>(
        &self,
        queue: &str,
        messages: impl IntoIterator<Item = (&'a Value, Option<i32>)>,
        max_attempts: u32,
    ) -> RedDBResult<()> {
        if !self.checks_queue_messages(queue) {
            return Ok(());
        }
        for (payload, priority) in messages {
            let message = UnifiedEntity::new(
                EntityId::new(0),
                EntityKind::QueueMessage {
                    queue: queue.to_string(),
                    position: 0,
                },
                EntityData::QueueMessage(Box::new(QueueMessageData {
                    payload: payload.clone(),
                    priority,
                    enqueued_at_ns: super::impl_queue::now_ns(),
                    attempts: 0,
                    max_attempts,
                    acked: false,
                })),
            );
            crate::application::ports::ensure_insert_entity_rls(self, queue, &message).map_err(
                |error| match (self.tenant_column(queue), error) {
                    (Some(column), RedDBError::Query(reason)) => RedDBError::Query(format!(
                        "{reason}; a message needs the tenant of its sender in '{column}'"
                    )),
                    (_, error) => error,
                },
            )?;
        }
        Ok(())
    }

    /// The message that makes a push with this key a duplicate. A key that
    /// belongs to a message the caller may not see counts as free: the push goes
    /// through, and nothing says that the key exists.
    pub(super) fn find_queue_duplicate(
        &self,
        store: &UnifiedStore,
        queue: &str,
        dedup_key: &str,
        now_ns: u64,
    ) -> RedDBResult<KnownKey> {
        if !self.checks_queue_messages(queue) {
            let known = find_queue_dedup(store, queue, dedup_key, now_ns)?;
            return Ok(known.map_or(KnownKey::Free { rows: Vec::new() }, KnownKey::Duplicate));
        }
        let tenant = current_tenant();
        let rows = super::queue_storage_index::dedup_rows(
            store,
            queue,
            Some(dedup_key),
            now_ns,
            usize::MAX,
        )?;
        for &(row, message) in &rows {
            let Some(message) = message.map(EntityId::new) else {
                continue;
            };
            let known = match self.queue_message_access(queue, message, &[PolicyAction::Select])? {
                Some(admitted) => admitted,
                // Already consumed, so only the tenant of the push is left.
                None => {
                    let row = store.try_get(QUEUE_META_COLLECTION, row, usize::MAX)?;
                    row.as_ref()
                        .and_then(|row| row.data.as_row())
                        .and_then(|row| row_text(row, "tenant"))
                        == tenant
                }
            };
            if known {
                return Ok(KnownKey::Duplicate(message));
            }
        }
        Ok(KnownKey::Free {
            rows: rows.into_iter().map(|(row, _)| row).collect(),
        })
    }

    /// The tenant to store with a key, for [`Self::find_queue_duplicate`].
    pub(super) fn queue_dedup_tenant(&self, queue: &str) -> Option<String> {
        self.checks_queue_messages(queue)
            .then(current_tenant)
            .flatten()
    }
}
