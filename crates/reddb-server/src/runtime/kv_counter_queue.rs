//! Combine compatible waiters already blocked on the same RMW lock. An idle
//! key never enters the queue. Every caller still crosses the same key fence
//! as PUT, DELETE and CAS before returning a result.

use super::{execution_context, RmwRowLock};
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use std::sync::mpsc::{self, Sender, TryRecvError};

const MAX_REQUESTS: usize = 32;

#[derive(PartialEq)]
struct Scope {
    collection: String,
    key: String,
    ttl_ms: u64,
    identity: Option<(String, crate::auth::Role)>,
    principal: Option<crate::auth::UserId>,
    tenant: Option<String>,
}

type Reply = Result<Option<i64>, String>;
struct Group {
    scope: Scope,
    replies: Vec<Sender<Reply>>,
}

#[derive(Default)]
pub(super) struct Waiters(parking_lot::Mutex<Option<Group>>);

pub(super) fn increment(
    runtime: &RedDBRuntime,
    row: &RmwRowLock,
    collection: &str,
    key: &str,
    ttl_ms: u64,
) -> RedDBResult<Option<i64>> {
    let store = runtime.db().store();
    let config = store.config();
    let limit = config.group_commit.max_statements.min(MAX_REQUESTS);
    if limit < 2
        || config.durability_mode != crate::api::DurabilityMode::WalDurableGrouped
        || config.embedded_wal_path.is_none()
        || store.vault_publication_lock.is_owned_by_current_thread()
        || !super::kv_write::atomic_available(runtime, collection)?
    {
        return Ok(None);
    }
    // Authorize every participant on its own thread. Keep identities and
    // tenants distinct even when two calls resolve to the same physical key.
    runtime.check_write(super::write_gate::WriteKind::Dml)?;
    runtime.check_collection_privilege(reddb_rql::ast::PolicyAction::Select, collection)?;
    runtime.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
    let scope = Scope {
        collection: collection.to_owned(),
        key: key.to_owned(),
        ttl_ms,
        identity: execution_context::current_auth_identity(),
        principal: execution_context::current_auth_principal(),
        tenant: execution_context::current_tenant(),
    };
    let waiters = row.counter_waiters.get_or_init(Default::default);
    let (send, receive) = mpsc::channel();
    {
        let mut open = waiters.0.lock();
        if open
            .as_ref()
            .is_some_and(|g| g.scope != scope || g.replies.len() >= limit)
        {
            return Ok(None);
        }
        open.get_or_insert_with(|| Group {
            scope,
            replies: Vec::new(),
        })
        .replies
        .push(send);
    }
    let _key = row.lock();
    match receive.try_recv() {
        Ok(reply) => return reply.map_err(RedDBError::Internal),
        Err(TryRecvError::Disconnected) => {
            return Err(RedDBError::Internal(
                "counter publication was interrupted".into(),
            ))
        }
        Err(TryRecvError::Empty) => {}
    }
    let group = waiters
        .0
        .lock()
        .take()
        .expect("unanswered waiter owns an open group");
    let result = if group.replies.len() > 1 {
        super::impl_kv::KvAtomicOps::new(runtime).try_increment_group(
            collection,
            key,
            ttl_ms,
            group.replies.len(),
        )
    } else {
        Ok(None)
    };
    match result {
        Ok(Some(values)) => {
            assert_eq!(values.len(), group.replies.len());
            for (reply, value) in group.replies.into_iter().zip(values) {
                let _ = reply.send(Ok(Some(value)));
            }
        }
        Ok(None) => {
            // Only an explicit pre-write decline permits a scalar fallback.
            for reply in group.replies {
                let _ = reply.send(Ok(None));
            }
        }
        Err(error) => {
            for reply in group.replies {
                let _ = reply.send(Err(error.to_string()));
            }
            return Err(error);
        }
    }
    receive
        .try_recv()
        .expect("publisher also answers its own request")
        .map_err(RedDBError::Internal)
}
