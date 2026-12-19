//! Combine compatible waiters already blocked on the same RMW lock. An idle
//! key never enters the queue. The group leader holds the same key fence
//! as PUT, DELETE and CAS through publication.

use super::{execution_context, RmwRowLock};
use crate::{RedDBError, RedDBResult, RedDBRuntime};
use std::sync::mpsc::{self, Sender};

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::CollectionModel;
    use crate::runtime::impl_kv::KvAtomicOps;
    use reddb_types::Value;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    #[test]
    fn replicated_counter_queue_flushes_at_eight_and_returns_each_receipt() {
        assert_counter_receipts::<8>();
        assert_counter_receipts::<{ reddb_file::PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT }>();
    }

    fn assert_counter_receipts<const LIMIT: usize>() {
        let runtime = RedDBRuntime::with_options(
            crate::RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("open");
        runtime.execute_query("CREATE KV counts").expect("catalog");
        let base = runtime.primary_logical_head_lsn();
        let row = runtime.inner.rmw_locks.lock_for("counts", "hot");
        let gate = row.lock();
        let mut writers = Vec::new();
        for _ in 0..9 {
            let rt = runtime.clone();
            let row = row.clone();
            writers.push(std::thread::spawn(move || {
                let receipt =
                    crate::runtime::transactional_replication::CommitReceiptScope::begin(&rt);
                let mut head = 0;
                let value = replicated_increment_with_limit::<LIMIT>(&rt, &row, || {
                    head = rt.primary_logical_head_lsn();
                    KvAtomicOps::new(&rt).incr_locked(CollectionModel::KV, "counts", "hot", 1, None)
                })
                .expect("published");
                (value, receipt.lsn().expect("individual receipt"), head)
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while row
            .counter_waiters
            .get()
            .map(|w| w.1.entering.load(Ordering::Relaxed))
            != Some(9)
        {
            assert!(Instant::now() < deadline, "writers did not enter the queue");
            std::thread::yield_now();
        }
        drop(gate);
        let mut results: Vec<_> = writers.into_iter().map(|w| w.join().unwrap()).collect();
        results.sort_unstable();
        for (index, (value, lsn, head)) in results.into_iter().enumerate() {
            assert_eq!(value, index as i64 + 1);
            assert_eq!(lsn, base + index as u64 + 1);
            assert_eq!(head, base + ((index / LIMIT) * LIMIT) as u64);
        }
        assert_eq!(runtime.primary_logical_head_lsn(), base + 9);
    }

    #[test]
    fn overflow_leaves_the_valid_prefix_on_the_scalar_path() {
        let dir = tempfile::tempdir().expect("database directory");
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            dir.path().join("overflow.rdb"),
        ))
        .expect("open");
        let ops = KvAtomicOps::new(&runtime);
        ops.set(
            CollectionModel::KV,
            "rate",
            "token",
            Value::Integer(i64::MAX - 1),
            None,
            false,
        )
        .expect("seed");
        let key = runtime.inner.rmw_locks.lock_for("rate", "token");
        {
            let _guard = key.lock();
            assert!(ops
                .try_increment_group("rate", "token", 120000, 2)
                .expect("preflight")
                .is_none());
        }
        assert_eq!(
            ops.incr(CollectionModel::KV, "rate", "token", 1, Some(120000))
                .expect("last valid value"),
            i64::MAX
        );
        assert!(ops
            .incr(CollectionModel::KV, "rate", "token", 1, Some(120000))
            .is_err());
        assert_eq!(
            ops.get(CollectionModel::KV, "rate", "token")
                .expect("preserved"),
            Some(Value::Integer(i64::MAX))
        );
    }

    #[test]
    fn contended_increments_keep_each_result_and_watch_event_and_rollback_together() {
        let dir = tempfile::tempdir().expect("database directory");
        // The counter queue groups requests only on the embedded WAL path.
        let options = crate::RedDBOptions::persistent(dir.path().join("rate.rdb"))
            .with_bounded_disk_residency(false);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("open");
        assert!(runtime.db().store().config().embedded_wal_path.is_some());
        runtime
            .execute_query("CREATE KV rate")
            .expect("create rate");
        let ops = KvAtomicOps::new(&runtime);
        ops.set_with_tags(
            "rate",
            "token",
            Value::Integer(98),
            Some(120000),
            &["api".into()],
            false,
        )
        .expect("tagged counter");
        for fail in [true, false] {
            let lock = runtime.inner.rmw_locks.lock_for("rate", "token");
            let gate = lock.lock();
            let mut writers = Vec::new();
            for _ in 0..8 {
                let rt = runtime.clone();
                writers.push(std::thread::spawn(move || {
                    KvAtomicOps::new(&rt).incr(
                        CollectionModel::KV,
                        "rate",
                        "token",
                        1,
                        Some(120000),
                    )
                }));
            }
            let until = Instant::now() + Duration::from_secs(10);
            let registered = loop {
                let queued = lock
                    .counter_waiters
                    .get()
                    .and_then(|waiters| waiters.0.lock().as_ref().map(|group| group.replies.len()))
                    .unwrap_or(0);
                if queued == writers.len() || Instant::now() >= until {
                    break queued;
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            runtime
                .db()
                .store()
                .test_fail_deferred_wal_append
                .store(fail, Ordering::Release);
            drop(gate);
            assert_eq!(registered, writers.len());
            let results: Vec<_> = writers
                .into_iter()
                .map(|t| t.join().expect("writer"))
                .collect();
            let events = runtime.kv_watch_events_since("rate", "token", 0, 128);
            if fail {
                assert!(results.iter().all(Result::is_err));
                assert_eq!(events.len(), 1);
                assert_eq!(
                    ops.get(CollectionModel::KV, "rate", "token")
                        .expect("original"),
                    Some(Value::Integer(98))
                );
            } else {
                let mut returned: Vec<_> = results
                    .into_iter()
                    .collect::<Result<_, _>>()
                    .expect("durable results");
                returned.sort_unstable();
                assert_eq!(returned, (99..=106).collect::<Vec<_>>());
                assert_eq!(events.len(), 9);
                for (event, value) in events[1..].iter().zip(99..=106) {
                    assert_eq!(event.before, Some(Value::Integer(value - 1).to_json()));
                    assert_eq!(event.after, Some(Value::Integer(value).to_json()));
                }
            }
        }
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            KvAtomicOps::new(&reopened)
                .get(CollectionModel::KV, "rate", "token")
                .expect("read"),
            Some(Value::Integer(106))
        );
        assert_eq!(
            reopened.inner.kv_tag_index.tags_for_key("rate", "token"),
            vec!["api".to_owned()]
        );
    }
}

type Reply = Result<Option<i64>, String>;
struct Group {
    scope: Scope,
    replies: Vec<Sender<Reply>>,
}

#[derive(Default)]
pub(super) struct Waiters(parking_lot::Mutex<Option<Group>>, ReplicatedWaiters);

#[derive(Default)]
struct ReplicatedWaiters {
    entering: std::sync::atomic::AtomicUsize,
    pending: parking_lot::Mutex<Vec<Sender<Result<(), String>>>>,
}

/// Each writer runs its own authorized mutation and persists its own outbox.
/// Only projection of these durable bytes is handed off under the key lock.
pub(super) fn replicated_increment(
    runtime: &RedDBRuntime,
    row: &RmwRowLock,
    mutate: impl FnOnce() -> RedDBResult<i64>,
) -> RedDBResult<i64> {
    replicated_increment_with_limit::<{ reddb_file::PrimaryReplicaFilePlan::WAL_APPEND_BATCH_LIMIT }>(
        runtime, row, mutate,
    )
}

fn replicated_increment_with_limit<const LIMIT: usize>(
    runtime: &RedDBRuntime,
    row: &RmwRowLock,
    mutate: impl FnOnce() -> RedDBResult<i64>,
) -> RedDBResult<i64> {
    use super::transactional_replication::CommitReceiptScope;
    use std::sync::atomic::Ordering;

    let waiters = &row.counter_waiters.get_or_init(Default::default).1;
    waiters.entering.fetch_add(1, Ordering::Relaxed);
    let guard = row.lock();
    waiters.entering.fetch_sub(1, Ordering::Relaxed);
    // Own the senders while executing: unwinding disconnects every waiter.
    let mut pending = std::mem::take(&mut *waiters.pending.lock());
    let receipt = CommitReceiptScope::begin(runtime);
    receipt.defer_counter_projection();
    let result = mutate();
    let lsn = receipt.lsn();
    drop(receipt);
    let projected = if result.is_ok()
        && lsn.is_some()
        && pending.len() + 1 < LIMIT
        && waiters.entering.load(Ordering::Relaxed) > 0
    {
        let (send, receive) = mpsc::channel();
        pending.push(send);
        *waiters.pending.lock() = pending;
        drop(guard);
        receive
            .recv()
            .unwrap_or_else(|_| Err("counter WAL publisher interrupted".into()))
    } else {
        let projected = if lsn.is_some() || !pending.is_empty() {
            runtime
                .recover_transactional_replication()
                .map_err(|e| e.to_string())
        } else {
            Ok(())
        };
        drop(guard);
        for sender in pending {
            let _ = sender.send(projected.clone());
        }
        projected
    };
    if let (Some(lsn), Err(detail)) = (lsn, projected) {
        return Err(RedDBError::CommitUncertain { lsn, detail });
    }
    result
}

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
    // Expiry is stored relative to whole-second entity timestamps. With a
    // subsecond TTL the predecessor may already be expired at creation.
    if ttl_ms < 1000
        || limit < 2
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
    let leader = {
        let mut open = waiters.0.lock();
        if let Some(group) = open.as_mut() {
            if group.scope != scope || group.replies.len() >= limit {
                return Ok(None);
            }
            group.replies.push(send);
            false
        } else {
            *open = Some(Group {
                scope,
                replies: vec![send],
            });
            true
        }
    };
    if !leader {
        return receive
            .recv()
            .map_err(|_| RedDBError::Internal("counter publication was interrupted".into()))?
            .map_err(RedDBError::Internal);
    }
    let _key = row.lock();
    let group = waiters
        .0
        .lock()
        .take()
        .expect("unanswered waiter owns an open group");
    let ops = super::impl_kv::KvAtomicOps::new(runtime);
    if group.replies.len() == 1 {
        return ops
            .incr_locked(
                crate::catalog::CollectionModel::KV,
                collection,
                key,
                1,
                Some(ttl_ms),
            )
            .map(Some);
    }
    let result = ops.try_increment_group(collection, key, ttl_ms, group.replies.len());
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
