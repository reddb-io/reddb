//! Multi-range SQL inserts. A successful sub-batch is never sent twice.
use super::*;
use reddb_rql::ast::{InsertEntityType, OnConflictAction};
use std::cell::RefCell;

type BatchGroups = BTreeMap<(NodeIdentity, RangeId, OwnershipEpoch), Vec<usize>>;

// An earlier attempt may have committed locally but failed its mirror wait.
// DO NOTHING emits no CDC for a conflict. Remember exactly which rows the
// mutation engine skipped, then require a new mirror ACK for their row images.
// The guard lives entirely inside one synchronous owner write under its lock.
#[derive(Default)]
pub(super) struct BatchChanges {
    pub(super) inserted: Vec<u64>,
    pub(super) skipped: BTreeSet<u64>,
}

struct Capture {
    table: String,
    shard: String,
    rows: Option<BatchChanges>,
}

thread_local! {
    static CAPTURE: RefCell<Option<Capture>> = const { RefCell::new(None) };
}

pub(crate) fn record_skipped_row(query: &InsertQuery, id: EntityId) {
    CAPTURE.with_borrow_mut(|slot| {
        if let Some(capture) = slot {
            if query.table == capture.table && conflict_on_shard(query, &capture.shard) {
                capture
                    .rows
                    .get_or_insert_default()
                    .skipped
                    .insert(id.raw());
            }
        }
    });
}

pub(crate) fn capture_insert_ids(query: &InsertQuery) -> bool {
    CAPTURE.with_borrow(|slot| {
        slot.as_ref()
            .is_some_and(|c| query.table == c.table && conflict_on_shard(query, &c.shard))
    })
}

pub(crate) fn record_insert_ids(ids: impl Iterator<Item = EntityId>) {
    CAPTURE.with_borrow_mut(|slot| {
        if let Some(capture) = slot {
            capture
                .rows
                .get_or_insert_default()
                .inserted
                .extend(ids.map(|id| id.raw()));
        }
    });
}

pub(super) fn capture_insert<T>(
    table: &str,
    shard: &str,
    write: impl FnOnce() -> RedDBResult<T>,
) -> RedDBResult<(T, Option<BatchChanges>)> {
    struct Restore(Option<Capture>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CAPTURE.set(self.0.take());
        }
    }
    let _restore = Restore(CAPTURE.replace(Some(Capture {
        table: table.into(),
        shard: shard.into(),
        rows: None,
    })));
    let value = write()?;
    let rows = CAPTURE.take().and_then(|capture| capture.rows);
    Ok((value, rows))
}

fn conflict_on_shard(query: &InsertQuery, shard: &str) -> bool {
    query.on_conflict.as_ref().is_some_and(|clause| {
        matches!(clause.action, OnConflictAction::DoNothing)
            && matches!(clause.target.as_deref(), Some([column]) if column.eq_ignore_ascii_case(shard))
    })
}

pub(super) fn retry_key<'a>(
    expr: Option<&'a QueryExpr>,
    shard: &str,
    rows: &[Vec<Value>],
) -> RedDBResult<Option<&'a str>> {
    let Some(QueryExpr::Insert(query)) = expr else {
        return Ok(None);
    };
    if query.on_conflict.is_none() {
        return Ok(None);
    }
    if !conflict_on_shard(query, shard)
        || !matches!(query.entity_type, InsertEntityType::Row)
        || query.returning.is_some()
        || query.source.is_some()
        || query.ttl_ms.is_some()
        || query.expires_at_ms.is_some()
        || !query.with_metadata.is_empty()
        || query.auto_embed.is_some()
        || query.suppress_events
        || !query
            .value_exprs
            .iter()
            .flatten()
            .all(|e| matches!(e, Expr::Literal { .. }))
    {
        return Err(RedDBError::InvalidOperation(
            "multi-range ON CONFLICT requires literal rows and DO NOTHING on the shard key".into(),
        ));
    }
    let idx = query
        .columns
        .iter()
        .position(|c| c.eq_ignore_ascii_case(shard))
        .ok_or_else(|| RedDBError::InvalidOperation("missing explicit shard key column".into()))?;
    // UNIQUE permits multiple NULLs. Such rows cannot be replayed safely.
    if rows
        .iter()
        .any(|row| matches!(row.get(idx), None | Some(Value::Null)))
    {
        return Err(RedDBError::InvalidOperation(
            "multi-range ON CONFLICT requires a non-null shard key".into(),
        ));
    }
    Ok(Some(&query.columns[idx]))
}

impl LiveClusterCoordinator {
    pub(super) fn group_insert(
        &self,
        collection: &CollectionId,
        keys: &[Vec<u8>],
        pending: impl IntoIterator<Item = usize>,
    ) -> RedDBResult<BatchGroups> {
        let mut groups = BatchGroups::new();
        let catalog = self.catalog.read();
        for idx in pending {
            let range = catalog
                .route_shard_key(collection, &keys[idx])
                .ok_or_else(|| {
                    RedDBError::InvalidOperation(format!(
                        "no range covers shard key for collection {}",
                        collection.as_str()
                    ))
                })?;
            groups
                .entry((range.owner().clone(), range.range_id(), range.epoch()))
                .or_default()
                .push(idx);
        }
        Ok(groups)
    }

    // Only the owner can test its path to the required mirrors. An ingress
    // may be unable to contact a mirror even when the owner can still commit.
    pub(super) fn degraded_write_peers(
        &self,
        coll: &CollectionId,
        id: RangeId,
        epoch: OwnershipEpoch,
        policy: CommitPolicy,
    ) -> Vec<NodeIdentity> {
        let catalog = self.catalog.read();
        let Some(range) = catalog.range(coll, id) else {
            return Vec::new();
        };
        let mirrors = range.hot_mirror_replicas();
        if range.owner() != &self.local_identity
            || range.epoch() != epoch
            || mirrors.len() + 1 >= range.placement().replication_factor()
            || RangeWriteState::required_acks(range, policy, mirrors.len()) != mirrors.len()
        {
            return Vec::new();
        }
        mirrors.to_vec()
    }

    pub(super) fn peers_reachable(
        &self,
        peers: impl IntoIterator<Item = NodeIdentity>,
        deadline: Instant,
    ) -> RedDBResult<bool> {
        self.block_on_cluster(async {
            let mut set = JoinSet::new();
            for id in peers {
                if id == self.local_identity {
                    continue;
                }
                let Some(peer) = self.peer_info(&node_id_from_identity(&id)) else {
                    return false;
                };
                let supervisor = Arc::clone(&self.supervisor);
                set.spawn(async move {
                    supervisor
                        .matches_inventory(&peer.to_supervisor_peer())
                        .await
                });
            }
            let checks = async {
                while let Some(reply) = set.join_next().await {
                    if !matches!(reply, Ok(true)) {
                        return false;
                    }
                }
                true
            };
            tokio::time::timeout(deadline.saturating_duration_since(Instant::now()), checks)
                .await
                .unwrap_or(false)
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn insert_groups(
        self: &Arc<Self>,
        coll: &CollectionId,
        keys: &[Vec<u8>],
        columns: &[String],
        rows: &[Vec<Value>],
        mut groups: BatchGroups,
        conflict: Option<&str>,
        policy: Option<CommitPolicy>,
        hops: u8,
        deadline: Option<Instant>,
    ) -> RedDBResult<u64> {
        let mut total = 0u64;
        let mut uncertain = false;
        loop {
            if let Some(end) = deadline {
                if Instant::now() >= end {
                    let reason = if uncertain {
                        FORWARD_UNCERTAIN
                    } else {
                        OWNER_UNAVAILABLE
                    };
                    return Err(RedDBError::Query(reason.into()));
                }
                // Keep a known outage from splitting a first attempt. A retry
                // only probes the owners of the remaining fragments.
                let owners: BTreeSet<_> =
                    groups.keys().map(|(owner, _, _)| owner.clone()).collect();
                if !self.peers_reachable(owners, end)? {
                    std::thread::sleep(Duration::from_millis(40));
                    self.sync_from_supervisor_log();
                    self.wait_for_admission(deadline).map_err(|err| {
                        if uncertain {
                            RedDBError::Query(FORWARD_UNCERTAIN.into())
                        } else {
                            err
                        }
                    })?;
                    let mut pending: Vec<_> = groups.into_values().flatten().collect();
                    pending.sort_unstable();
                    groups = self.group_insert(coll, keys, pending)?;
                    continue;
                }
            }
            let mut retry = Vec::new();
            self.block_on_cluster(async {
                let mut set = JoinSet::new();
                for ((owner, range_id, epoch), indices) in groups {
                    let mut sql = build_sub_insert_sql(coll.as_str(), columns, rows, &indices);
                    if let Some(key) = conflict {
                        sql.push_str(" ON CONFLICT (\"");
                        sql.push_str(&key.replace('"', "\"\""));
                        sql.push_str("\") DO NOTHING");
                    }
                    let coord = Arc::clone(self);
                    let cid = coll.clone();
                    if owner == self.local_identity {
                        let key = keys[indices[0]].clone();
                        set.spawn_blocking(move || {
                            let result = coord
                                .execute_local_single_key(
                                    &cid,
                                    &key,
                                    range_id,
                                    epoch,
                                    &sql,
                                    &[],
                                    None,
                                    true,
                                    policy,
                                )
                                .map(|r| r.affected_rows);
                            (indices, result)
                        });
                    } else {
                        set.spawn(async move {
                            let result = coord
                                .forward_insert_group(
                                    &owner,
                                    ClusterForwardRequest {
                                        sql,
                                        hop: u32::from(hops.saturating_add(1)),
                                        commit_policy: policy
                                            .map(CommitPolicy::detail_label)
                                            .unwrap_or_default(),
                                        collection: cid.as_str().into(),
                                        expected_range_id: range_id.value(),
                                        expected_epoch: epoch.value(),
                                        ..Default::default()
                                    },
                                    deadline,
                                )
                                .await;
                            (indices, result)
                        });
                    }
                }
                let mut failure = None;
                while let Some(joined) = set.join_next().await {
                    let (indices, result) =
                        joined.map_err(|e| RedDBError::Internal(e.to_string()))?;
                    match result {
                        Ok(n) => total = total.saturating_add(n),
                        Err(err) if conflict.is_some() && deadline.is_some() && retryable(&err) => {
                            uncertain = true;
                            retry.extend(indices);
                        }
                        Err(err) => {
                            failure.get_or_insert(err);
                        }
                    }
                }
                failure.map_or(Ok(()), Err)
            })??;
            if retry.is_empty() {
                return Ok(total);
            }
            std::thread::sleep(Duration::from_millis(40));
            self.sync_from_supervisor_log();
            self.wait_for_admission(deadline)
                .map_err(|_| RedDBError::Query(FORWARD_UNCERTAIN.into()))?;
            groups = self.group_insert(coll, keys, retry)?;
        }
    }

    async fn forward_insert_group(
        &self,
        owner: &NodeIdentity,
        request: ClusterForwardRequest,
        deadline: Option<Instant>,
    ) -> RedDBResult<u64> {
        let id = node_id_from_identity(owner);
        let peer = self
            .peer_info(&id)
            .ok_or_else(|| RedDBError::Query(FORWARD_UNCERTAIN.into()))?;
        let timeout = deadline.map_or(Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS), |end| {
            end.saturating_duration_since(Instant::now())
        });
        let reply = self
            .supervisor
            .send_forward_query_rpc(&peer.grpc_addr, request, timeout)
            .await
            .map_err(|_| RedDBError::Query(FORWARD_UNCERTAIN.into()))?;
        if !reply.ok {
            if !reply.moved_json.is_empty() {
                return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
            }
            return Err(RedDBError::Query(reply.error));
        }
        Ok(reply.affected)
    }
}

fn retryable(err: &RedDBError) -> bool {
    match err {
        RedDBError::CommitUncertain { .. } => true,
        RedDBError::ReadOnly(msg) | RedDBError::Query(msg) => {
            matches!(
                msg.as_str(),
                FORWARD_UNCERTAIN
                    | OWNER_UNAVAILABLE
                    | MIRROR_QUORUM_UNAVAILABLE
                    | CLUSTER_NOT_READY
            ) || msg.contains("cluster owner lease expired")
                || is_transient_epoch_transition_error(err)
        }
        _ => is_transient_epoch_transition_error(err),
    }
}
