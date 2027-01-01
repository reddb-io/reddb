use super::*;
use reddb_rql::ast::OnConflictAction;
use std::cell::RefCell;

type BatchGroups = BTreeMap<(NodeIdentity, RangeId, OwnershipEpoch), Vec<usize>>;

struct BlockedBatch<'a> {
    coord: &'a LiveClusterCoordinator,
    keys: Vec<(String, u64)>,
}

impl Drop for BlockedBatch<'_> {
    fn drop(&mut self) {
        let mut waiting = self.coord.blocked_batches.lock();
        for key in &self.keys {
            if let Some(n) = waiting.get_mut(key) {
                *n -= 1;
                if *n == 0 {
                    waiting.remove(key);
                }
            }
        }
    }
}

async fn await_inventory(checks: impl Future<Output = bool>, stale: impl Fn() -> bool) -> bool {
    tokio::pin!(checks);
    loop {
        if let Ok(ok) = tokio::time::timeout(Duration::from_millis(25), &mut checks).await {
            return ok && !stale();
        }
        if stale() {
            return false;
        }
    }
}

pub(super) fn owner_ack_budget(managed: bool, sql_bytes: usize) -> Duration {
    if !managed && sql_bytes > 64 * 1024 {
        MIRROR_DELIVERY_TIMEOUT
    } else {
        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS)
    }
}

fn insert_reply_budget(
    deadline: Option<Instant>,
    keyed: bool,
    now: Instant,
    sql_bytes: usize,
) -> Option<Duration> {
    let rpc = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
    let Some(end) = deadline else {
        return Some(owner_ack_budget(false, sql_bytes) * 2);
    };
    let remaining = end.checked_duration_since(now).filter(|d| !d.is_zero())?;
    Some(if keyed { remaining + rpc } else { remaining })
}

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
    crate::server_ports::install_server_ports();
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
    crate::bail_if!(
        !conflict_on_shard(query, shard)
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
                .all(|e| matches!(e, Expr::Literal { .. })),
        RedDBError::invalid_op(
            "multi-range ON CONFLICT requires literal rows and DO NOTHING on the shard key"
        )
    );
    let idx = query
        .columns
        .iter()
        .position(|c| c.eq_ignore_ascii_case(shard))
        .ok_or_else(|| RedDBError::invalid_op("missing explicit shard key column"))?;
    crate::bail_if!(
        rows.iter()
            .any(|row| matches!(row.get(idx), None | Some(Value::Null))),
        RedDBError::invalid_op("multi-range ON CONFLICT requires a non-null shard key")
    );
    Ok(Some(&query.columns[idx]))
}

fn required_probes(range: &RangeOwnership, policy: CommitPolicy) -> Option<&[NodeIdentity]> {
    let mirrors = range.hot_mirror_replicas();
    let needed = RangeWriteState::required_acks(range, policy, mirrors.len());
    if needed > mirrors.len() {
        return None;
    }
    if mirrors.len() + 1 < range.placement().replication_factor() && needed == mirrors.len() {
        return Some(mirrors);
    }
    Some(&[])
}

impl LiveClusterCoordinator {
    fn block_batch(&self, coll: &CollectionId, groups: &BatchGroups) -> BlockedBatch<'_> {
        let keys: Vec<_> = groups
            .keys()
            .map(|(_, id, _)| (coll.as_str().to_owned(), id.value()))
            .collect();
        let mut waiting = self.blocked_batches.lock();
        for key in &keys {
            *waiting.entry(key.clone()).or_default() += 1;
        }
        BlockedBatch { coord: self, keys }
    }
    pub(super) fn batch_waiting(&self, range: &RangeOwnership) -> bool {
        let waiting = self.blocked_batches.lock();
        !waiting.is_empty()
            && waiting.contains_key(&(
                range.collection().as_str().to_owned(),
                range.range_id().value(),
            ))
    }
    pub(super) fn blocks_batch(&self, range: &RangeOwnership) -> bool {
        self.batch_waiting(range)
            || self.supervisor.peer_pending_write(
                &node_id_from_identity(range.owner()),
                range.collection().as_str(),
                range.range_id().value(),
                Duration::from_millis(self.config.failover_unreachable_ms),
            )
    }
    fn batch_probes(
        &self,
        catalog: &ShardOwnershipCatalog,
        coll: &CollectionId,
        groups: &BatchGroups,
        policy: CommitPolicy,
    ) -> Option<BTreeSet<NodeIdentity>> {
        let mut peers = BTreeSet::new();
        for (owner, id, epoch) in groups.keys() {
            let range = catalog.range(coll, *id)?;
            if range.owner() != owner || range.epoch() != *epoch {
                return None;
            }
            if owner == &self.local_identity {
                peers.extend(required_probes(range, policy)?.iter().cloned());
            } else {
                peers.insert(owner.clone());
            }
        }
        Some(peers)
    }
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
                    crate::err!(
                        InvalidOperation,
                        "no range covers shard key for collection {}",
                        collection.as_str()
                    )
                })?;
            groups
                .entry((range.owner().clone(), range.range_id(), range.epoch()))
                .or_default()
                .push(idx);
        }
        Ok(groups)
    }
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
        if range.owner() != &self.local_identity || range.epoch() != epoch {
            return Vec::new();
        }
        required_probes(range, policy).unwrap_or_default().to_vec()
    }
    pub(super) fn peers_reachable(
        &self,
        peers: impl IntoIterator<Item = NodeIdentity>,
        deadline: Instant,
    ) -> RedDBResult<bool> {
        self.probe_inventory(peers, deadline, || false)
    }
    fn probe_inventory(
        &self,
        peers: impl IntoIterator<Item = NodeIdentity>,
        deadline: Instant,
        stale: impl Fn() -> bool,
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
            tokio::time::timeout(
                deadline.saturating_duration_since(Instant::now()),
                await_inventory(checks, stale),
            )
            .await
            .unwrap_or(false)
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn insert_groups(
        self: &Arc<Self>,
        coll: &CollectionId,
        keys: &[Vec<u8>],
        entity_type: InsertEntityType,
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
        let mut blocked = None;
        let caller = crate::runtime::execution_context::snapshot_bundle();
        let forwarded_caller = self.capture_forwarded_identity_snapshot();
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
                let effective = policy.unwrap_or(self.config.default_commit_policy);
                let plan = |catalog: &ShardOwnershipCatalog| {
                    self.batch_probes(catalog, coll, &groups, effective)
                };
                let published = self.catalog_applied.notified();
                let peers = plan(&self.catalog.read());
                let stale = || self.catalog.try_read().is_some_and(|c| plan(&c) != peers);
                if peers.is_none()
                    || !self.probe_inventory(peers.iter().flatten().cloned(), end, stale)?
                {
                    if !matches!(effective, CommitPolicy::Local | CommitPolicy::AckN(0)) {
                        blocked.get_or_insert_with(|| self.block_batch(coll, &groups));
                    }
                    if !stale() {
                        let retry = end.min(Instant::now() + Duration::from_millis(40));
                        self.block_on_cluster(async {
                            let _ = tokio::time::timeout_at(retry.into(), published).await;
                        })?;
                    }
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
                if Instant::now() >= end {
                    continue;
                }
            }
            let (affected, retry) = self.block_on_cluster(async {
                let mut set = JoinSet::new();
                let keyed = conflict.is_some();
                for ((owner, range_id, epoch), indices) in groups {
                    let mut sql =
                        build_sub_insert_sql(coll.as_str(), entity_type, columns, rows, &indices);
                    if let Some(key) = conflict {
                        sql.push_str(" ON CONFLICT (\"");
                        sql.push_str(&key.replace('"', "\"\""));
                        sql.push_str("\") DO NOTHING");
                    }
                    let coord = Arc::clone(self);
                    let cid = coll.clone();
                    if owner == self.local_identity {
                        let key = keys[indices[0]].clone();
                        let caller = caller.clone();
                        set.spawn_blocking(move || {
                            let insert = || {
                                coord.execute_local_single_key(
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
                            };
                            let result = crate::runtime::execution_context::with_snapshot_bundle(
                                &caller, insert,
                            );
                            (indices, result.map(|r| r.affected_rows))
                        });
                    } else {
                        let mut request = ClusterForwardRequest {
                            sql,
                            hop: u32::from(hops.saturating_add(1)),
                            commit_policy: policy
                                .map(CommitPolicy::detail_label)
                                .unwrap_or_default(),
                            collection: cid.as_str().into(),
                            expected_range_id: range_id.value(),
                            expected_epoch: epoch.value(),
                            ..Default::default()
                        };
                        forwarded_caller.apply_to(&mut request);
                        set.spawn(async move {
                            let result = coord
                                .forward_insert_group(&owner, request, deadline, keyed)
                                .await;
                            (indices, result)
                        });
                    }
                }
                let mut round = InsertRound::default();
                while let Some(joined) = set.join_next().await {
                    let (indices, result) = joined.map_err(RedDBError::internal)?;
                    round.record(indices, result, keyed && deadline.is_some());
                }
                round.finish(uncertain)
            })??;
            total = total.saturating_add(affected);
            if retry.is_empty() {
                return Ok(total);
            }
            uncertain = true;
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
        keyed: bool,
    ) -> RedDBResult<u64> {
        let id = node_id_from_identity(owner);
        let peer = self
            .peer_info(&id)
            .ok_or_else(|| RedDBError::Query(FORWARD_UNCERTAIN.into()))?;
        let timeout = deadline.map_or(Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS), |end| {
            end.saturating_duration_since(Instant::now())
        });
        let sql_bytes = request.sql.len();
        let reply = self
            .supervisor
            .forward_query_with_budget(&peer.grpc_addr, request, timeout, || {
                insert_reply_budget(deadline, keyed, Instant::now(), sql_bytes)
            })
            .await
            .map_err(|_| RedDBError::Query(FORWARD_UNCERTAIN.into()))?;
        if !reply.ok {
            crate::bail_if!(
                !reply.moved_json.is_empty(),
                RedDBError::Query(FORWARD_UNCERTAIN.into())
            );
            return Err(RedDBError::Query(reply.error));
        }
        if let Some(overdue) = deadline.and_then(|end| Instant::now().checked_duration_since(end)) {
            tracing::info!(
                target: "reddb::cluster",
                owner = %id,
                after_admission_ms = overdue.as_millis() as u64,
                affected = reply.affected,
                "received original insert acknowledgement after admission closed"
            );
        }
        Ok(reply.affected)
    }
}

#[derive(Default)]
struct InsertRound {
    acknowledged: Option<u64>,
    missing_range: Option<RedDBError>,
    commit_uncertain: Option<RedDBError>,
    failure: Option<RedDBError>,
    retry: Vec<usize>,
}

impl InsertRound {
    fn record(&mut self, indices: Vec<usize>, result: RedDBResult<u64>, can_retry: bool) {
        match result {
            Ok(n) => {
                self.acknowledged = Some(self.acknowledged.unwrap_or_default().saturating_add(n));
            }
            Err(RedDBError::Query(msg)) if is_missing_forwarded_range(&msg) => {
                self.missing_range.get_or_insert(RedDBError::Query(msg));
            }
            Err(err @ RedDBError::CommitUncertain { .. }) => {
                if can_retry {
                    self.retry.extend(indices);
                }
                self.commit_uncertain.get_or_insert(err);
            }
            Err(err) if can_retry && retryable(&err) => self.retry.extend(indices),
            Err(err) => {
                self.failure.get_or_insert(err);
            }
        }
    }

    fn finish(self, prior_uncertainty: bool) -> RedDBResult<(u64, Vec<usize>)> {
        if self.missing_range.is_some() || self.failure.is_some() || self.retry.is_empty() {
            if let Some(err) = self.commit_uncertain {
                return Err(err);
            }
        }
        if let Some(missing) = self.missing_range {
            if prior_uncertainty
                || self.acknowledged.is_some()
                || self.failure.is_some()
                || !self.retry.is_empty()
            {
                return Err(RedDBError::Query(FORWARD_UNCERTAIN.into()));
            }
            return Err(missing);
        }
        if let Some(err) = self.failure {
            return Err(err);
        }
        Ok((self.acknowledged.unwrap_or_default(), self.retry))
    }
}

fn retryable(err: &RedDBError) -> bool {
    match err {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_range_only_rejects_the_whole_insert_before_execution_if_every_group_refused() {
        let missing =
            || RedDBError::Query("expected range 9 not found in collection 'bulk_3b'".into());
        let uncertain = |round: InsertRound, prior| {
            assert!(
                matches!(round.finish(prior), Err(RedDBError::Query(msg)) if msg == FORWARD_UNCERTAIN)
            );
        };
        for reversed in [false, true] {
            for can_retry in [false, true] {
                for other in [
                    Ok(1),
                    Ok(0),
                    Err(RedDBError::Query(FORWARD_UNCERTAIN.into())),
                ] {
                    let mut replies = [Err(missing()), other];
                    if reversed {
                        replies.reverse();
                    }
                    let mut round = InsertRound::default();
                    for (i, result) in replies.into_iter().enumerate() {
                        round.record(vec![i], result, can_retry);
                    }
                    uncertain(round, false);
                }
            }
        }
        for prior in [false, true] {
            let mut round = InsertRound::default();
            round.record(vec![0], Err(missing()), true);
            round.record(vec![1], Err(missing()), true);
            if prior {
                uncertain(round, true);
            } else {
                assert!(
                    matches!(round.finish(false), Err(RedDBError::Query(msg)) if is_missing_forwarded_range(&msg))
                );
            }
        }
    }

    #[test]
    fn insert_round_preserves_commit_uncertainty_and_only_retries_eligible_groups() {
        let commit = || RedDBError::CommitUncertain {
            lsn: 19,
            detail: "epoch changed".into(),
        };
        for can_retry in [true, false] {
            for reversed in [true, false] {
                let mut replies = [
                    RedDBError::Query("expected range 9 not found in collection 'bulk_3b'".into()),
                    RedDBError::Query(FORWARD_UNCERTAIN.into()),
                    commit(),
                ];
                if reversed {
                    replies.reverse();
                }
                let mut round = InsertRound::default();
                for (i, err) in replies.into_iter().enumerate() {
                    round.record(vec![i], Err(err), can_retry);
                }
                assert!(matches!(
                    round.finish(false),
                    Err(RedDBError::CommitUncertain { lsn: 19, .. })
                ));
            }
        }
        let mut round = InsertRound::default();
        round.record(vec![0], Ok(1), true);
        round.record(
            vec![1, 2],
            Err(RedDBError::Query(FORWARD_UNCERTAIN.into())),
            true,
        );
        round.record(vec![3], Ok(1), true);
        round.record(vec![4], Err(commit()), true);
        assert_eq!(round.finish(false).unwrap(), (2, vec![1, 2, 4]));
    }

    #[test]
    fn split_insert_keeps_the_model_and_selected_values() {
        let runtime = RedDBRuntime::mem();
        for sql in [
            "INSERT INTO items (id) VALUES (1),(2)",
            r#"INSERT INTO "my graph" NODE (label,node_type) VALUES ('one','pet'),('O''Neil\\n','pet')"#,
            "INSERT INTO network EDGE (label,from,to,weight) VALUES ('a',1,2,0.5),('b',2,1,1.0)",
            "INSERT INTO items KV (key,value) VALUES ('a','first'),('b','second')",
            "INSERT INTO items VECTOR (dense,content) VALUES ([1,2],'a'),([2.0,0.5],'b')",
            r#"INSERT INTO docs DOCUMENT VALUES ({"id":1}),({"id":2,"name":"dog"})"#,
        ] {
            let (statement, parsed) = classify_cluster_query_with_expr(
                &runtime,
                sql,
                &[],
                None,
                |_| "id".into(),
                |_| None,
            );
            let Some(QueryExpr::Insert(original)) = parsed else {
                panic!("{sql}");
            };
            let ClusterStatement::MultiRowInsert {
                collection,
                entity_type,
                columns,
                rows,
                ..
            } = statement
            else {
                panic!("{sql}");
            };
            let part = build_sub_insert_sql(&collection, entity_type, &columns, &rows, &[1]);
            let QueryExpr::Insert(insert) = parse_multi(&part).unwrap() else {
                panic!("{part}");
            };
            assert_eq!(insert.table, original.table);
            assert_eq!(insert.entity_type, original.entity_type);
            assert_eq!(insert.columns, original.columns);
            assert_eq!(insert.values, [original.values[1].clone()]);
        }
    }
    #[test]
    fn unmanaged_batch_keeps_the_original_reply_for_one_mirror_wait() {
        let rpc = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        for keyed in [false, true] {
            assert_eq!(
                insert_reply_budget(None, keyed, Instant::now(), 1024),
                Some(rpc + rpc)
            );
        }
    }
    #[test]
    fn attachment_ack_survives_overlapping_mirror_checkpoints() {
        let rpc = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let held = Duration::from_millis(11_487);
        assert_eq!(owner_ack_budget(false, 64 * 1024), rpc);
        assert_eq!(owner_ack_budget(true, 250_000), rpc);
        for bytes in [64 * 1024 + 1, 100_000, 128 * 1024, 250_000] {
            let ack = owner_ack_budget(false, bytes);
            assert!(ack > held);
            assert_eq!(ack, MIRROR_DELIVERY_TIMEOUT);
            for keyed in [false, true] {
                let reply = insert_reply_budget(None, keyed, Instant::now(), bytes).unwrap();
                assert!(reply >= Duration::from_millis(20_684) + ack);
            }
        }
    }
    #[test]
    fn keyed_batch_reserves_a_mirror_wait_without_reopening_admission() {
        let end = Instant::now();
        let before = end - Duration::from_millis(1);
        let rpc = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let budget = insert_reply_budget(Some(end), true, before, 250_000).unwrap();
        assert_eq!(budget, rpc + Duration::from_millis(1));
        assert_eq!(
            insert_reply_budget(Some(end), false, before, 250_000),
            Some(Duration::from_millis(1))
        );
        assert!(insert_reply_budget(Some(end), false, end, 250_000).is_none());
        assert!(insert_reply_budget(Some(end), true, end, 250_000).is_none());
        assert!(insert_reply_budget(Some(end), true, end + rpc, 250_000).is_none());
    }
    #[tokio::test]
    async fn blocked_batches_prioritize_their_ranges_only_while_waiting() {
        let (peer, lower, upper) = super::super::tests::two_mirrored_ranges(RedDBRuntime::mem());
        let groups = BatchGroups::from([(
            (upper.owner().clone(), upper.range_id(), upper.epoch()),
            vec![0],
        )]);
        let advertised = || {
            peer.local_range_watermarks_proto()
                .into_iter()
                .filter(|wm| wm.pending_write)
                .map(|wm| wm.range_id)
                .collect::<Vec<_>>()
        };
        let first = peer.block_batch(upper.collection(), &groups);
        let second = peer.block_batch(upper.collection(), &groups);
        drop(first);
        assert_eq!(advertised(), [1]);
        let order = Mutex::new(Vec::new());
        peer.repair_slots
            .run(
                vec![lower, upper],
                false,
                |range| peer.blocks_batch(range),
                |range| {
                    order.lock().push(range.range_id().value());
                    std::future::ready(())
                },
            )
            .await;
        assert_eq!(*order.lock(), [1, 0]);
        drop(second);
        assert!(advertised().is_empty());
        assert!(peer.blocked_batches.lock().is_empty());
    }
    #[tokio::test]
    async fn batch_checks_the_last_required_mirror_before_dispatch_and_notices_repair() {
        let (peer, lower, upper) = super::super::tests::two_mirrored_ranges(RedDBRuntime::mem());
        let other = node_identity_for_id("node-2");
        let last = node_identity_for_id("node-3");
        let healthy = lower.transfer_to(peer.local_identity.clone(), [other.clone(), last.clone()]);
        let degraded = upper.transfer_to(peer.local_identity.clone(), [last.clone()]);
        let apply = |range: &RangeOwnership| {
            peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(range),
            });
        };
        apply(&healthy);
        apply(&degraded);
        let key = |r: &RangeOwnership| (r.owner().clone(), r.range_id(), r.epoch());
        let groups = BatchGroups::from([(key(&healthy), vec![0]), (key(&degraded), vec![1])]);
        let plan =
            |policy| peer.batch_probes(&peer.catalog.read(), lower.collection(), &groups, policy);
        let required = plan(CommitPolicy::Quorum);
        assert_eq!(required, Some(BTreeSet::from([last.clone()])));
        assert_eq!(plan(CommitPolicy::Local), Some(BTreeSet::new()));
        assert_eq!(plan(CommitPolicy::AckN(2)), None);
        assert_eq!(plan(CommitPolicy::RemoteWal), required);
        let restored = degraded.update_replicas([last, other]);
        apply(&restored);
        assert_eq!(restored.epoch(), degraded.epoch());
        assert_eq!(plan(CommitPolicy::Quorum), Some(BTreeSet::new()));
        let probe = await_inventory(std::future::pending(), || {
            plan(CommitPolicy::Quorum) != required
        });
        assert!(!tokio::time::timeout(Duration::from_secs(1), probe)
            .await
            .expect(""));
        apply(&restored.update_replicas([]));
        assert_eq!(plan(CommitPolicy::Quorum), None);
        assert_eq!(plan(CommitPolicy::Local), Some(BTreeSet::new()));
    }
    #[tokio::test]
    async fn committed_catalog_wakes_blocked_batches_even_before_their_first_poll() {
        let (peer, lower, _) = super::super::tests::two_mirrored_ranges(RedDBRuntime::mem());
        let promoted = lower.transfer_to(peer.local_identity.clone(), [lower.owner().clone()]);
        let entry = reddb_file::DurableControlPlaneEntry {
            index: 1,
            term: 1,
            kind: DurableControlPlaneKind::OwnershipTransition,
            payload: serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&promoted),
            })
            .unwrap(),
        };
        let first = peer.catalog_applied.notified();
        let second = peer.catalog_applied.notified();
        peer.apply_committed_entries(1, std::slice::from_ref(&entry));
        for waiter in [first, second] {
            tokio::select! {
                biased;
                _ = waiter => {}
                _ = std::future::ready(()) => panic!(),
            }
        }
        let replay = peer.catalog_applied.notified();
        peer.apply_committed_entries(1, &[entry]);
        tokio::select! {
            biased;
            _ = replay => panic!(),
            _ = std::future::ready(()) => {}
        }
    }
    #[tokio::test]
    async fn obsolete_owner_probe_cannot_admit_a_batch_or_consume_the_write_budget() {
        let (peer, lower, _) = super::super::tests::two_mirrored_ranges(RedDBRuntime::mem());
        let coll = CollectionId::new("kv").unwrap();
        let groups = BatchGroups::from([(
            (lower.owner().clone(), lower.range_id(), lower.epoch()),
            vec![0],
        )]);
        let plan = || peer.batch_probes(&peer.catalog.read(), &coll, &groups, CommitPolicy::Quorum);
        let initial = plan();
        let stale = || plan() != initial;
        assert!(await_inventory(std::future::ready(true), stale).await);
        assert!(!await_inventory(std::future::ready(false), stale).await);
        let promoted = lower.transfer_to(peer.local_identity.clone(), [lower.owner().clone()]);
        peer.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&promoted),
        });
        assert!(!await_inventory(std::future::ready(true), stale).await);
        let probe = await_inventory(std::future::pending(), stale);
        assert!(!tokio::time::timeout(Duration::from_secs(1), probe)
            .await
            .expect(""));
    }
}
