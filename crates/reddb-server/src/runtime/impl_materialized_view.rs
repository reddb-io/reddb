use super::continuous_materialized_view::MaterializedViewOwner;
use super::execution_context::{
    anonymous_request_active, caller_account, capture_current_snapshot, current_auth_identity,
    with_snapshot_bundle, ScopeOverrideGuard, SnapshotBundle, UncachedResults,
};
use super::within_clause::{FieldOverride, ScopeOverride};
use super::*;
use crate::catalog::CollectionModel;
use crate::replication::CommitPolicy;
use crate::runtime::retention_sweeper::SweeperState;
use crate::startup::StartupMode;
use crate::storage::cache::result::{MaterializedViewDef, MaterializedViewMetadata, RefreshPolicy};
use crate::storage::unified::UnifiedStore;
use crate::storage::{EntityId, EntityKind, SegmentManager, UnifiedEntity};
use reddb_rql::ast::CreateViewQuery;
use std::collections::{BTreeMap, HashSet};

#[derive(Default)]
pub(super) enum ViewScheduler {
    #[default]
    Disabled,
    Idle,
    Running(std::thread::JoinHandle<()>),
}

impl RedDBRuntime {
    pub(crate) fn enable_view_scheduler(&self, mode: StartupMode) {
        let tasks = self.background_tasks.as_ref().expect("foreground runtime");
        if tasks.is_stopped() {
            return;
        }
        let scheduler = Arc::clone(&self.inner.view_scheduler);
        {
            let mut state = scheduler.lock();
            if !matches!(*state, ViewScheduler::Disabled) {
                return;
            }
            *state = ViewScheduler::Idle;
        }
        tasks.register_shutdown_hook(move || {
            let state = std::mem::take(&mut *scheduler.lock());
            if let ViewScheduler::Running(worker) = state {
                worker.thread().unpark();
                if worker.join().is_err() {
                    tracing::warn!("materialized view scheduler panicked during shutdown");
                }
            }
        });
        self.start_view_scheduler(matches!(mode, StartupMode::Eager));
    }
    pub(super) fn register_materialized_view(&self, definition: MaterializedViewDef) {
        let scheduled = matches!(definition.refresh, RefreshPolicy::Periodic(_));
        self.inner.materialized_views.write().register(definition);
        if scheduled {
            self.start_view_scheduler(false);
        }
    }
    fn start_view_scheduler(&self, eager: bool) {
        let mut state = self.inner.view_scheduler.lock();
        match &*state {
            ViewScheduler::Disabled => return,
            ViewScheduler::Running(worker) => return worker.thread().unpark(),
            ViewScheduler::Idle => {}
        }
        let mut scheduled = self.inner.materialized_views.read().has_periodic_views();
        if !eager && !scheduled {
            return;
        }
        let scheduler = Arc::clone(&self.inner.view_scheduler);
        let weak = WeakRuntime(Arc::downgrade(&self.inner));
        let worker = std::thread::Builder::new()
            .name("reddb-mv-scheduler".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || loop {
                if scheduled {
                    std::thread::park_timeout(std::time::Duration::from_millis(50));
                } else {
                    std::thread::park();
                }
                let Some(runtime) = weak.upgrade() else {
                    return;
                };
                {
                    let mut state = scheduler.lock();
                    if matches!(*state, ViewScheduler::Disabled) {
                        return;
                    }
                    scheduled = runtime.inner.materialized_views.read().has_periodic_views();
                    if !scheduled {
                        if eager {
                            continue;
                        }
                        drop(runtime);
                        *state = ViewScheduler::Idle;
                        return;
                    }
                }
                runtime.refresh_due_materialized_views();
            });
        match worker {
            Ok(worker) => *state = ViewScheduler::Running(worker),
            Err(error) => tracing::warn!(%error, "could not start materialized view scheduler"),
        }
    }
    pub fn materialized_view_metadata(&self) -> Vec<MaterializedViewMetadata> {
        let store = self.inner.db.snapshot().store();
        let mut entries = self.inner.materialized_views.read().metadata();
        for entry in &mut entries {
            if let Some(manager) = store.get_collection(&entry.name) {
                entry.current_row_count = manager.count() as u64;
            }
        }
        entries
    }
    pub(crate) fn retention_sweeper_snapshot(&self) -> Vec<(String, SweeperState)> {
        self.inner.retention_sweeper.read().snapshot()
    }
    pub fn sweep_retention_tick(&self, batch_size: usize) {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.sweep_retention_tick_at(batch_size, now_ms);
    }
    fn owns_collection_range_for_sweep(&self, collection: &str) -> bool {
        self.cluster_port()
            .as_ref()
            .is_none_or(|c| c.local_node_owns_collection_range(collection, None))
    }
    fn cluster_placed_shard_column(
        &self,
        collection: &str,
    ) -> Option<(Arc<dyn super::ports::ClusterPort>, String)> {
        let coord = self.cluster_port()?;
        let shard_col = coord.placed_shard_column(collection)?;
        Some((coord, shard_col))
    }
    fn collect_owned_expired_ttl_candidates(
        &self,
        store: &UnifiedStore,
        collection: &str,
        manager: &SegmentManager,
        now_ms: u64,
        limit: usize,
    ) -> (Vec<EntityId>, bool) {
        let Some(coord) = self.cluster_port() else {
            let mut candidates = manager.expired_metadata_ids(now_ms, limit.saturating_add(1));
            let has_more = candidates.len() > limit;
            candidates.truncate(limit);
            return (candidates, has_more);
        };
        if !coord.local_node_owns_collection_range(collection, None) {
            return (Vec::new(), false);
        }
        let page_size = limit.clamp(64, 512);
        let mut cursor = None;
        let mut owned = Vec::with_capacity(limit.min(page_size));
        loop {
            let page = manager.expired_metadata_entries_after(now_ms, cursor, page_size);
            if page.is_empty() {
                return (owned, false);
            }
            cursor = page.last().copied();
            let exhausted = page.len() < page_size;
            let mut page_ids: Vec<EntityId> = page.into_iter().map(|(_, id)| id).collect();
            self.retain_owned_sweep_candidates(store, collection, &mut page_ids);
            for id in page_ids {
                if owned.len() < limit {
                    owned.push(id);
                } else {
                    return (owned, true);
                }
            }
            if exhausted {
                return (owned, false);
            }
        }
    }
    fn execute_replicated_retention_deletes(
        &self,
        store: &UnifiedStore,
        collection: &str,
        candidates: Vec<EntityId>,
        explicit_retention: bool,
        ts_column: &str,
        cutoff: i64,
        now_ms: u64,
    ) -> RedDBResult<u64> {
        let table = quote_maintenance_identifier(collection);
        let run_local = |ids: Vec<EntityId>| -> RedDBResult<u64> {
            let res = if explicit_retention {
                super::retention_sweeper::with_explicit_retention_delete_candidates(
                    ids,
                    collection,
                    now_ms,
                    || self.execute_query(&format!("DELETE FROM {table} WHERE rid IS NOT NULL")),
                )?
            } else {
                let stmt = format!("DELETE FROM {table} WHERE {ts_column} < {cutoff}");
                super::retention_sweeper::with_delete_candidates(
                    ids,
                    collection,
                    ts_column,
                    || self.execute_query(&stmt),
                )?
            };
            Ok(res.affected_rows)
        };
        let Some((coord, shard_col)) = self.cluster_placed_shard_column(collection) else {
            return run_local(candidates);
        };
        let (grouped, fallback) =
            partition_sweep_candidates_by_shard_value(store, collection, &shard_col, candidates);
        let shard_col_q = quote_maintenance_identifier(&shard_col);
        let mut total_deleted = 0u64;
        for (_, (shard_val, group_ids)) in grouped {
            let stmt = if explicit_retention {
                format!("DELETE FROM {table} WHERE {shard_col_q} = $1 AND rid IS NOT NULL")
            } else {
                format!("DELETE FROM {table} WHERE {shard_col_q} = $1 AND {ts_column} < {cutoff}")
            };
            let step = if explicit_retention {
                super::retention_sweeper::with_explicit_retention_delete_candidates(
                    group_ids,
                    collection,
                    now_ms,
                    || {
                        coord.intercept_query(
                            &stmt,
                            std::slice::from_ref(&shard_val),
                            Some(CommitPolicy::Local),
                            0,
                            true,
                        )
                    },
                )
            } else {
                super::retention_sweeper::with_delete_candidates(
                    group_ids,
                    collection,
                    ts_column,
                    || {
                        coord.intercept_query(
                            &stmt,
                            std::slice::from_ref(&shard_val),
                            Some(CommitPolicy::Local),
                            0,
                            true,
                        )
                    },
                )
            };
            match step {
                Ok(Some(res)) => total_deleted = total_deleted.saturating_add(res.affected_rows),
                Ok(None) | Err(RedDBError::MovedRedirect(_)) => {}
                Err(err) => return Err(err),
            }
        }
        if !fallback.is_empty() {
            total_deleted = total_deleted.saturating_add(run_local(fallback)?);
        }
        Ok(total_deleted)
    }
    fn execute_replicated_ttl_deletes(
        &self,
        store: &UnifiedStore,
        collection: &str,
        candidates: Vec<EntityId>,
        cascade_ids: std::collections::HashSet<EntityId>,
        now_ms: u64,
    ) -> RedDBResult<u64> {
        let table = quote_maintenance_identifier(collection);
        let run_local = |ids: Vec<EntityId>,
                         cascades: std::collections::HashSet<EntityId>|
         -> RedDBResult<u64> {
            let statement = format!("DELETE FROM {table} WHERE rid >= 0");
            let res = super::retention_sweeper::with_ttl_delete_candidates_and_cascades(
                ids,
                cascades,
                collection,
                now_ms,
                || self.execute_query(&statement),
            )?;
            Ok(res.affected_rows)
        };
        let Some((coord, shard_col)) = self.cluster_placed_shard_column(collection) else {
            return run_local(candidates, cascade_ids);
        };
        let (grouped, fallback) =
            partition_sweep_candidates_by_shard_value(store, collection, &shard_col, candidates);
        let shard_col_q = quote_maintenance_identifier(&shard_col);
        let stmt = format!("DELETE FROM {table} WHERE {shard_col_q} = $1");
        let mut total_deleted = 0u64;
        for (_, (shard_val, group_ids)) in grouped {
            let group_cascades = if cascade_ids.is_empty() {
                HashSet::new()
            } else {
                group_ids
                    .iter()
                    .copied()
                    .filter(|id| cascade_ids.contains(id))
                    .collect()
            };
            let step = super::retention_sweeper::with_ttl_delete_candidates_and_cascades(
                group_ids,
                group_cascades,
                collection,
                now_ms,
                || {
                    coord.intercept_query(
                        &stmt,
                        std::slice::from_ref(&shard_val),
                        Some(CommitPolicy::Local),
                        0,
                        true,
                    )
                },
            );
            match step {
                Ok(Some(res)) => total_deleted = total_deleted.saturating_add(res.affected_rows),
                Ok(None) | Err(RedDBError::MovedRedirect(_)) => {}
                Err(err) => return Err(err),
            }
        }
        if !fallback.is_empty() {
            let fallback_cascades = if cascade_ids.is_empty() {
                HashSet::new()
            } else {
                fallback
                    .iter()
                    .copied()
                    .filter(|id| cascade_ids.contains(id))
                    .collect()
            };
            total_deleted = total_deleted.saturating_add(run_local(fallback, fallback_cascades)?);
        }
        Ok(total_deleted)
    }
    fn retain_owned_sweep_candidates(
        &self,
        store: &UnifiedStore,
        collection: &str,
        candidates: &mut Vec<EntityId>,
    ) {
        if let Some(coord) = self.cluster_port() {
            candidates.retain(|id| {
                store
                    .try_get(collection, *id, usize::MAX)
                    .ok()
                    .flatten()
                    .is_some_and(|entity| coord.local_node_owns_entity(collection, &entity))
            });
        }
    }
    pub(crate) fn sweep_retention_tick_at(&self, batch_size: usize, now_ms: u64) {
        if batch_size == 0 || self.inner.db.snapshot().is_replica_role() {
            return;
        }
        let db = self.inner.db.snapshot();
        let store = db.store();
        let mut collections = store.list_collections();
        collections.sort();
        if let Some(next) = self.inner.retention_sweeper.read().next_collection() {
            if let Some(start) = collections.iter().position(|name| name == next) {
                collections.rotate_left(start);
            }
        }
        let mut remaining = batch_size;
        for (index, name) in collections.iter().enumerate() {
            let Some(contract) = db.collection_contract(name) else {
                continue;
            };
            if contract.is_ledger() {
                continue;
            }
            let Some(retention_ms) = contract.retention_duration_ms else {
                if contract.declared_model == CollectionModel::Stream
                    && self.owns_collection_range_for_sweep(name)
                {
                    let cfg = contract.effective_stream_config();
                    self.sweep_stream_policies(name, &cfg);
                }
                if db.hypertables().get(name).is_some()
                    && self.owns_collection_range_for_sweep(name)
                {
                    let now_ns = now_ms.saturating_mul(1_000_000);
                    let dropped = db.hypertables().sweep_expired(name, now_ns).len() as u64;
                    if dropped > 0 {
                        self.inner
                            .retention_sweeper
                            .write()
                            .record_segments_retired(name, dropped, now_ms);
                    }
                }
                continue;
            };
            if contract.declared_model == CollectionModel::Stream
                && self.owns_collection_range_for_sweep(name)
            {
                let cfg = contract.effective_stream_config();
                self.sweep_stream_policies(name, &cfg);
            }
            let Some(ts_column) =
                crate::runtime::retention_filter::resolve_timestamp_column(&contract)
            else {
                continue;
            };
            if store.get_collection(name).is_none() {
                continue;
            }
            let cutoff = super::retention_sweeper::cutoff_ms(now_ms, retention_ms);
            if db.hypertables().get(name).is_some() && self.owns_collection_range_for_sweep(name) {
                let cutoff_ns = u64::try_from(cutoff.max(0))
                    .unwrap_or(0)
                    .saturating_mul(1_000_000);
                let dropped = db.hypertables().drop_chunks_before(name, cutoff_ns).len() as u64;
                if dropped > 0 {
                    self.inner
                        .retention_sweeper
                        .write()
                        .record_segments_retired(name, dropped, now_ms);
                }
            }
            if remaining == 0 {
                continue;
            }
            if !self.owns_collection_range_for_sweep(name) {
                continue;
            }
            let allowance = store.maintenance_allowance(name);
            if allowance == 0 {
                continue;
            }
            let ledger_expired = |entity: &UnifiedEntity| {
                super::control_events_retention::is_expired(entity, cutoff)
            };
            let stream_expired = |entity: &UnifiedEntity| {
                super::retention_filter::explicit_policy_expired(&contract, entity, now_ms)
            };
            let ordered: Option<&dyn Fn(&UnifiedEntity) -> bool> = if (name
                == super::control_events::CONTROL_EVENTS_COLLECTION
                || contract.declared_model == CollectionModel::Stream)
                && ts_column == "created_at"
            {
                Some(&ledger_expired)
            } else if contract.declared_model == CollectionModel::Stream
                && contract.retention_column.is_some()
            {
                Some(&stream_expired)
            } else {
                None
            };
            let candidates = self.inner.retention_sweeper.write().scan_tick(
                &store,
                name,
                remaining.min(allowance),
                ordered,
            );
            let (mut candidates, scanned, all_expired) = match candidates {
                Ok(result) => result,
                Err(_) => {
                    self.inner
                        .retention_sweeper
                        .write()
                        .record_tick(name, 0, 1, now_ms);
                    remaining = 0;
                    self.inner
                        .retention_sweeper
                        .write()
                        .resume_at(collections[(index + 1) % collections.len()].clone());
                    continue;
                }
            };
            self.retain_owned_sweep_candidates(&store, name, &mut candidates);
            remaining -= scanned;
            if remaining == 0 && !collections.is_empty() {
                self.inner
                    .retention_sweeper
                    .write()
                    .resume_at(collections[(index + 1) % collections.len()].clone());
            }
            if candidates.is_empty() {
                self.inner
                    .retention_sweeper
                    .write()
                    .record_tick(name, 0, 1, now_ms);
                continue;
            }
            let submitted = candidates.len();
            let first = candidates.first().copied();
            let mutations_before = store.mutations_since_checkpoint(name);
            let result = self.execute_replicated_retention_deletes(
                &store,
                name,
                candidates,
                contract.retention_column.is_some(),
                &ts_column,
                cutoff,
                now_ms,
            );
            let unremoved = match &result {
                Ok(0) if all_expired => Some(None),
                Ok(_) => None,
                Err(err) => Some(Some(err.to_string())),
            };
            if let Some(error) = unremoved {
                if self.inner.retention_sweeper.write().report_unremoved(name) {
                    let sample = first.map(|id| {
                        super::retention_sweeper::describe_unremoved(
                            &store, name, &ts_column, id, now_ms,
                        )
                    });
                    tracing::warn!(
                        target: "reddb::retention",
                        collection = %name,
                        candidates = submitted,
                        error = error.as_deref().unwrap_or("none"),
                        first_candidate = sample.as_deref().unwrap_or("none"),
                        "retention removed none of the rows it submitted"
                    );
                }
            }
            let (deleted, pending) = match result {
                Ok(affected_rows) => (affected_rows, u64::from(scanned > 0)),
                Err(_) => (0, 1),
            };
            store.charge_maintenance(
                name,
                usize::try_from(deleted).unwrap_or(usize::MAX),
                mutations_before,
            );
            let activity = self.inner.retention_sweeper.write().note_activity(
                name,
                scanned,
                submitted,
                deleted,
                all_expired,
            );
            if let Some(activity) = activity {
                tracing::info!(
                    target: "reddb::retention",
                    collection = %name,
                    ticks = activity.ticks,
                    positions = activity.positions,
                    candidates = activity.candidates,
                    removed = activity.removed,
                    ordered_ticks = activity.ordered_ticks,
                    "retention sweep activity"
                );
            }
            self.inner
                .retention_sweeper
                .write()
                .record_tick(name, deleted, pending, now_ms);
        }
    }
    pub fn sweep_individual_ttl_tick(&self, batch_size: usize) -> u64 {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
            .unwrap_or(0);
        self.sweep_individual_ttl_tick_at(batch_size, now_ms)
    }
    pub(crate) fn sweep_individual_ttl_tick_at(&self, batch_size: usize, now_ms: u64) -> u64 {
        if batch_size == 0 || self.inner.db.snapshot().is_replica_role() {
            return 0;
        }
        if self
            .check_write(crate::runtime::write_gate::WriteKind::Maintenance)
            .is_err()
        {
            return 0;
        }
        let db = self.inner.db.snapshot();
        let store = db.store();
        let batch_size = if store.config().resident_memory_bytes_max.is_some() {
            batch_size.min(super::retention_sweeper::DISK_RESIDENT_SWEEPER_BATCH)
        } else {
            batch_size
        };
        let mut collections = store.list_collections();
        collections.sort();
        if collections.is_empty() {
            return 0;
        }
        if let Some(next) = self.inner.retention_sweeper.read().next_ttl_collection() {
            if let Some(start) = collections.iter().position(|name| name == next) {
                collections.rotate_left(start);
            }
        }
        let mut remaining = batch_size;
        let mut swept_total = 0u64;
        for (index, collection) in collections.iter().enumerate() {
            if remaining == 0 {
                break;
            }
            if collection == crate::storage::cache::blob::INTERNAL_L2_COLLECTION {
                continue;
            }
            let contract = db.collection_contract(collection);
            if contract.as_ref().is_some_and(|c| c.is_ledger()) {
                continue;
            }
            let Some(manager) = store.get_collection(collection) else {
                continue;
            };
            let started = std::time::Instant::now();
            if !manager.metadata_expiry_projection_ready() {
                let complete = self
                    .inner
                    .retention_sweeper
                    .write()
                    .rebuild_ttl_projection_tick(&store, collection, batch_size)
                    .map(|(_, complete)| complete)
                    .unwrap_or(false);
                if !complete {
                    let duration_ms =
                        started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                    let mut state = self.inner.retention_sweeper.write();
                    state.record_ttl_tick(collection, 0, 1, duration_ms, now_ms);
                    state.resume_ttl_at(collections[(index + 1) % collections.len()].clone());
                    break;
                }
            }
            let (mut candidates, has_more) = self.collect_owned_expired_ttl_candidates(
                &store, collection, &manager, now_ms, remaining,
            );
            if candidates.is_empty() {
                continue;
            }
            remaining = remaining.saturating_sub(candidates.len());
            let mut cascade_ids = HashSet::new();
            let is_graph = contract
                .as_ref()
                .is_some_and(|c| c.declared_model.is_graph());
            let mut expired_node_refs = HashSet::new();
            for id in &candidates {
                if let Ok(Some(entity)) = store.try_get(collection, *id, usize::MAX) {
                    if let EntityKind::GraphNode(node) = &entity.kind {
                        expired_node_refs.insert(entity.id.raw().to_string());
                        if !node.label.is_empty() {
                            expired_node_refs.insert(node.label.clone());
                        }
                    }
                }
            }
            if !expired_node_refs.is_empty() || is_graph && !expired_node_refs.is_empty() {
                let existing_set: std::collections::HashSet<_> =
                    candidates.iter().copied().collect();
                let _ = manager.try_for_each_entity(usize::MAX, |entity| {
                    if !SegmentManager::scan_entity_visible(None, entity) {
                        return true;
                    }
                    if let EntityKind::GraphEdge(edge) = &entity.kind {
                        if (expired_node_refs.contains(&edge.from_node)
                            || expired_node_refs.contains(&edge.to_node))
                            && !existing_set.contains(&entity.id)
                        {
                            cascade_ids.insert(entity.id);
                        }
                    }
                    true
                });
                candidates.extend(cascade_ids.iter().copied());
            }
            let result = self.execute_replicated_ttl_deletes(
                &store,
                collection,
                candidates,
                cascade_ids,
                now_ms,
            );
            let (swept, pending_estimate) = match result {
                Ok(affected_rows) => (affected_rows, u64::from(has_more)),
                Err(_) => (0, 1),
            };
            swept_total = swept_total.saturating_add(swept);
            let duration_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            self.inner.retention_sweeper.write().record_ttl_tick(
                collection,
                swept,
                pending_estimate,
                duration_ms,
                now_ms,
            );
            if remaining == 0 {
                self.inner
                    .retention_sweeper
                    .write()
                    .resume_ttl_at(collections[(index + 1) % collections.len()].clone());
            }
        }
        swept_total
    }
    pub(in crate::runtime) fn authentication_enabled(
        &self,
    ) -> Option<Arc<crate::auth::store::AuthStore>> {
        self.inner
            .auth_store
            .read()
            .clone()
            .filter(|store| store.is_enabled())
    }
    pub(super) fn materialized_view_owner(&self) -> RedDBResult<Option<MaterializedViewOwner>> {
        let Some(auth_store) = self.authentication_enabled() else {
            return Ok(None);
        };
        let Some((username, role)) = current_auth_identity() else {
            return Ok(Some(if anonymous_request_active() {
                MaterializedViewOwner::Anonymous
            } else {
                MaterializedViewOwner::System
            }));
        };
        let owner = caller_account(&username);
        crate::bail_if!(!auth_store
            .get_user(owner.tenant.as_deref(), &owner.username)
            .is_some_and(|user| user.enabled), Query, "permission denied: a materialized view needs an owner among this server's users, and `{owner}` is not one");
        Ok(Some(MaterializedViewOwner::User(owner, role)))
    }
    pub(super) fn refuse_taken_view_name(&self, name: &str) -> RedDBResult<()> {
        crate::bail_if!(
            self.inner
                .db
                .snapshot()
                .store()
                .get_collection(name)
                .is_some(),
            Query,
            "collection {name} already exists; a view needs a name of its own"
        );
        Ok(())
    }
    pub(crate) fn refuse_name_of_a_view(&self, name: &str) -> RedDBResult<()> {
        crate::bail_if!(
            self.inner.views.read().contains_key(name),
            Query,
            "view {name} already exists; a collection needs a name of its own"
        );
        Ok(())
    }
    pub(crate) fn refuse_write_to_a_view(&self, name: &str) -> RedDBResult<()> {
        let materialized = match self.inner.views.read().get(name) {
            Some(view) => view.materialized,
            None => return Ok(()),
        };
        if super::retention_sweeper::is_retention_delete(name) {
            return Ok(());
        }
        self.restore_contract_of_a_view(name)?;
        if materialized
            && self
                .inner
                .db
                .snapshot()
                .collection_contract_arc(name)
                .is_some_and(|contract| !may_be_made_for_a_view(&contract))
        {
            return Ok(());
        }
        Err(crate::err!(
            InvalidOperation,
            "{name} is a view and takes no writes; write to the collections it reads"
        ))
    }
    pub(super) fn holds_rows_of_a_view(&self, name: &str) -> RedDBResult<bool> {
        use crate::runtime::continuous_materialized_view::view_ownership;
        let db = self.inner.db.snapshot();
        let store = db.store();
        if view_ownership(store.as_ref(), Some(&[name]))?.is_empty() {
            return Ok(false);
        }
        self.restore_contract_of_a_view(name)?;
        let contract = db.collection_contract_arc(name);
        if contract
            .as_ref()
            .is_some_and(|contract| !may_be_made_for_a_view(contract))
        {
            return Ok(false);
        }
        let Some(manager) = store.get_collection(name) else {
            return Ok(true);
        };
        let made_at = contract.map_or(u64::MAX, |contract| {
            u64::try_from(contract.created_at_unix_ms / 1_000).unwrap_or(u64::MAX)
        });
        let mut older_row = false;
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                older_row |= entity.created_at < made_at;
                !older_row
            })
            .map_err(|err| crate::err!(Internal, "read the rows of view {name}: {err}"))?;
        Ok(!older_row)
    }
    pub(super) fn has_contract_of_a_view(&self, name: &str) -> RedDBResult<bool> {
        use crate::runtime::continuous_materialized_view::view_ownership;
        let db = self.inner.db.snapshot();
        Ok(db
            .collection_contract_arc(name)
            .is_some_and(|contract| may_be_made_for_a_view(&contract))
            && !view_ownership(db.store().as_ref(), Some(&[name]))?.is_empty())
    }
    pub(super) fn restore_backing_of_a_view(
        &self,
        name: &str,
        view: &Arc<CreateViewQuery>,
    ) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        if db.store().get_collection(name).is_some() && db.collection_contract_arc(name).is_some() {
            return Ok(());
        }
        self.with_locks_of(name, || -> RedDBResult<()> {
            let views = self.inner.views.read();
            let current = views.get(name);
            if current.is_some_and(|current| Arc::ptr_eq(current, view)) {
                self.ensure_materialized_view_backing(name)?;
            }
            Ok(())
        })
    }
    pub(super) fn note_altered_view(&self, name: &str) {
        let db = self.inner.db.snapshot();
        let altered = !db.options().read_only
            && db.collection_contract(name).is_some_and(|mut contract| {
                contract.table_def.take().is_some()
                    && contract.version > 1
                    && may_be_made_for_a_view(&contract)
            });
        if altered {
            self.inner.altered_views.lock().insert(name.to_string());
        }
    }
    fn restore_contract_of_a_view(&self, name: &str) -> RedDBResult<()> {
        if self.inner.altered_views.lock().contains(name) {
            self.restore_contract_by_rows(name)?;
            self.inner.altered_views.lock().remove(name);
        }
        Ok(())
    }
    fn restore_contract_by_rows(&self, name: &str) -> RedDBResult<()> {
        use crate::runtime::continuous_materialized_view::definition_saved_at;
        let db = self.inner.db.snapshot();
        let Some(mut contract) = db.collection_contract(name) else {
            return Ok(());
        };
        if contract.table_def.take().is_none() || !may_be_made_for_a_view(&contract) {
            return Ok(());
        }
        let store = db.store();
        let Some((definition, saved_at)) = definition_saved_at(store.as_ref(), name)? else {
            return Ok(());
        };
        let made_at = contract.created_at_unix_ms / 1_000;
        let saved_at = u128::from(saved_at);
        if made_at != saved_at && made_at != saved_at + 1 {
            return Ok(());
        }
        let mut other_row = false;
        if let Some(manager) = store.get_collection(name) {
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    other_row = entity.xmin != 0
                        || entity.xmax != 0
                        || entity.logical_id().raw() <= definition.raw();
                    !other_row
                })
                .map_err(|err| crate::err!(Internal, "read the rows of view {name}: {err}"))?;
        }
        if other_row {
            return Ok(());
        }
        contract.version = contract.version.saturating_add(1);
        db.save_collection_contract(contract)
            .map(|_| ())
            .map_err(RedDBError::internal)
    }
    pub(super) fn prepare_materialized_view_backing(
        &self,
        name: &str,
        source_sql: &str,
        owner: Option<&MaterializedViewOwner>,
    ) -> RedDBResult<()> {
        use crate::runtime::continuous_materialized_view::load_all;
        let store = self.inner.db.snapshot().store();
        if store.get_collection(name).is_none() {
            return Ok(());
        }
        if !self.holds_rows_of_a_view(name)? {
            return self.refuse_taken_view_name(name);
        }
        let unchanged = load_all(store.as_ref())?.into_iter().any(|previous| {
            previous.name == name
                && previous.source_sql == source_sql
                && previous.owner.as_ref() == owner
        });
        if !unchanged {
            store
                .refresh_collection(name, Vec::new())
                .map_err(RedDBError::internal)?;
        }
        Ok(())
    }
    pub(super) fn materialized_view_to_refresh(
        &self,
        name: &str,
    ) -> RedDBResult<(Option<Arc<CreateViewQuery>>, Option<MaterializedViewOwner>)> {
        let views = self.inner.views.hold();
        let view = views.get(name).cloned();
        let owner = if view.as_ref().is_some_and(|view| view.materialized)
            && self.authentication_enabled().is_some()
        {
            let store = self.inner.db.snapshot().store();
            crate::runtime::continuous_materialized_view::load_all(store.as_ref())?
                .into_iter()
                .find(|descriptor| descriptor.name == name)
                .and_then(|descriptor| descriptor.owner)
        } else {
            None
        };
        Ok((view, owner))
    }
    pub(super) fn run_materialized_view_body(
        &self,
        name: &str,
        body: &QueryExpr,
        owner: Option<MaterializedViewOwner>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let Some(auth_store) = self.authentication_enabled() else {
            return self.execute_query_expr(body.clone());
        };
        let mut bundle = SnapshotBundle {
            snapshot: capture_current_snapshot(),
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
            ..Default::default()
        };
        match owner {
            Some(MaterializedViewOwner::User(owner, role)) => {
                let user = auth_store
                    .get_user(owner.tenant.as_deref(), &owner.username)
                    .filter(|user| user.enabled)
                    .ok_or_else(|| {
                        crate::err!(Query, "permission denied: the owner of materialized view {name}, `{owner}`, is no longer an enabled user; recreate it with CREATE OR REPLACE MATERIALIZED VIEW")
                    })?;
                bundle.auth = Some((owner.username.clone(), user.role.min(role)));
                bundle.tenant = owner.tenant.clone();
                bundle.auth_principal = Some(owner);
            }
            Some(MaterializedViewOwner::System) => {}
            Some(MaterializedViewOwner::Anonymous) => bundle.anonymous = true,
            None => {
                crate::bail!(Query, "permission denied: materialized view {name} has no recorded owner, so it is not refreshed while authentication is enabled; recreate it with CREATE OR REPLACE MATERIALIZED VIEW")
            }
        }
        let scope = ScopeOverride {
            tenant: bundle
                .tenant
                .clone()
                .map_or(FieldOverride::Clear, FieldOverride::Set),
            ..ScopeOverride::default()
        };
        with_snapshot_bundle(&bundle, || {
            let _scope = ScopeOverrideGuard::install(scope);
            let _live = UncachedResults::enter();
            self.execute_query_expr(body.clone())
        })
    }
    fn materialized_view_last_error(&self, name: &str) -> Option<String> {
        self.inner
            .materialized_views
            .read()
            .metadata()
            .into_iter()
            .find(|view| view.name == name)
            .and_then(|view| view.last_error)
    }
    pub fn refresh_due_materialized_views(&self) {
        if self.write_gate().is_read_only() {
            return;
        }
        let due = {
            let mut cache = self.inner.materialized_views.write();
            cache.claim_due_at(std::time::Instant::now())
        };
        for name in due {
            let stmt = format!("REFRESH MATERIALIZED VIEW {}", name);
            let previous = self.materialized_view_last_error(&name);
            if let Err(error) = self.execute_query(&stmt) {
                let error = error.to_string();
                if previous.as_deref() != Some(error.as_str()) {
                    tracing::warn!(view = %name, %error, "scheduled materialized view refresh failed");
                }
            }
        }
    }
}

fn may_be_made_for_a_view(contract: &crate::physical::CollectionContract) -> bool {
    contract.origin == crate::physical::ContractOrigin::Implicit
        && contract.declared_model == CollectionModel::TABLE
        && contract.table_def.is_none()
}

pub(super) fn rows_of_a_table(name: &str) -> String {
    format!(
        "materialized view {name} has the name of a collection that existed first or got rows of its own, and a refresh would replace its rows; DROP MATERIALIZED VIEW {name} removes the view and keeps the collection; to delete those rows and have the view, use DROP TABLE {name} after that and create the view again"
    )
}

fn quote_maintenance_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn extract_sql_shard_value(
    entity: &UnifiedEntity,
    shard_col: &str,
    collection_schema: Option<&[String]>,
) -> Option<reddb_types::Value> {
    if shard_col == "__reddb_document_id" {
        return None;
    }
    let crate::storage::EntityData::Row(row) = &entity.data else {
        return None;
    };
    let value = row
        .named
        .as_ref()
        .and_then(|named| {
            named
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
                .map(|(_, v)| v)
        })
        .or_else(|| {
            let schema = row
                .schema
                .as_deref()
                .map(Vec::as_slice)
                .or(collection_schema)?;
            schema
                .iter()
                .position(|name| name.eq_ignore_ascii_case(shard_col))
                .and_then(|idx| row.columns.get(idx))
        })?;
    match value {
        reddb_types::Value::Text(_)
        | reddb_types::Value::Integer(_)
        | reddb_types::Value::BigInt(_)
        | reddb_types::Value::UnsignedInteger(_)
        | reddb_types::Value::Float(_)
        | reddb_types::Value::Boolean(_)
        | reddb_types::Value::Timestamp(_)
        | reddb_types::Value::TimestampMs(_)
        | reddb_types::Value::Date(_)
        | reddb_types::Value::Duration(_) => Some(value.clone()),
        _ => None,
    }
}

type GroupedShardCandidates = (
    BTreeMap<Vec<u8>, (reddb_types::Value, Vec<EntityId>)>,
    Vec<EntityId>,
);

fn partition_sweep_candidates_by_shard_value(
    store: &UnifiedStore,
    collection: &str,
    shard_col: &str,
    candidates: Vec<EntityId>,
) -> GroupedShardCandidates {
    let collection_schema = store
        .get_collection(collection)
        .and_then(|manager| manager.column_schema());
    let mut grouped = BTreeMap::<Vec<u8>, (reddb_types::Value, Vec<EntityId>)>::new();
    let mut fallback = Vec::new();
    for id in candidates {
        let shard_val = store
            .try_get(collection, id, usize::MAX)
            .ok()
            .flatten()
            .and_then(|entity| {
                extract_sql_shard_value(
                    &entity,
                    shard_col,
                    collection_schema.as_deref().map(Vec::as_slice),
                )
            });
        if let Some(val) = shard_val {
            let key_bytes = super::ports::value_to_shard_key_bytes(&val);
            grouped
                .entry(key_bytes)
                .or_insert_with(|| (val, Vec::new()))
                .1
                .push(id);
        } else {
            fallback.push(id);
        }
    }
    (grouped, fallback)
}

#[cfg(test)]
mod view_scheduler_tests {
    use super::*;
    use crate::startup::StartupPolicy;
    use std::time::{Duration, Instant};

    const SCHEDULE: &str =
        "CREATE MATERIALIZED VIEW recent AS SELECT id FROM sales REFRESH EVERY 50 ms";

    fn wait_until(condition: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !condition() {
            assert!(
                Instant::now() < deadline,
                "view scheduler did not make progress"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn running(runtime: &RedDBRuntime) -> bool {
        matches!(
            *runtime.inner.view_scheduler.lock(),
            ViewScheduler::Running(_)
        )
    }

    #[test]
    fn adaptive_view_scheduler_follows_periodic_definitions() {
        with_large_stack(|| {
            let runtime = RedDBRuntime::mem();
            assert!(!running(&runtime));
            runtime.exec("CREATE TABLE sales (id INT)");
            runtime.exec("INSERT INTO sales (id) VALUES (1)");
            runtime.exec("CREATE MATERIALIZED VIEW manual_view AS SELECT id FROM sales");
            assert!(!running(&runtime));
            for _ in 0..2 {
                runtime.exec(SCHEDULE);
                assert!(running(&runtime));
                wait_until(|| {
                    runtime.materialized_view_metadata().iter().any(|entry| {
                        entry.name == "recent"
                            && entry.last_refresh_at_ms > 0
                            && entry.current_row_count == 1
                    })
                });
                runtime.exec("DROP MATERIALIZED VIEW recent");
                wait_until(|| !running(&runtime));
            }
        });
    }

    #[test]
    fn server_startup_waits_for_auth_before_scheduling_views() {
        let mut options = RedDBOptions::temporary();
        options
            .metadata
            .insert(crate::api::SERVER_METADATA_KEY.into(), "true".into());
        options.startup_policy.policy = StartupMode::Eager;
        let runtime = RedDBRuntime::with_options(options).expect("open server database");
        assert!(!running(&runtime));
        runtime.set_auth_store(Arc::new(crate::auth::store::AuthStore::new(
            Default::default(),
        )));
        runtime.enable_view_scheduler(StartupMode::Eager);
        assert!(running(&runtime));
    }

    #[test]
    fn eager_view_scheduler_wakes_for_new_views_and_stops_on_shutdown() {
        with_large_stack(|| {
            let mut options = RedDBOptions::temporary();
            options.startup_policy = StartupPolicy {
                policy: StartupMode::Eager,
                ..Default::default()
            };
            let runtime = RedDBRuntime::with_options(options).expect("eager runtime");
            assert!(running(&runtime));
            runtime.exec("CREATE TABLE sales (id INT)");
            runtime.exec(SCHEDULE);
            wait_until(|| runtime.materialized_view_metadata()[0].last_refresh_at_ms > 0);
            runtime.graceful_shutdown(false).expect("shutdown");
            assert!(!running(&runtime));
        });
    }

    #[test]
    fn lazy_view_scheduler_restores_a_schedule_and_observes_the_write_gate() {
        with_large_stack(|| {
            let directory = tempfile::tempdir().expect("temporary directory");
            let mut options = RedDBOptions::persistent(directory.path().join("views.rdb"));
            options.startup_policy = StartupPolicy {
                policy: StartupMode::Lazy,
                ..Default::default()
            };
            {
                let runtime =
                    RedDBRuntime::with_options(options.clone().with_background_work(false))
                        .expect("runtime without background work");
                runtime.exec("CREATE TABLE sales (id INT)");
                runtime.exec("INSERT INTO sales (id) VALUES (1)");
                runtime.exec(SCHEDULE);
                assert!(!running(&runtime));
                runtime.checkpoint().expect("save view");
            }
            {
                let runtime = RedDBRuntime::with_options(options.clone().with_read_only(true))
                    .expect("read-only scheduled view");
                wait_until(|| {
                    !runtime
                        .inner
                        .materialized_views
                        .read()
                        .due_for_refresh()
                        .is_empty()
                });
                runtime.refresh_due_materialized_views();
                assert_eq!(
                    runtime.materialized_view_metadata()[0].last_refresh_at_ms,
                    0
                );
            }
            let runtime = RedDBRuntime::with_options(options).expect("reopen scheduled view");
            assert!(running(&runtime));
            wait_until(|| runtime.materialized_view_metadata()[0].last_refresh_at_ms > 0);
            assert_eq!(runtime.rows("SELECT id FROM recent").len(), 1);
        });
    }
}

#[cfg(test)]
mod universal_ttl_tests {
    use super::*;
    #[test]
    fn ledger_rejects_per_row_ttl_and_retention_policies() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE COLLECTION audit KIND blockchain");
        let ttl_err = rt.exec_err("INSERT INTO audit (action) VALUES ('login') WITH TTL 60s");
        assert!(format!("{ttl_err:?}").contains("hash chain"));
        let exp_err = rt
            .exec_err("INSERT INTO audit (action) VALUES ('login') WITH EXPIRES AT 9999999999000");
        assert!(format!("{exp_err:?}").contains("hash chain"));
        let ret_err = rt.exec_err("ALTER COLLECTION audit SET RETENTION 7d");
        assert!(format!("{ret_err:?}").contains("hash chain"));
        rt.exec("INSERT INTO audit (action) VALUES ('login')");
    }
    #[test]
    fn graph_node_ttl_expiry_cascades_incident_edges() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE GRAPH social");
        rt.exec(
            "INSERT INTO social NODE (label, node_type) VALUES ('alice', 'Person') WITH EXPIRES AT 1000000",
        );
        rt.exec("INSERT INTO social NODE (label, node_type) VALUES ('bob', 'Person')");
        rt.exec("INSERT INTO social NODE (label, node_type) VALUES ('carol', 'Person')");
        rt.exec("INSERT INTO social EDGE (from, to, label) VALUES ('alice', 'bob', 'KNOWS')");
        rt.exec("INSERT INTO social EDGE (from, to, label) VALUES ('bob', 'carol', 'KNOWS')");
        let swept = rt.sweep_individual_ttl_tick_at(64, 2_000_000);
        assert_eq!(swept, 2);
        let store = rt.db().store();
        let manager = store.get_collection("social").expect("");
        let mut remaining_nodes = Vec::new();
        let mut remaining_edges = Vec::new();
        for entity in manager.query_all(|_| true) {
            match &entity.kind {
                crate::storage::EntityKind::GraphNode(node) => {
                    remaining_nodes.push(node.label.clone());
                }
                crate::storage::EntityKind::GraphEdge(edge) => {
                    remaining_edges.push((edge.from_node.clone(), edge.to_node.clone()));
                }
                _ => {}
            }
        }
        remaining_nodes.sort();
        assert_eq!(remaining_nodes, vec!["bob", "carol"]);
        assert_eq!(remaining_edges.len(), 1);
    }
    #[test]
    fn hypertable_retention_sweep_drops_expired_chunks_in_o1() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE HYPERTABLE telemetry TIME_COLUMN ts CHUNK_INTERVAL '1s' TTL '5s'");
        let db = rt.db();
        let ht = db.hypertables();
        ht.route("telemetry", 1_000 * 1_000_000).expect("");
        ht.route("telemetry", 100_000 * 1_000_000).expect("");
        assert_eq!(ht.show_chunks("telemetry").len(), 2);
        rt.sweep_retention_tick_at(64, 100_000);
        assert_eq!(ht.show_chunks("telemetry").len(), 1);
        let state = rt.inner.retention_sweeper.read().get("telemetry");
        assert!(state.segments_retired_total >= 1);
    }
    #[test]
    fn stream_retention_sweep_expires_old_entries_in_order() {
        let rt = RedDBRuntime::mem();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let old_ms = now_ms - 60_000;
        rt.exec("CREATE COLLECTION events KIND stream");
        rt.exec(&format!(
            "INSERT INTO events (created_at, payload) VALUES ({old_ms}, 'old')"
        ));
        rt.exec(&format!(
            "INSERT INTO events (created_at, payload) VALUES ({now_ms}, 'fresh')"
        ));
        rt.exec("ALTER COLLECTION events SET RETENTION 5 s");
        rt.sweep_retention_tick_at(64, now_ms);
        let state = rt.inner.retention_sweeper.read().get("events");
        assert_eq!(state.rows_swept_total, 1);
        let rows = rt.rows("SELECT payload FROM events");
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].get("payload"),
            Some(&reddb_types::Value::text("fresh"))
        );
    }
    #[test]
    fn b67_sql_with_ttl_anchors_exact_ms_deadline_across_second_boundary() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE ttl_exact (id INT, note TEXT)");
        let before_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        rt.exec("INSERT INTO ttl_exact (id, note) VALUES (1, 'ephemeral') WITH TTL 1 s");
        let after_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let db = rt.db();
        let manager = db.store().get_collection("ttl_exact").expect("");
        let entries = manager.metadata_expiry_entries();
        assert_eq!(entries.len(), 1);
        let (deadline, id) = entries[0];
        assert!(
            deadline >= before_ms.saturating_add(1_000)
                && deadline <= after_ms.saturating_add(1_000),
            "{deadline} {} {}",
            before_ms.saturating_add(1_000),
            after_ms.saturating_add(1_000)
        );
        let entity = manager.get(id).expect("");
        assert!(!db
            .try_entity_expired_at("ttl_exact", &entity, before_ms.saturating_add(500))
            .expect(""));
        assert!(db
            .try_entity_expired_at("ttl_exact", &entity, after_ms.saturating_add(1_000))
            .expect(""));
    }
}
