use crate::storage::entity::UnifiedEntity;
use std::sync::Arc;

#[derive(Clone)]
pub struct SnapshotContext {
    pub branch: Option<Arc<BranchReadView>>,
    pub snapshot: super::snapshot::Snapshot,
    pub manager: Arc<super::snapshot::SnapshotManager>,
    pub own_xids: std::collections::HashSet<super::snapshot::Xid>,
    pub requires_index_fallback: bool,
    pub hidden_writers_only: bool,
    pub is_as_of: bool,
    pub serializable_reader: Option<super::snapshot::Xid>,
}

impl SnapshotContext {
    pub fn index_is_behind(&self, collection: &str) -> bool {
        if !self.requires_index_fallback {
            return false;
        }
        if self.hidden_writers_only {
            return self
                .manager
                .snapshot_hides_real_writers_of(&self.snapshot, collection);
        }
        self.own_xids.is_empty()
            || self.serializable_reader.is_some()
            || self.branch.is_some()
            || self.writer_began_after(collection)
    }
    pub fn writer_began_after(&self, collection: &str) -> bool {
        if self.own_xids.is_empty() {
            self.manager
                .real_writer_of_began_after(&self.snapshot, collection)
        } else {
            self.manager
                .others_changed(&self.snapshot, &self.own_xids, collection)
        }
    }
    pub fn hides_contested_predecessor(&self, id: crate::storage::entity::EntityId) -> bool {
        self.manager.hides_contested_predecessor(
            id,
            self.branch.as_ref().map(|view| view.writer_epoch),
            &self.own_xids,
        )
    }
    pub fn with_hlc_read(
        self,
        hlc_read: Option<super::snapshot::HlcReadSnapshot>,
    ) -> HlcSnapshotContext {
        HlcSnapshotContext {
            context: self,
            hlc_read,
        }
    }
}

#[derive(Clone)]
pub struct HlcSnapshotContext {
    pub context: SnapshotContext,
    pub hlc_read: Option<super::snapshot::HlcReadSnapshot>,
}

impl HlcSnapshotContext {
    pub fn new(
        context: SnapshotContext,
        hlc_read: Option<super::snapshot::HlcReadSnapshot>,
    ) -> Self {
        Self { context, hlc_read }
    }
    pub fn check_entity(&self, entity: &UnifiedEntity) -> super::snapshot::HlcVisibilityOutcome {
        entity_hlc_visibility_check(&self.context, entity, self.hlc_read.as_ref())
    }
    pub fn bump_read_ts(&mut self, version_ts: crate::hlc::HlcTimestamp) {
        if let Some(hlc_read) = &mut self.hlc_read {
            hlc_read.bump_for_uncertainty(version_ts);
        }
    }
}

#[derive(Clone, Debug)]
pub struct BranchReadView {
    pub writer_epoch: u64,
    pub epochs: std::collections::BTreeMap<u64, super::snapshot::Snapshot>,
}

pub fn entity_reserves_unique_key(ctx: &SnapshotContext, entity: &UnifiedEntity) -> bool {
    let (Some(view), Some(version)) = (&ctx.branch, entity.branch_version()) else {
        return ctx
            .manager
            .row_reserves_unique_key(entity.xmin, entity.xmax, &ctx.own_xids);
    };
    let inserted = if version.origin == view.writer_epoch {
        ctx.manager
            .row_reserves_unique_key(entity.xmin, 0, &ctx.own_xids)
    } else {
        view.epochs.get(&version.origin).is_some_and(|snapshot| {
            !ctx.manager.is_aborted(entity.xmin) && snapshot.sees(entity.xmin, 0)
        })
    };
    if !inserted {
        return false;
    }
    let deleted = |epoch, xid| {
        if xid == 0 {
            return false;
        }
        if epoch == view.writer_epoch {
            !ctx.manager.row_reserves_unique_key(0, xid, &ctx.own_xids)
        } else {
            view.epochs
                .get(&epoch)
                .is_some_and(|snapshot| !ctx.manager.is_aborted(xid) && snapshot.sees(xid, 0))
        }
    };
    !deleted(version.origin, entity.xmax)
        && !version
            .deletions
            .iter()
            .any(|&(epoch, xid)| deleted(epoch, xid))
}

pub fn entity_visibility_check(ctx: &SnapshotContext, entity: &UnifiedEntity) -> bool {
    if (entity.xmax != 0 || entity.branch_version().is_some())
        && ctx.hides_contested_predecessor(entity.id)
    {
        return false;
    }
    let (Some(view), Some(version)) = (&ctx.branch, entity.branch_version()) else {
        return visibility_check(ctx, entity.xmin, entity.xmax);
    };
    let visible_xid = |epoch, xid| {
        view.epochs.get(&epoch).is_some_and(|snapshot| {
            xid == 0
                || (!ctx.manager.is_aborted(xid)
                    && (ctx.own_xids.contains(&xid) || snapshot.sees(xid, 0)))
        })
    };
    visible_xid(version.origin, entity.xmin)
        && (entity.xmax == 0 || !visible_xid(version.origin, entity.xmax))
        && !version
            .deletions
            .iter()
            .any(|&(epoch, xid)| visible_xid(epoch, xid))
}

pub fn entity_hlc_visibility_check(
    ctx: &SnapshotContext,
    entity: &UnifiedEntity,
    hlc_read: Option<&super::snapshot::HlcReadSnapshot>,
) -> super::snapshot::HlcVisibilityOutcome {
    if !entity_visibility_check(ctx, entity) {
        return super::snapshot::HlcVisibilityOutcome::Invisible;
    }
    if entity.xmin != 0 && ctx.own_xids.contains(&entity.xmin) {
        return super::snapshot::HlcVisibilityOutcome::Visible;
    }
    match hlc_read {
        Some(hlc_snap) => super::snapshot::evaluate_hlc_visibility(entity.commit_hlc(), hlc_snap),
        None => super::snapshot::HlcVisibilityOutcome::Visible,
    }
}

pub fn record_serializable_read(ctx: &SnapshotContext, entity: &UnifiedEntity) {
    let Some(reader) = ctx.serializable_reader else {
        return;
    };
    if !matches!(
        &entity.kind,
        crate::storage::entity::EntityKind::TableRow { .. }
    ) {
        return;
    }
    ctx.manager
        .record_serializable_read(reader, entity.kind.collection(), entity.logical_id());
}

#[inline]
pub fn visibility_check(ctx: &SnapshotContext, xmin: u64, xmax: u64) -> bool {
    if xmin != 0 && ctx.manager.is_aborted(xmin) {
        return false;
    }
    let effective_xmax = if xmax != 0 && ctx.manager.is_aborted(xmax) {
        0
    } else {
        xmax
    };
    let own_xmin = xmin != 0 && ctx.own_xids.contains(&xmin);
    let own_xmax = effective_xmax != 0 && ctx.own_xids.contains(&effective_xmax);
    if own_xmax {
        return false;
    }
    if own_xmin {
        return true;
    }
    ctx.snapshot.sees(xmin, effective_xmax)
}

pub trait TableRowVersionStore {
    fn table_row_versions_by_logical_id(
        &self,
        collection: &str,
        logical_id: crate::storage::entity::EntityId,
    ) -> Vec<UnifiedEntity>;
    fn get_table_row_by_logical_id(
        &self,
        collection: &str,
        logical_id: crate::storage::entity::EntityId,
    ) -> Option<UnifiedEntity>;
}

pub fn resolve_logical_id(
    store: &impl TableRowVersionStore,
    collection: &str,
    logical_id: crate::storage::entity::EntityId,
    select_versions: bool,
    mut visible: impl FnMut(&UnifiedEntity) -> bool,
) -> Option<UnifiedEntity> {
    if select_versions {
        return store
            .table_row_versions_by_logical_id(collection, logical_id)
            .into_iter()
            .filter(|entity| visible(entity))
            .max_by_key(|entity| entity.xmin);
    }
    store
        .get_table_row_by_logical_id(collection, logical_id)
        .filter(|entity| visible(entity))
}

pub trait FallibleTableRowVersionStore {
    type Error;
    fn try_get_table_row_by_logical_id(
        &self,
        collection: &str,
        logical_id: crate::storage::entity::EntityId,
    ) -> Result<Option<UnifiedEntity>, Self::Error>;
    fn try_for_each_table_row_version(
        &self,
        collection: &str,
        logical_id: crate::storage::entity::EntityId,
        visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), Self::Error>;
    fn try_live_table_row_head(
        &self,
        _collection: &str,
        _logical_id: crate::storage::entity::EntityId,
    ) -> Result<Option<UnifiedEntity>, Self::Error> {
        Ok(None)
    }
}

pub fn try_resolve_logical_id<S: FallibleTableRowVersionStore>(
    store: &S,
    collection: &str,
    logical_id: crate::storage::entity::EntityId,
    select_versions: bool,
    mut visible: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<Option<UnifiedEntity>, S::Error> {
    if !select_versions {
        return store
            .try_get_table_row_by_logical_id(collection, logical_id)
            .map(|entity| entity.filter(|entity| visible(entity)));
    }
    if let Some(head) = store.try_live_table_row_head(collection, logical_id)? {
        if visible(&head) {
            return Ok(Some(head));
        }
    }
    let mut selected: Option<UnifiedEntity> = None;
    store.try_for_each_table_row_version(collection, logical_id, |entity| {
        if visible(entity) && selected.as_ref().is_none_or(|old| entity.xmin >= old.xmin) {
            selected = Some(entity.clone());
        }
        true
    })?;
    Ok(selected)
}

#[cfg(test)]
mod branch_tests {
    use super::*;
    use crate::storage::entity::{EntityId, UnifiedEntity};
    use crate::transaction::snapshot::{Snapshot, SnapshotManager};
    use std::collections::{BTreeMap, HashSet};
    fn context(epoch: u64, inherited: u64) -> SnapshotContext {
        let mut epochs = BTreeMap::from([(
            0,
            Snapshot {
                xid: inherited,
                in_progress: HashSet::new(),
            },
        )]);
        epochs.insert(
            epoch,
            Snapshot {
                xid: 100,
                in_progress: HashSet::new(),
            },
        );
        SnapshotContext {
            branch: Some(Arc::new(BranchReadView {
                writer_epoch: epoch,
                epochs,
            })),
            snapshot: Snapshot {
                xid: 100,
                in_progress: HashSet::new(),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: true,
            hidden_writers_only: false,
            is_as_of: false,
            serializable_reader: None,
        }
    }
    #[test]
    fn sibling_updates_and_deletes_have_independent_visibility() {
        let mut base = UnifiedEntity::table_row(EntityId::new(1), "items", 1, vec![]);
        base.set_xmin(10);
        base.set_branch_origin(0);
        base.set_branch_xmax(0, 30);
        base.set_branch_xmax(1, 40);
        let main = context(0, 100);
        let first = context(1, 20);
        let second = context(2, 20);
        assert!(!entity_visibility_check(&main, &base));
        assert!(!entity_visibility_check(&first, &base));
        assert!(entity_visibility_check(&second, &base));
        base.set_branch_xmax(2, 50);
        base.set_branch_xmax(1, 0);
        assert!(entity_visibility_check(&first, &base));
        assert!(!entity_visibility_check(&second, &base));
        let mut replacement = base.clone();
        replacement.set_branch_origin(1);
        replacement.set_xmin(40);
        replacement.set_xmax(0);
        assert!(entity_visibility_check(&first, &replacement));
        assert!(!entity_visibility_check(&main, &replacement));
        assert!(!entity_visibility_check(&second, &replacement));
    }
    #[test]
    fn active_and_aborted_branch_deletes_remain_invisible() {
        let mut entity = UnifiedEntity::table_row(EntityId::new(1), "items", 1, vec![]);
        entity.set_branch_origin(0);
        entity.set_xmin(10);
        entity.set_branch_xmax(1, 40);
        let mut reader = context(1, 20);
        Arc::make_mut(reader.branch.as_mut().expect(""))
            .epochs
            .get_mut(&1)
            .expect("")
            .in_progress
            .insert(40);
        assert!(entity_visibility_check(&reader, &entity));
        reader.own_xids.insert(40);
        assert!(!entity_visibility_check(&reader, &entity));
        reader.manager.rollback(40);
        assert!(entity_visibility_check(&reader, &entity));
    }
}

#[cfg(test)]
mod hlc_read_tests {
    use super::*;
    use crate::hlc::HlcTimestamp;
    use crate::storage::entity::{EntityId, UnifiedEntity};
    use crate::storage::entity_codec::{read_entity_binary, write_entity_binary};
    use crate::transaction::snapshot::{
        HlcReadSnapshot, HlcVisibilityOutcome, Snapshot, SnapshotManager,
    };
    use reddb_file::native_store::STORE_VERSION_CURRENT;
    use std::collections::HashSet;

    fn local_context(snapshot_xid: u64) -> SnapshotContext {
        SnapshotContext {
            branch: None,
            snapshot: Snapshot {
                xid: snapshot_xid,
                in_progress: HashSet::new(),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            is_as_of: false,
            serializable_reader: None,
        }
    }

    #[test]
    fn entity_hlc_visibility_handles_uncertainty_restart_and_legacy_versions() {
        let base_ctx = local_context(100);
        let read_ts = HlcTimestamp::new(1_700_000_000_000, 0);
        let mut hlc_ctx = base_ctx.with_hlc_read(Some(HlcReadSnapshot::new(read_ts, 500)));

        let mut before = UnifiedEntity::table_row(EntityId::new(1), "items", 1, vec![]);
        before.set_xmin(10);
        before.set_commit_hlc(HlcTimestamp::new(1_699_999_999_900, 3));
        assert_eq!(hlc_ctx.check_entity(&before), HlcVisibilityOutcome::Visible);

        let uncertain_ts = HlcTimestamp::new(1_700_000_000_250, 4);
        let mut uncertain = UnifiedEntity::table_row(EntityId::new(2), "items", 2, vec![]);
        uncertain.set_xmin(20);
        uncertain.set_commit_hlc(uncertain_ts);
        assert_eq!(
            hlc_ctx.check_entity(&uncertain),
            HlcVisibilityOutcome::Uncertain {
                version_ts: uncertain_ts
            }
        );

        let mut future = UnifiedEntity::table_row(EntityId::new(3), "items", 3, vec![]);
        future.set_xmin(30);
        future.set_commit_hlc(HlcTimestamp::new(1_700_000_000_501, 0));
        assert_eq!(
            hlc_ctx.check_entity(&future),
            HlcVisibilityOutcome::Invisible
        );

        // Legacy entity with commit_hlc == None obeys local Xid visibility.
        let mut legacy = UnifiedEntity::table_row(EntityId::new(4), "items", 4, vec![]);
        legacy.set_xmin(40);
        assert_eq!(hlc_ctx.check_entity(&legacy), HlcVisibilityOutcome::Visible);
        legacy.set_xmin(150);
        assert_eq!(
            hlc_ctx.check_entity(&legacy),
            HlcVisibilityOutcome::Invisible
        );

        // Bumping read_ts after Uncertain makes the uncertain version Visible on restart.
        hlc_ctx.bump_read_ts(uncertain_ts);
        assert_eq!(
            hlc_ctx.check_entity(&uncertain),
            HlcVisibilityOutcome::Visible
        );
        // The previously far-future version (501ms ahead of original, 251ms ahead of bumped)
        // now enters the bumped read's uncertainty window.
        assert_eq!(
            hlc_ctx.check_entity(&future),
            HlcVisibilityOutcome::Uncertain {
                version_ts: HlcTimestamp::new(1_700_000_000_501, 0)
            }
        );
    }

    #[test]
    fn hlc_snapshot_crash_corrupted_aux_fails_closed() {
        let version_ts = HlcTimestamp::new(1_700_000_000_250, 3);
        let mut entity = UnifiedEntity::table_row(EntityId::new(10), "ledger", 10, vec![]);
        entity.set_xmin(12);
        entity.set_commit_hlc(version_ts);

        let mut encoded = Vec::new();
        write_entity_binary(&mut encoded, &entity, STORE_VERSION_CURRENT);

        // Simulated crash tearing the commit_hlc payload must fail closed rather than
        // silently decoding as commit_hlc = None and bypassing uncertainty checks.
        let hlc_offset = encoded.len() - HlcTimestamp::BYTE_LEN;
        for end in hlc_offset..encoded.len() {
            assert!(read_entity_binary(&encoded[..end], &mut 0, STORE_VERSION_CURRENT).is_err());
        }

        // Simulated corrupted v14 aux flag bit also fails closed.
        let mut corrupted = encoded.clone();
        corrupted[hlc_offset - 1] |= 0x40;
        assert!(read_entity_binary(&corrupted, &mut 0, STORE_VERSION_CURRENT).is_err());

        // Intact entity decodes its commit_hlc and triggers Uncertain as expected.
        let decoded = read_entity_binary(&encoded, &mut 0, STORE_VERSION_CURRENT)
            .expect("intact entity decodes");
        let hlc_snap = HlcReadSnapshot::new(HlcTimestamp::new(1_700_000_000_000, 0), 500);
        let ctx = local_context(100);
        assert_eq!(
            entity_hlc_visibility_check(&ctx, &decoded, Some(&hlc_snap)),
            HlcVisibilityOutcome::Uncertain { version_ts }
        );
    }
}
