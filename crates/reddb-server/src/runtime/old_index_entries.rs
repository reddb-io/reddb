use super::index_store::{IndexStore, RegisteredIndex};
use super::paged_btree_index::{BtreeProjection, RuntimeBtreeIndex};
use super::RedDBRuntime;
use crate::storage::unified::store::secondary_index::{
    SecondaryIndexIdentity, SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX,
};
use crate::storage::{EntityId, StoreError, UnifiedEntity};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const ROWS_AT_ONCE: usize = 1024;

pub(super) struct OldEntries {
    pub(super) identity: SecondaryIndexIdentity,
    pub(super) before: Vec<SecondaryIndexIdentity>,
    nullable: Vec<bool>,
    projection: Arc<BtreeProjection>,
    without_entry: AtomicBool,
}

impl OldEntries {
    pub(super) fn of_published_tree(
        published: Option<SecondaryIndexIdentity>,
        identity: SecondaryIndexIdentity,
        before: Vec<SecondaryIndexIdentity>,
        nullable: Vec<bool>,
        projection: &Arc<BtreeProjection>,
    ) -> Option<Arc<Self>> {
        #[cfg(test)]
        let published = tests::write_old_trees()
            .then(|| identity.clone())
            .or(published);
        let published = published?;
        (published == identity || before.contains(&published)).then(|| {
            Arc::new(Self {
                identity,
                before,
                nullable,
                projection: Arc::clone(projection),
                without_entry: AtomicBool::new(false),
            })
        })
    }
}

impl SecondaryIndexProjector for OldEntries {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        Ok(match self.projection.project_row(entity, key)? {
            Some((_, true)) => {
                self.without_entry.store(true, Ordering::Release);
                None
            }
            Some((length, false)) => Some(length),
            None => None,
        })
    }
}

impl RuntimeBtreeIndex {
    pub(super) fn published_identity(&self) -> SecondaryIndexIdentity {
        match self.old_entries.read().as_ref() {
            Some(old) => old.identity.clone(),
            None => self.identity.clone(),
        }
    }

    pub(super) fn misses_rows(&self, may_lack: &[usize]) -> bool {
        self.old_entries.read().as_ref().is_some_and(|old| {
            let found = old.without_entry.load(Ordering::Acquire);
            may_lack.iter().any(|column| found || old.nullable[*column])
        })
    }
}

impl IndexStore {
    fn old_btrees(&self) -> Vec<Arc<RuntimeBtreeIndex>> {
        let mut old: Vec<_> = self
            .paged_btrees
            .read()
            .values()
            .filter(|index| index.old_entries.read().is_some())
            .cloned()
            .collect();
        old.sort_by(|left, right| {
            (&left.collection, &left.name).cmp(&(&right.collection, &right.name))
        });
        old
    }
}

impl RedDBRuntime {
    pub(super) fn nullable_index_columns(&self, index: &RegisteredIndex) -> Vec<bool> {
        use crate::catalog::CollectionModel;
        let contract = self.db().collection_contract_arc(&index.collection);
        let always_there = |column: &str| {
            contract.as_ref().is_some_and(|contract| {
                let model = contract.declared_model;
                contract.declared_columns.iter().any(|declared| {
                    declared.name == column && (declared.not_null || declared.primary_key)
                }) || (matches!(model, CollectionModel::TimeSeries(_))
                    && matches!(
                        column,
                        "metric" | "timestamp_ns" | "timestamp" | "time" | "value"
                    ))
            })
        };
        index
            .columns
            .iter()
            .map(|column| !always_there(column))
            .collect()
    }

    #[cfg(not(test))]
    pub(super) fn start_old_index_check(&self) {
        let mut check = OldIndexCheck::new(self);
        if check.collections.is_empty() {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        self.background_tasks
            .as_ref()
            .expect("foreground runtime")
            .spawn(
                std::thread::Builder::new().name("reddb-old-indexes".into()),
                move |stopped| {
                    let mut wait = std::time::Duration::from_millis(1);
                    loop {
                        std::thread::park_timeout(wait);
                        if stopped.load(Ordering::Acquire) {
                            return;
                        }
                        let Some(inner) = weak.upgrade() else { return };
                        let started = std::time::Instant::now();
                        let runtime = RedDBRuntime {
                            inner,
                            background_tasks: None,
                        };
                        wait = match check.step(&runtime) {
                            Progress::Finished => return,
                            Progress::More => started.elapsed(),
                            Progress::SaveRuns => std::time::Duration::from_secs(1),
                        };
                    }
                },
            );
    }

    fn count_as_complete(&self, index: &Arc<RuntimeBtreeIndex>, old: &OldEntries) -> bool {
        let indexes = self.index_store_ref();
        let Some(_no_copies) = indexes.tree_copies.try_write() else {
            return false;
        };
        let holds = || {
            !old.without_entry.load(Ordering::Acquire)
                && indexes
                    .paged_btrees
                    .read()
                    .get(&(index.collection.clone(), index.name.clone()))
                    .is_some_and(|current| Arc::ptr_eq(current, index))
        };
        if self.db().store().relabel_secondary_index(
            &index.collection,
            &index.name,
            &old.identity,
            &index.identity,
            index.projection.clone(),
            holds,
        ) {
            *index.old_entries.write() = None;
        }
        true
    }
}

enum Progress {
    More,
    SaveRuns,
    Finished,
}

struct OldIndexCheck {
    collections: Vec<Vec<Arc<RuntimeBtreeIndex>>>,
    next: EntityId,
}

impl OldIndexCheck {
    fn new(runtime: &RedDBRuntime) -> Self {
        let mut collections: Vec<Vec<Arc<RuntimeBtreeIndex>>> = Vec::new();
        for index in runtime.index_store_ref().old_btrees() {
            match collections.last_mut() {
                Some(same) if same[0].collection == index.collection => same.push(index),
                _ => collections.push(vec![index]),
            }
        }
        Self {
            collections,
            next: EntityId::new(0),
        }
    }

    fn step(&mut self, runtime: &RedDBRuntime) -> Progress {
        let Some(indexes) = self.collections.last_mut() else {
            return Progress::Finished;
        };
        match read_rows(runtime, indexes, self.next) {
            Ok(Some(next)) => {
                self.next = next;
                return Progress::More;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "the rows behind older indexes were not read");
                indexes.clear();
            }
        }
        while let Some(index) = indexes.last() {
            let old = index.old_entries.read().clone();
            if old.is_some_and(|old| !runtime.count_as_complete(index, &old)) {
                self.next = EntityId::new(u64::MAX);
                return Progress::SaveRuns;
            }
            indexes.pop();
        }
        self.collections.pop();
        self.next = EntityId::new(0);
        Progress::More
    }
}

fn read_rows(
    runtime: &RedDBRuntime,
    indexes: &[Arc<RuntimeBtreeIndex>],
    next: EntityId,
) -> Result<Option<EntityId>, StoreError> {
    let old: Vec<_> = indexes
        .iter()
        .filter_map(|index| index.old_entries.read().clone())
        .collect();
    let store = runtime.db().store();
    let Some(source) = indexes
        .first()
        .and_then(|index| store.get_collection(&index.collection))
        .and_then(|manager| manager.backing_source())
    else {
        return Ok(None);
    };
    let mut cursor = source
        .cursor_from_id(next.raw())
        .ok_or_else(|| StoreError::Serialization("rows can't be read from an ID on".into()))?;
    let limit = usize::try_from(runtime.memory_budget().resolved_bytes / 16)
        .unwrap_or(usize::MAX)
        .clamp(1, 16 * 1024 * 1024);
    let mut key = [0; SECONDARY_KEY_BYTES_MAX];
    for _ in 0..ROWS_AT_ONCE {
        let Some(record) = cursor.next_record(limit)? else {
            return Ok(None);
        };
        let (row, _) = record.decode_with_budget(store.format_version(), limit)?;
        for index in &old {
            index.project(&row, &mut key)?;
        }
        if old
            .iter()
            .all(|index| index.without_entry.load(Ordering::Acquire))
        {
            return Ok(None);
        }
    }
    cursor.peek_id()
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(super) use tests::{before_the_change, write_old_trees};
