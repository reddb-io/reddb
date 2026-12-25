//! Disposable physical candidates for keyed rows. Visibility belongs to the caller.
use std::collections::{hash_map::RandomState, BTreeSet, HashMap, HashSet};
use std::hash::BuildHasher;

use super::entity::{EntityData, EntityId, UnifiedEntity};
use reddb_types::Value;

#[derive(Default)]
pub struct SegmentKeyLookup {
    fingerprints: RandomState,
    entries: HashMap<u64, Vec<EntityId>>,
    ids_bytes: usize,
    mutated: HashSet<EntityId>,
    /// A row without column names came in. Its key can't be found here.
    positional: bool,
    queue_expirations: BTreeSet<(u64, u64, EntityId)>,
    /// The state of all queues: only in the collection that holds it.
    queue_states: Option<BTreeSet<QueueStatePosting>>,
}

/// A fingerprint of names, a number that orders the rows below it, the row.
type QueueStatePosting = (u64, u64, EntityId);

/// Its name, and the one it has in files of old versions until it is renamed.
const QUEUE_STATE: [&str; 2] = ["red.queue.meta", "red_queue_meta"];

/// Which rows of the queue state to find. The caller checks every row found:
/// fingerprints can collide, and visibility belongs to the caller.
#[derive(Clone, Copy, Debug)]
pub enum QueueStateKey<'a> {
    Subject {
        kind: &'a str,
        queue: &'a str,
        group: Option<&'a str>,
        message_id: Option<u64>,
    },
    Delivery(&'a str),
    /// Deliveries whose time ends at `until` or before.
    Deadline {
        queue: &'a str,
        until: u64,
    },
    /// What a push with a deduplication key has remembered.
    Push {
        queue: &'a str,
        key: &'a str,
    },
}

/// The fields of a queue state row by which it is found.
#[derive(PartialEq)]
struct QueueState<'a> {
    kind: Option<&'a str>,
    queue: Option<&'a str>,
    group: Option<&'a str>,
    message_id: u64,
    delivery: Option<&'a str>,
    deadline: Option<u64>,
}

impl<'a> QueueState<'a> {
    fn of(entity: &'a UnifiedEntity) -> Option<Self> {
        let row = entity.data.as_row()?;
        let words = |name| row.get_field(name).and_then(text);
        let number = |name| match row.get_field(name)? {
            Value::UnsignedInteger(value) => Some(*value),
            Value::Integer(value) => u64::try_from(*value).ok(),
            _ => None,
        };
        Some(Self {
            kind: words("kind"),
            queue: words("queue"),
            group: words("group"),
            message_id: number("message_id").unwrap_or(0),
            delivery: words("delivery_id"),
            deadline: number("lock_deadline_ns"),
        })
    }

    fn postings(&self, names: &RandomState) -> [Option<(u64, u64)>; 4] {
        let subject = self.kind.zip(self.queue);
        [
            subject
                .map(|(kind, queue)| (names.hash_one(("subject", kind, queue)), self.message_id)),
            subject.zip(self.group).map(|((kind, queue), group)| {
                (
                    names.hash_one(("group", kind, queue, group)),
                    self.message_id,
                )
            }),
            self.delivery
                .map(|delivery| (names.hash_one(("delivery", delivery)), 0)),
            self.queue
                .zip(self.deadline)
                .map(|(queue, deadline)| (names.hash_one(("deadline", queue)), deadline)),
        ]
    }
}

impl SegmentKeyLookup {
    pub(super) fn for_collection(collection: &str) -> Self {
        Self {
            queue_states: QUEUE_STATE.contains(&collection).then(BTreeSet::new),
            ..Self::default()
        }
    }

    /// Empty in every collection but the one of the queue state.
    pub(super) fn queue_state_candidates(&self, find: QueueStateKey<'_>) -> Vec<EntityId> {
        let names = &self.fingerprints;
        let (name, first, last) = match find {
            QueueStateKey::Subject {
                kind,
                queue,
                group: Some(group),
                message_id,
            } => (
                names.hash_one(("group", kind, queue, group)),
                message_id.unwrap_or(0),
                message_id.unwrap_or(u64::MAX),
            ),
            QueueStateKey::Subject {
                kind,
                queue,
                group: None,
                message_id,
            } => (
                names.hash_one(("subject", kind, queue)),
                message_id.unwrap_or(0),
                message_id.unwrap_or(u64::MAX),
            ),
            QueueStateKey::Delivery(delivery) => (names.hash_one(("delivery", delivery)), 0, 0),
            QueueStateKey::Deadline { queue, until } => {
                (names.hash_one(("deadline", queue)), 0, until)
            }
            QueueStateKey::Push { queue, key } => {
                return self.queue_candidates(queue, key).to_vec()
            }
        };
        let range = (name, first, EntityId::new(0))..=(name, last, EntityId::new(u64::MAX));
        self.queue_states
            .iter()
            .flat_map(|states| states.range(range.clone()))
            .map(|(_, _, id)| *id)
            .collect()
    }

    /// Whether `entity` can take the place of `old` without a new entry.
    pub(super) fn same_queue_state(&self, old: &UnifiedEntity, entity: &UnifiedEntity) -> bool {
        self.queue_states.is_none() || QueueState::of(old) == QueueState::of(entity)
    }

    fn change_queue_state(&mut self, entity: &UnifiedEntity, add: bool) {
        let Some(states) = &mut self.queue_states else {
            return;
        };
        let Some(state) = QueueState::of(entity) else {
            return;
        };
        for (name, number) in state.postings(&self.fingerprints).into_iter().flatten() {
            let posting = (name, number, entity.id);
            if add {
                states.insert(posting);
            } else {
                states.remove(&posting);
            }
        }
    }

    pub fn key(entity: &UnifiedEntity) -> Option<&str> {
        let EntityData::Row(row) = &entity.data else {
            return None;
        };
        match row.get_field("key")? {
            Value::Text(key) => Some(key),
            _ => None,
        }
    }

    pub(super) fn insert(&mut self, entity: &UnifiedEntity) {
        self.mutated.remove(&entity.id);
        self.note_positional(entity);
        self.change_queue_state(entity, true);
        if let Some((queue, key, expires)) = Self::queue_dedup(entity) {
            let queue_hash = self.fingerprints.hash_one(queue);
            self.queue_expirations
                .insert((queue_hash, expires, entity.id));
            if let Some(key) = key {
                let fingerprint = self.fingerprints.hash_one(("queue-dedup", queue, key));
                self.insert_fingerprint(fingerprint, entity.id);
            }
        }
        let Some(key) = Self::key(entity) else { return };
        let fingerprint = self.fingerprints.hash_one(key);
        self.insert_fingerprint(fingerprint, entity.id);
    }

    pub(super) fn note_positional(&mut self, entity: &UnifiedEntity) {
        self.positional |= entity
            .data
            .as_row()
            .is_some_and(super::entity::RowData::is_positional);
    }

    /// True also after such a row was removed or replaced.
    pub(super) fn may_miss_positional_rows(&self) -> bool {
        self.positional
    }

    fn insert_fingerprint(&mut self, fingerprint: u64, id: EntityId) {
        let ids = self.entries.entry(fingerprint).or_default();
        if ids.last() == Some(&id) {
            return;
        }
        let capacity = ids.capacity();
        ids.push(id);
        self.ids_bytes += (ids.capacity() - capacity) * std::mem::size_of::<EntityId>();
    }

    pub(super) fn remove(&mut self, entity: &UnifiedEntity) {
        self.mutated.remove(&entity.id);
        self.change_queue_state(entity, false);
        if let Some((queue, key, expires)) = Self::queue_dedup(entity) {
            let queue_hash = self.fingerprints.hash_one(queue);
            self.queue_expirations
                .remove(&(queue_hash, expires, entity.id));
            if let Some(key) = key {
                self.remove_fingerprint(
                    self.fingerprints.hash_one(("queue-dedup", queue, key)),
                    entity.id,
                );
            }
        }
        if let Some(key) = Self::key(entity) {
            self.remove_fingerprint(self.fingerprints.hash_one(key), entity.id);
        }
    }

    fn remove_fingerprint(&mut self, fingerprint: u64, id: EntityId) {
        let Some(ids) = self.entries.get_mut(&fingerprint) else {
            return;
        };
        ids.retain(|candidate| *candidate != id);
        if ids.is_empty() {
            self.ids_bytes -= ids.capacity() * std::mem::size_of::<EntityId>();
            self.entries.remove(&fingerprint);
        }
    }

    /// Internal producer-dedup rows remain ordinary source rows. Index all
    /// physical versions; visibility and full-string checks belong to readers.
    pub fn queue_dedup(entity: &UnifiedEntity) -> Option<(&str, Option<&str>, u64)> {
        let row = entity.data.as_row()?;
        if text(row.get_field("kind")?)? != "queue_push_dedup" {
            return None;
        }
        let queue = text(row.get_field("queue")?)?;
        let key = row.get_field("dedup_key").and_then(text);
        let expires = match row.get_field("expires_at_ns") {
            Some(Value::UnsignedInteger(value)) => *value,
            Some(Value::Integer(value)) => u64::try_from(*value).unwrap_or(0),
            _ => 0,
        };
        Some((queue, key, expires))
    }

    pub(super) fn queue_candidates(&self, queue: &str, key: &str) -> &[EntityId] {
        self.entries
            .get(&self.fingerprints.hash_one(("queue-dedup", queue, key)))
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub(super) fn queue_expired(
        &self,
        queue: &str,
        now: u64,
    ) -> impl Iterator<Item = EntityId> + '_ {
        let fingerprint = self.fingerprints.hash_one(queue);
        self.queue_expirations
            .range((fingerprint, 0, EntityId::new(0))..=(fingerprint, now, EntityId::new(u64::MAX)))
            .map(|(_, _, id)| *id)
    }

    pub(super) fn candidates(&self, key: &str) -> &[EntityId] {
        self.entries
            .get(&self.fingerprints.hash_one(key))
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub(super) fn mark_mutated(&mut self, entity: &UnifiedEntity) {
        self.remove(entity);
        self.mutated.insert(entity.id);
    }

    pub(super) fn mutated_candidates(&self) -> impl ExactSizeIterator<Item = &EntityId> {
        self.mutated.iter()
    }

    pub(super) fn memory_bytes(&self) -> u64 {
        if self.entries.capacity() == 0
            && self.mutated.capacity() == 0
            && self.queue_expirations.is_empty()
            && self.queue_states.as_ref().is_none_or(BTreeSet::is_empty)
        {
            return 0;
        }
        (std::mem::size_of::<Self>()
            + self.entries.capacity() * (std::mem::size_of::<(u64, Vec<EntityId>)>() + 1)
            + self.ids_bytes
            + (self.queue_expirations.len() + self.queue_states.as_ref().map_or(0, BTreeSet::len))
                * (2 * std::mem::size_of::<(u64, u64, EntityId)>())
            + self.mutated.capacity() * (std::mem::size_of::<EntityId>() + 1)) as u64
    }
}

fn text(value: &Value) -> Option<&str> {
    match value {
        Value::Text(value) => Some(value),
        _ => None,
    }
}
