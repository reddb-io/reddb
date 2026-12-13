//! Disposable unique-key lookup for a segment. Fingerprints only narrow the
//! candidate set; the caller checks the complete key before accepting a match.
use std::collections::{hash_map::DefaultHasher, HashMap};
use std::hash::{Hash, Hasher};

use super::entity::{EntityData, EntityId, UnifiedEntity};

/// Compact posting list for disposable segment unique-key lookups.
///
/// Unique keys store their single `EntityId` inline (16 bytes total, zero heap
/// allocation) instead of allocating a separate `Vec<EntityId>` per distinct
/// key (24 B inline + 32–48 B heap block per key).
enum UniqueKeyPostings {
    One(EntityId),
    #[expect(
        clippy::box_collection,
        reason = "Keep singleton unique-key postings inline in 16 bytes"
    )]
    Many(Box<Vec<EntityId>>),
}

impl UniqueKeyPostings {
    #[inline]
    fn as_slice(&self) -> &[EntityId] {
        match self {
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(ids) => ids.as_slice(),
        }
    }

    #[inline]
    fn push(&mut self, id: EntityId) -> usize {
        match self {
            Self::One(existing) => {
                let first = *existing;
                let vec = vec![first, id];
                let added = vec.capacity() * std::mem::size_of::<EntityId>()
                    + std::mem::size_of::<Vec<EntityId>>();
                *self = Self::Many(Box::new(vec));
                added
            }
            Self::Many(ids) => {
                let cap_before = ids.capacity();
                ids.push(id);
                (ids.capacity() - cap_before) * std::mem::size_of::<EntityId>()
            }
        }
    }
}

pub(super) struct SegmentUniqueKey {
    pub columns: Vec<String>,
    entries: HashMap<u64, UniqueKeyPostings>,
    ids_bytes: usize,
}

impl SegmentUniqueKey {
    pub fn new(columns: &[String]) -> Self {
        Self {
            columns: columns.to_vec(),
            entries: HashMap::new(),
            ids_bytes: 0,
        }
    }

    pub fn insert(&mut self, entity: &UnifiedEntity) {
        let EntityData::Row(row) = &entity.data else {
            return;
        };
        let values: Option<Vec<String>> = self
            .columns
            .iter()
            .map(|column| row.get_field(column).map(|value| format!("{value:?}")))
            .collect();
        let Some(values) = values else {
            return;
        };
        match self.entries.entry(fingerprint(&values)) {
            std::collections::hash_map::Entry::Vacant(vacant) => {
                vacant.insert(UniqueKeyPostings::One(entity.id));
            }
            std::collections::hash_map::Entry::Occupied(mut occupied) => {
                self.ids_bytes += occupied.get_mut().push(entity.id);
            }
        }
    }

    pub fn same_values(&self, left: &UnifiedEntity, right: &UnifiedEntity) -> bool {
        match (&left.data, &right.data) {
            (EntityData::Row(l), EntityData::Row(r)) => {
                self.columns
                    .iter()
                    .all(|column| match (l.get_field(column), r.get_field(column)) {
                        (Some(lv), Some(rv)) => lv == rv,
                        (None, None) => true,
                        _ => false,
                    })
            }
            (EntityData::Row(_), _) | (_, EntityData::Row(_)) => false,
            _ => true,
        }
    }

    pub fn candidates(&self, signatures: &[String]) -> &[EntityId] {
        self.entries
            .get(&fingerprint(signatures))
            .map(UniqueKeyPostings::as_slice)
            .unwrap_or_default()
    }

    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.columns.capacity() * std::mem::size_of::<String>()
            + self.columns.iter().map(String::capacity).sum::<usize>()
            + self.entries.capacity() * (std::mem::size_of::<(u64, UniqueKeyPostings)>() + 1)
            + self.ids_bytes
    }
}

fn fingerprint(signatures: &[String]) -> u64 {
    let mut hasher = DefaultHasher::new();
    signatures.hash(&mut hasher);
    hasher.finish()
}
