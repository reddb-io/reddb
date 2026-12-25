//! The queue state in memory, found by its fields, against reading all of it.

use super::*;
use crate::storage::entity::{EntityData, RowData};
use crate::storage::segment_key_lookup::QueueStateKey;
use reddb_types::Value;

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

fn row(id: u64, random: &mut Random) -> UnifiedEntity {
    let queue = Value::text(["a", "b", "c"][random.below(3) as usize]);
    let group = Value::text(["g", "h"][random.below(2) as usize]);
    // Old rows can have the other kind of whole number.
    let message = match random.below(8) {
        0 => Value::Integer(random.below(6) as i64),
        _ => Value::UnsignedInteger(random.below(6)),
    };
    let (kind, more) = match random.below(4) {
        0 => (
            "queue_pending_lc",
            vec![
                ("group", group),
                ("message_id", message),
                ("delivery_id", Value::text(format!("d{}", random.below(40)))),
                ("lock_deadline_ns", Value::UnsignedInteger(random.below(50))),
            ],
        ),
        1 => (
            "queue_attempts_lc",
            vec![("group", group), ("message_id", message)],
        ),
        2 => (
            "queue_push_dedup",
            vec![
                ("dedup_key", Value::text(format!("k{}", random.below(9)))),
                ("message_id", message),
                ("expires_at_ns", Value::UnsignedInteger(random.below(50))),
            ],
        ),
        _ => ("queue_config", Vec::new()),
    };
    let mut fields = vec![("kind", Value::text(kind)), ("queue", queue)];
    fields.extend(more);
    let (names, values): (Vec<_>, Vec<_>) = fields
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .unzip();
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), "red.queue.meta", id, vec![]);
    entity.data = EntityData::Row(RowData::with_names(values, names));
    entity
}

fn matches(find: QueueStateKey<'_>, entity: &UnifiedEntity) -> bool {
    let row = entity.data.as_row().expect("row");
    let text = |name: &str| match row.get_field(name) {
        Some(Value::Text(value)) => Some(value.to_string()),
        _ => None,
    };
    let number = |name: &str| match row.get_field(name) {
        Some(Value::UnsignedInteger(value)) => Some(*value),
        Some(Value::Integer(value)) => u64::try_from(*value).ok(),
        _ => None,
    };
    let is = |name: &str, value: &str| text(name).as_deref() == Some(value);
    match find {
        QueueStateKey::Subject {
            kind,
            queue,
            group,
            message_id,
        } => {
            is("kind", kind)
                && is("queue", queue)
                && group.is_none_or(|group| is("group", group))
                && message_id.is_none_or(|id| number("message_id") == Some(id))
        }
        QueueStateKey::Delivery(delivery) => is("delivery_id", delivery),
        QueueStateKey::Deadline { queue, until } => {
            is("queue", queue) && number("lock_deadline_ns").is_some_and(|end| end <= until)
        }
        QueueStateKey::Push { queue, key } => {
            is("kind", "queue_push_dedup") && is("queue", queue) && is("dedup_key", key)
        }
    }
}

#[test]
fn the_fields_of_a_row_find_what_reading_all_rows_finds() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    let manager = SegmentManager::new("red.queue.meta");
    let mut ids = Vec::new();
    let mut found_any = 0;
    for step in 1..=3_000_u64 {
        match random.below(10) {
            0..=5 => {
                manager.insert(row(step, &mut random)).expect("insert");
                ids.push(step);
            }
            6 | 7 if !ids.is_empty() => {
                let id = ids[random.below(ids.len() as u64) as usize];
                manager.update(row(id, &mut random)).expect("update");
            }
            8 if !ids.is_empty() => {
                let id = ids.swap_remove(random.below(ids.len() as u64) as usize);
                manager.delete(EntityId::new(id)).expect("delete");
            }
            _ if random.below(100) == 0 => {
                manager.force_seal().expect("seal");
            }
            _ => {}
        }
        if step % 50 != 0 {
            continue;
        }
        let kind = ["queue_pending_lc", "queue_attempts_lc", "queue_config"];
        let kind = kind[random.below(3) as usize];
        let queue = ["a", "b", "c", "absent"][random.below(4) as usize];
        let group = ["g", "h"][random.below(2) as usize];
        let (delivery, key) = (
            format!("d{}", random.below(40)),
            format!("k{}", random.below(9)),
        );
        let number = random.below(6);
        let subject = |group, message_id| QueueStateKey::Subject {
            kind,
            queue,
            group,
            message_id,
        };
        for find in [
            subject(None, None),
            subject(Some(group), None),
            subject(None, Some(number)),
            subject(Some(group), Some(number)),
            QueueStateKey::Delivery(&delivery),
            QueueStateKey::Deadline {
                queue,
                until: random.below(50),
            },
            QueueStateKey::Push { queue, key: &key },
        ] {
            let mut expected = Vec::new();
            manager.for_each_entity(|entity| {
                if matches(find, entity) {
                    expected.push(entity.id.raw());
                }
                true
            });
            expected.sort_unstable();
            let before = manager.rows_walked_in_memory();
            let mut found = Vec::new();
            manager.visit_queue_state(find, |entity| {
                if matches(find, entity) {
                    found.push(entity.id.raw());
                }
            });
            assert_eq!(manager.rows_walked_in_memory(), before, "{find:?}");
            found.sort_unstable();
            assert_eq!(found, expected, "step {step}: {find:?}");
            found_any += found.len();
        }
    }
    assert!(found_any > 500, "{found_any}");
}
