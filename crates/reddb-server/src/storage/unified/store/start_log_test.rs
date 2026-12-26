//! What a start makes of a log, against a model that applies it step by step.

use super::log_ahead::{is_enough, Room, ALONE, MOST_WAITING, WAITING_SHARE};
use super::*;
use reddb_engine::storage::metadata::MetadataValue;
use std::collections::BTreeMap;

const SAVED_ROWS: u64 = 2_000;

#[derive(Clone, Debug, PartialEq)]
struct Row {
    note: String,
    xmax: u64,
    references: usize,
    /// The metadata field `mark`.
    mark: Option<i64>,
}

type Model = BTreeMap<String, BTreeMap<u64, Row>>;

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (mixed ^ (mixed >> 31)) % limit
    }
}

fn marked(mark: Option<i64>) -> Option<Metadata> {
    mark.map(|mark| {
        let mut metadata = Metadata::new();
        metadata.set("mark", MetadataValue::Int(mark));
        metadata
    })
}

fn record(collection: &str, id: u64, row: &Row) -> Vec<u8> {
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), collection, id, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::Integer(id as i64), Value::text(row.note.clone())],
        vec!["id".into(), "note".into()],
    ));
    entity.xmax = row.xmax;
    for target in 0..row.references {
        entity.add_cross_ref(CrossRef::new(
            entity.id,
            EntityId::new(1 + target as u64),
            "a",
            RefType::RelatedTo,
        ));
    }
    let version = reddb_file::STORE_VERSION_CURRENT;
    UnifiedStore::serialize_entity_record(&entity, marked(row.mark).as_ref(), version)
}

/// The next action, and what it does to the model.
fn action(random: &mut Random, model: &mut Model, step: u64, references: bool) -> StoreWalAction {
    let names = ["a", "b", "c", "d", "e"];
    let collection = names[random.below(names.len() as u64) as usize].to_string();
    // Old rows, rows that the log brought, and new ones.
    let id = |random: &mut Random| 1 + random.below(SAVED_ROWS + 1_000);
    let row = |random: &mut Random, id: u64| Row {
        note: format!("{step} {id} {}", "x".repeat(random.below(400) as usize)),
        xmax: 0,
        references: usize::from(references && random.below(4) == 0),
        mark: (random.below(4) == 0).then_some(step as i64),
    };
    let write = |model: &mut Model, id: u64, row: Row| {
        let bytes = record(&collection, id, &row);
        let rows = model.entry(collection.clone()).or_default();
        let kept = rows.get(&id).and_then(|old| old.mark);
        let mark = row.mark.or(kept);
        rows.insert(id, Row { mark, ..row });
        bytes
    };
    match random.below(1_000) {
        0..=2 => {
            model.remove(&collection);
            StoreWalAction::DropCollection { name: collection }
        }
        3..=9 => {
            model.entry(collection.clone()).or_default();
            StoreWalAction::CreateCollection { name: collection }
        }
        10..=12 => {
            model.remove(&collection);
            let rows: Vec<_> = (1..50).map(|id| (id, row(random, id))).collect();
            StoreWalAction::RefreshCollection {
                records: rows
                    .into_iter()
                    .map(|(id, row)| write(model, id, Row { mark: None, ..row }))
                    .collect(),
                collection,
            }
        }
        13..=600 => {
            let id = id(random);
            let row = row(random, id);
            StoreWalAction::UpsertEntityRecord {
                record: write(model, id, row),
                collection,
            }
        }
        601..=700 => {
            // The same row can be in one action twice.
            let count = 1 + random.below(60);
            let rows: Vec<_> = (0..count)
                .map(|_| {
                    let id = id(random);
                    (id, row(random, id))
                })
                .collect();
            StoreWalAction::BulkUpsertEntityRecords {
                records: rows
                    .into_iter()
                    .map(|(id, row)| write(model, id, row))
                    .collect(),
                collection,
            }
        }
        701..=850 => {
            let entity_id = id(random);
            if let Some(rows) = model.get_mut(&collection) {
                rows.remove(&entity_id);
            }
            StoreWalAction::DeleteEntityRecord {
                collection,
                entity_id,
            }
        }
        851..=930 => {
            let entity_ids: Vec<u64> = (0..20).map(|_| id(random)).collect();
            if let Some(rows) = model.get_mut(&collection) {
                rows.retain(|id, _| !entity_ids.contains(id));
            }
            StoreWalAction::BulkDeleteEntityRecords {
                collection,
                entity_ids,
            }
        }
        _ => {
            let mut entity_ids: Vec<u64> = (0..20).map(|_| id(random)).collect();
            entity_ids.sort_unstable();
            entity_ids.dedup();
            for id in &entity_ids {
                if let Some(row) = model.get_mut(&collection).and_then(|rows| rows.get_mut(id)) {
                    row.xmax = 1_000_000 + step;
                }
            }
            StoreWalAction::BulkStampXmax {
                collection,
                stamp: 1_000_000 + step,
                branch_epoch: None,
                entity_ids,
            }
        }
    }
}

fn assert_has_the_rows(store: &UnifiedStore, model: &Model, when: &str) {
    let mut names = store.list_collections();
    names.retain(|name| name.len() == 1);
    names.sort();
    assert_eq!(names, model.keys().cloned().collect::<Vec<_>>(), "{when}");
    for (collection, rows) in model {
        let manager = store.get_collection(collection).expect("collection");
        assert_eq!(manager.count(), rows.len(), "{when}: rows of {collection}");
        for id in 1..=SAVED_ROWS + 1_000 {
            let found = manager
                .try_get(EntityId::new(id), usize::MAX)
                .expect("read a row")
                .map(|entity| {
                    let row = entity.data.as_row().expect("row");
                    let Some(Value::Text(note)) = row.get_field("note") else {
                        panic!("{when}: {collection} {id} has no note: {row:?}");
                    };
                    let metadata = manager
                        .try_get_metadata(entity.id, usize::MAX)
                        .expect("read metadata");
                    Row {
                        note: note.to_string(),
                        xmax: entity.xmax,
                        references: entity.cross_refs().len(),
                        mark: metadata.and_then(|metadata| match metadata.get("mark") {
                            Some(MetadataValue::Int(mark)) => Some(*mark),
                            _ => None,
                        }),
                    }
                });
            assert_eq!(
                found.as_ref(),
                rows.get(&id),
                "{when}: row {id} of {collection}"
            );
        }
    }
}

fn a_start_applies(seed: u64, resident_memory_bytes_max: Option<u64>, references: bool) {
    let case = format!("seed {seed}, memory {resident_memory_bytes_max:?}, {references}");
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("log.rdb");
    let config = UnifiedStoreConfig {
        resident_memory_bytes_max,
        durability_mode: DurabilityMode::WalDurableGrouped,
        ..UnifiedStoreConfig::default()
    };
    let mut random = Random(seed);
    let mut model = Model::new();
    let commit = |store: &UnifiedStore, actions: &[StoreWalAction]| {
        let log = store.commit.as_ref().expect("log");
        log.append_actions(actions).expect("write the log");
    };
    {
        // Two starts, so that the first rows are in the saved state.
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("first start");
        for collection in ["a", "b", "c"] {
            let rows = model.entry(collection.to_string()).or_default();
            let mut actions = vec![StoreWalAction::CreateCollection {
                name: collection.to_string(),
            }];
            for id in 1..=SAVED_ROWS {
                let row = Row {
                    note: format!("saved {id}"),
                    xmax: 0,
                    references: usize::from(references && id % 50 == 0),
                    mark: (id % 3 == 0).then_some(id as i64),
                };
                actions.push(StoreWalAction::UpsertEntityRecord {
                    collection: collection.to_string(),
                    record: record(collection, id, &row),
                });
                rows.insert(id, row);
            }
            commit(&store, &actions);
        }
    }
    {
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("second start");
        assert_has_the_rows(&store, &model, &format!("{case}, first log"));
        store.persist().expect("save");
        let mut step = 0;
        while step < 12_000 {
            // Most commits are small. One is larger than a window.
            let count = match step {
                4_000..4_100 => 6_000,
                _ => 1 + random.below(40),
            };
            let actions: Vec<_> = (0..count)
                .map(|_| {
                    step += 1;
                    action(&mut random, &mut model, step, references)
                })
                .collect();
            commit(&store, &actions);
        }
    }
    for start in ["third start", "fourth start"] {
        // The fourth reads the same log, beside what the third saved of it.
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect(start);
        assert_has_the_rows(&store, &model, &format!("{case}, {start}"));
        let waited = MOST_WAITING.get();
        assert!(waited > 0, "{case}: no log was read");
        if let (Some(memory), None) = (resident_memory_bytes_max, ALONE.get()) {
            // A core alone has one small window at a time.
            let most = (memory / WAITING_SHARE).max(2 * 64 * 1024);
            assert!(waited <= most, "{case}: {waited} bytes of log waited");
        }
        if resident_memory_bytes_max.is_some_and(|bytes| bytes < 10_000_000) {
            assert!(
                store.replay_checkpoint_flushes() > 0,
                "{case}: nothing was saved while the log was read"
            );
        }
        if start == "fourth start" {
            store.persist().expect("save after the log");
        }
    }
    let store = UnifiedStore::open_with_config(&path, config).expect("last start");
    assert_has_the_rows(&store, &model, &format!("{case}, saved"));
}

#[test]
fn a_start_applies_the_log_as_step_by_step() {
    for seed in 1..=3 {
        a_start_applies(seed, Some(1024 * 1024 * 1024), false);
    }
}

#[test]
fn a_start_with_little_memory_applies_the_log_as_step_by_step() {
    // By itself it works alone. Then with a thread that reads ahead, also
    // while the start saves.
    a_start_applies(11, Some(1024 * 1024), false);
    ALONE.set(Some(false));
    for seed in 12..=14 {
        a_start_applies(seed, Some(1024 * 1024), false);
    }
}

/// What waits between the thread that reads the log and the start that applies
/// it is a small part of the memory. In a container of 256 MB, 6 MB of log with
/// rows of 20 bytes were enough to end the server.
#[test]
fn the_memory_decides_how_much_log_waits() {
    const MIB: u64 = 1024 * 1024;
    for memory in [1, 64, 107, 200, 202, 256, 400, 768, 4_096, 65_536].map(|mib| mib * MIB) {
        for cores in [1, 2, 4, 64] {
            let room = Room::on(cores, Some(memory));
            if room.alone {
                assert!(cores == 1 || memory < 202 * MIB, "{memory} {cores}");
                assert_eq!(room.window_bytes, 64 * 1024);
                continue;
            }
            // The reader fills a window with commits that are as large as they
            // can be there, while nothing is applied.
            let mut waiting = 0;
            while !is_enough(waiting, room.window_bytes) {
                waiting += 2 * room.window_bytes - 1;
            }
            assert!(
                cores > 1 && waiting <= memory / WAITING_SHARE,
                "{memory} {cores}: {waiting}"
            );
        }
    }
    assert_eq!(Room::on(4, None), Room::on(4, Some(1024 * MIB)));
    assert_eq!(Room::on(4, None).window_bytes, MIB);
}

#[test]
fn a_start_that_keeps_all_rows_in_memory_applies_the_log_as_step_by_step() {
    a_start_applies(21, None, false);
}

#[test]
fn a_start_applies_rows_that_refer_to_each_other_in_the_order_of_the_log() {
    a_start_applies(31, Some(1024 * 1024 * 1024), true);
    ALONE.set(Some(false));
    a_start_applies(32, Some(1024 * 1024), true);
}

/// With one core there is no thread that reads ahead.
#[test]
fn a_start_with_one_core_applies_the_log_as_step_by_step() {
    ALONE.set(Some(true));
    a_start_applies(41, Some(1024 * 1024 * 1024), false);
    a_start_applies(42, Some(1024 * 1024), false);
    a_start_applies(43, Some(1024 * 1024), true);
}

/// The time at which a row ends belongs to its metadata. The log can leave the
/// saved metadata, or replace it.
#[test]
fn a_start_keeps_or_replaces_the_time_at_which_a_saved_row_ends() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("ends.rdb");
    let config = UnifiedStoreConfig {
        resident_memory_bytes_max: Some(1024 * 1024 * 1024),
        durability_mode: DurabilityMode::WalDurableGrouped,
        ..UnifiedStoreConfig::default()
    };
    let row = Row {
        note: "a".into(),
        xmax: 0,
        references: 0,
        mark: Some(7),
    };
    let ends = 4_000_000_000_000;
    {
        let store = UnifiedStore::open_with_config(&path, config.clone()).expect("first start");
        store.create_collection("a").expect("create");
        for id in 1..=2 {
            let (entity, _) = UnifiedStore::deserialize_entity_record(
                &record("a", id, &row),
                store.format_version(),
            )
            .expect("row");
            store.insert("a", entity).expect("insert");
            let mut metadata = Metadata::new();
            metadata.set("_expires_at", MetadataValue::Int(ends));
            store
                .set_metadata("a", EntityId::new(id), metadata)
                .expect("set the end");
        }
        store.persist().expect("save");
        let log = store.commit.as_ref().expect("log");
        for (id, mark) in [(1, None), (2, Some(8))] {
            let row = Row {
                mark,
                ..row.clone()
            };
            log.append_actions(&[StoreWalAction::UpsertEntityRecord {
                collection: "a".into(),
                record: record("a", id, &row),
            }])
            .expect("write the log");
        }
    }
    let store = UnifiedStore::open_with_config(&path, config).expect("second start");
    let manager = store.get_collection("a").expect("collection");
    let deadline = |id| manager.metadata_expiry_deadline(EntityId::new(id));
    assert_eq!(deadline(1), Some(ends as u64), "the log says nothing");
    assert_eq!(deadline(2), None, "the log replaces the metadata");
}
