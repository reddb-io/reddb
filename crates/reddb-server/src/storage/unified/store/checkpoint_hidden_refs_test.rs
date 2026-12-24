//! A graph record whose transaction has not committed stays out of a
//! checkpoint, and so does every reference to it.
use super::{EntityId, RefType, UnifiedStore};
use crate::runtime::mvcc::set_current_connection_id;
use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
use std::path::Path;

const WRITER: u64 = 1;
const OTHER: u64 = 2;

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path.to_owned())
            .with_bounded_disk_residency(true)
            .with_memory_budget(256 * 1024 * 1024)
            .with_durability_mode(DurabilityMode::Strict),
    )
    .expect("open")
}

fn run(db: &RedDBRuntime, connection: u64, sql: &str) {
    set_current_connection_id(connection);
    db.execute_query(sql)
        .unwrap_or_else(|error| panic!("{error}: {sql}"));
    set_current_connection_id(WRITER);
}

fn ids(store: &UnifiedStore, collection: &str) -> Vec<EntityId> {
    let mut ids = Vec::new();
    store
        .get_collection(collection)
        .expect("collection")
        .try_for_each_entity(usize::MAX, |entity| {
            ids.push(entity.id);
            true
        })
        .expect("scan");
    ids
}

/// The targets the last checkpoint published for `row` of `links`.
fn published_targets(store: &UnifiedStore, row: EntityId) -> Vec<EntityId> {
    let bytes = store.btree_indices.read()["links"]
        .get(&row.raw().to_be_bytes())
        .expect("read published row")
        .expect("published row");
    let (entity, _) = UnifiedStore::deserialize_entity_record(&bytes, store.format_version())
        .expect("decode published row");
    entity
        .cross_refs()
        .iter()
        .map(|reference| reference.target)
        .collect()
}

/// Checkpoint, and return the collections it copied whole.
fn checkpoint(db: &RedDBRuntime) -> Vec<String> {
    super::take_republished_collections();
    db.checkpoint().expect("checkpoint");
    super::take_republished_collections()
        .iter()
        .filter_map(|entry| entry.split(':').next().map(str::to_owned))
        .collect()
}

#[test]
fn a_hidden_node_costs_a_copy_only_of_the_collection_that_references_it() {
    for commits in [true, false] {
        let directory = tempfile::tempdir().expect("temporary database");
        let path = directory.path().join("hidden-refs.rdb");
        let db = open(&path);
        run(&db, WRITER, "CREATE TABLE quiet (v INTEGER)");
        run(&db, WRITER, "CREATE TABLE links (v INTEGER)");
        run(&db, WRITER, "CREATE GRAPH g");
        run(&db, WRITER, "INSERT INTO quiet (v) VALUES (1), (2), (3)");
        run(&db, WRITER, "INSERT INTO links (v) VALUES (7)");
        checkpoint(&db);
        checkpoint(&db);

        let store = db.db().store();
        // Only a row in memory takes a reference, and the first one has left it.
        run(&db, WRITER, "INSERT INTO links (v) VALUES (8)");
        let row = *ids(&store, "links").iter().max().expect("new row");
        run(&db, OTHER, "BEGIN");
        run(
            &db,
            OTHER,
            "INSERT INTO g NODE (label, node_type) VALUES ('open', 'Service')",
        );
        let node = ids(&store, "g")[0];
        store
            .add_cross_ref("links", row, "g", node, RefType::RelatedTo, 1.0)
            .expect("reference the open node");

        let copied = checkpoint(&db);
        assert!(copied.contains(&"links".to_owned()), "{copied:?}");
        assert!(!copied.contains(&"quiet".to_owned()), "{copied:?}");
        assert_eq!(published_targets(&store, row), Vec::<EntityId>::new());

        run(&db, OTHER, if commits { "COMMIT" } else { "ROLLBACK" });
        let copied = checkpoint(&db);
        assert!(!copied.contains(&"quiet".to_owned()), "{copied:?}");
        let visible = if commits { vec![node] } else { Vec::new() };
        assert_eq!(published_targets(&store, row), visible);

        drop(store);
        drop(db);
        let db = open(&path);
        let store = db.db().store();
        assert_eq!(published_targets(&store, row), visible);
        assert_eq!(ids(&store, "quiet").len(), 3);
        assert_eq!(ids(&store, "g").len(), visible.len());
        let targets: Vec<EntityId> = store
            .get_refs_from(row)
            .into_iter()
            .map(|(target, _, _)| target)
            .collect();
        assert_eq!(targets, visible);
    }
}
