#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use std::path::{Path, PathBuf};

fn meta_shadow_path(data: &Path) -> PathBuf {
    let mut p = data.to_path_buf().into_os_string();
    p.push("-meta");
    PathBuf::from(p)
}

fn pager_meta_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("production HA profile should expose pager metadata")
}

#[test]
fn folded_meta_skips_meta_shadow_and_data_round_trips() {
    let db = support::temp_db_file("fold_on");
    let path = db.path();

    {
        let rt =
            RedDBRuntime::with_options(pager_meta_options(path)).expect("persistent runtime opens");
        rt.execute_query("CREATE TABLE fold_on_a (name TEXT)")
            .expect("ddl");
        rt.execute_query("INSERT INTO fold_on_a (name) VALUES ('alpha')")
            .expect("insert");
        rt.checkpoint().expect("flush");
    }

    let shadow = meta_shadow_path(path);
    assert!(
        !shadow.exists(),
        "<data>-meta shadow must never be written: {shadow:?}",
    );

    {
        let rt = RedDBRuntime::with_options(pager_meta_options(path))
            .expect("persistent runtime reopens");
        let _ = rt
            .execute_query("SELECT name FROM fold_on_a")
            .expect("select");
    }
}

#[test]
fn massive_catalog_forces_meta_overflow_chain() {
    let db = support::temp_db_file("fold_overflow");
    let path = db.path();

    const COLLECTIONS: usize = 200;
    let names: Vec<String> = (0..COLLECTIONS)
        .map(|i| format!("collection_with_a_padded_name_{i:05}"))
        .collect();

    {
        let rt =
            RedDBRuntime::with_options(pager_meta_options(path)).expect("persistent runtime opens");
        for name in &names {
            rt.execute_query(&format!("CREATE TABLE {name} (id INTEGER)"))
                .expect("ddl");
        }
        rt.checkpoint().expect("flush");
    }

    {
        let rt = RedDBRuntime::with_options(pager_meta_options(path))
            .expect("persistent runtime reopens");
        for name in &names {
            let _ = rt
                .execute_query(&format!("SELECT * FROM {name}"))
                .unwrap_or_else(|e| panic!("collection {name} missing after reopen: {e}"));
        }
    }
}

#[test]
fn freelist_trunk_chain_handles_many_pages() {
    use reddb::storage::engine::freelist::{FreeList, FREE_IDS_PER_TRUNK};
    use reddb::storage::engine::page::PageType;

    let total = FREE_IDS_PER_TRUNK * 3 + 7;

    let mut fl = FreeList::new();
    for i in 0..total {
        fl.free(i as u32);
    }
    assert_eq!(fl.total_free() as usize, total);

    let mut next_trunk_id = 1_000_000u32;
    let trunks = fl.flush_to_trunks(0, || {
        let id = next_trunk_id;
        next_trunk_id += 1;
        id
    });
    assert!(
        trunks.len() >= 3,
        "expected at least 3 trunk pages, got {}",
        trunks.len()
    );
    for trunk in &trunks {
        assert_eq!(trunk.page_type().unwrap(), PageType::FreelistTrunk);
    }

    let head = fl.trunk_head();
    let by_id: std::collections::HashMap<u32, _> =
        trunks.iter().map(|t| (t.page_id(), t.clone())).collect();
    let mut reload = FreeList::from_header(head, 0);
    let mut cur = head;
    let mut seen = std::collections::HashSet::new();
    while cur != 0 {
        assert!(seen.insert(cur), "trunk chain cycle at {cur}");
        let page = by_id.get(&cur).expect("trunk reachable in chain");
        match reload.load_from_trunk(page).expect("load trunk") {
            Some(next) => cur = next,
            None => break,
        }
    }
    assert!(
        reload.total_free() as usize >= total,
        "reloaded freelist lost ids: {} < {}",
        reload.total_free(),
        total
    );
}
