use crate::runtime_ext::{exec, rt};
#[path = "../../support/mod.rs"]
mod support;

use reddb::application::ExecuteQueryInput;
use reddb::storage::{EntityKind, StorageDeployPreset};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use support::{checkpoint_and_reopen, PersistentDbPath};

fn uint(result: &reddb::runtime::RuntimeQueryResult, column: &str) -> u64 {
    match result.result.records[0].get(column) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) if *value >= 0 => *value as u64,
        other => panic!("{column} {other:?}"),
    }
}

fn bools(result: &reddb::runtime::RuntimeQueryResult, column: &str) -> Vec<bool> {
    result
        .result
        .records
        .iter()
        .map(|record| match record.get(column) {
            Some(Value::Boolean(value)) => *value,
            other => panic!("{column} {other:?}"),
        })
        .collect()
}

#[test]
fn test_tree_lifecycle_rebalance_and_delete_subtree() {
    let path = PersistentDbPath::new("tree_lifecycle");
    let rt = path.open_runtime();
    let created = exec(
        &rt,
        "CREATE TREE org IN forest ROOT LABEL company TYPE root PROPERTIES {name: 'Acme'} MAX_CHILDREN 2",
    );
    let root_id = uint(&created, "root_id");
    let a = exec(
        &rt,
        &format!(
            "TREE INSERT INTO forest.org PARENT {root_id} LABEL team TYPE branch PROPERTIES {{name: 'A'}}"
        ),
    );
    let a_id = uint(&a, "node_id");
    let b = exec(
        &rt,
        &format!(
            "TREE INSERT INTO forest.org PARENT {a_id} LABEL squad TYPE branch PROPERTIES {{name: 'B'}}"
        ),
    );
    let b_id = uint(&b, "node_id");
    let _c = exec(
        &rt,
        &format!(
            "TREE INSERT INTO forest.org PARENT {b_id} LABEL leaf TYPE member PROPERTIES {{name: 'C'}}"
        ),
    );
    let valid_before = exec(&rt, "TREE VALIDATE forest.org");
    assert_eq!(bools(&valid_before, "ok"), vec![true]);
    let dry_run = exec(&rt, "TREE REBALANCE forest.org DRY RUN");
    assert!(bools(&dry_run, "changed")
        .into_iter()
        .any(|changed| changed));
    let applied = exec(&rt, "TREE REBALANCE forest.org");
    assert!(bools(&applied, "changed")
        .into_iter()
        .any(|changed| changed));
    let valid_after = exec(&rt, "TREE VALIDATE forest.org");
    assert_eq!(bools(&valid_after, "ok"), vec![true]);
    exec(&rt, &format!("TREE DELETE forest.org NODE {a_id}"));
    let valid_after_delete = exec(&rt, "TREE VALIDATE forest.org");
    assert_eq!(bools(&valid_after_delete, "ok"), vec![true]);
}

#[test]
fn test_tree_definition_survives_reopen() {
    let path = PersistentDbPath::new("tree_reopen");
    let rt = path.open_runtime();
    let created = exec(
        &rt,
        "CREATE TREE org IN forest ROOT LABEL company TYPE root PROPERTIES {name: 'Acme'} MAX_CHILDREN 3",
    );
    let root_id = uint(&created, "root_id");
    exec(
        &rt,
        &format!(
            "TREE INSERT INTO forest.org PARENT {root_id} LABEL team TYPE branch PROPERTIES {{name: 'A'}}"
        ),
    );
    let reopened = checkpoint_and_reopen(&path, rt);
    let valid = exec(&reopened, "TREE VALIDATE forest.org");
    assert_eq!(bools(&valid, "ok"), vec![true]);
    let inserted = exec(
        &reopened,
        &format!(
            "TREE INSERT INTO forest.org PARENT {root_id} LABEL team TYPE branch PROPERTIES {{name: 'B'}}"
        ),
    );
    assert!(uint(&inserted, "node_id") > root_id);
}

fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).expect("") {
        let entry = entry.expect("");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            std::fs::create_dir_all(&target).expect("");
            copy_folder(&entry.path(), &target);
        } else if !entry.file_name().to_string_lossy().ends_with(".lock") {
            std::fs::copy(entry.path(), target).expect("");
        }
    }
}

#[test]
fn a_tree_works_after_a_restart() {
    const TEAMS: u64 = 4;
    const MEMBERS: u64 = 4;
    let open = |preset: Option<StorageDeployPreset>, folder: &std::path::Path| {
        let mut options = RedDBOptions::persistent(folder.join("data.rdb"));
        if let Some(preset) = preset {
            options = options.with_storage_profile(preset.selection()).expect("");
        }
        RedDBRuntime::with_options(options).expect("")
    };
    let is_valid = |rt: &RedDBRuntime, when: &str| {
        let answer = exec(rt, "TREE VALIDATE forest.org");
        let records = &answer.result.records;
        assert_eq!(bools(&answer, "ok"), [true], "{when}: {records:?}");
    };
    let count = |rt: &RedDBRuntime| {
        let (mut nodes, mut edges) = (0_u64, 0_u64);
        rt.db()
            .store()
            .get_collection("forest")
            .expect("")
            .try_for_each_entity(usize::MAX, |entity| {
                match entity.kind {
                    _ if entity.xmax != 0 => {}
                    EntityKind::GraphNode(_) => nodes += 1,
                    EntityKind::GraphEdge(_) => edges += 1,
                    _ => {}
                }
                true
            })
            .expect("");
        (nodes, edges)
    };
    let insert = |rt: &RedDBRuntime, parent: u64, label: &str| {
        let sql = format!("TREE INSERT INTO forest.org PARENT {parent} LABEL {label}");
        uint(&exec(rt, &sql), "node_id")
    };
    for preset in [
        None,
        Some(StorageDeployPreset::Embedded),
        Some(StorageDeployPreset::Serverless),
    ] {
        let directory = tempfile::tempdir().expect("");
        let [live, crashed] = ["live", "crashed"].map(|name| {
            let folder = directory.path().join(name);
            std::fs::create_dir(&folder).expect("");
            folder
        });
        let rt = open(preset, &live);
        let create = "CREATE TREE org IN forest ROOT LABEL company MAX_CHILDREN 25";
        let root = uint(&exec(&rt, create), "root_id");
        let teams: Vec<u64> = (0..TEAMS).map(|_| insert(&rt, root, "team")).collect();
        for team in &teams {
            for _ in 0..MEMBERS {
                insert(&rt, *team, "member");
            }
        }
        exec(
            &rt,
            "INSERT INTO forest NODE (label, node_type) VALUES ('other', 'Host')",
        );
        let whole = (1 + TEAMS + TEAMS * MEMBERS + 1, TEAMS + TEAMS * MEMBERS);
        assert_eq!(count(&rt), whole);
        rt.checkpoint().expect("");
        copy_folder(&live, &crashed);
        drop(rt);
        for folder in [&live, &crashed] {
            let when = format!("{preset:?} {}", folder.display());
            let rt = open(preset, folder);
            is_valid(&rt, &when);
            assert_eq!(count(&rt), whole);
            let added = insert(&rt, teams[0], "member");
            exec(
                &rt,
                &format!("TREE MOVE forest.org NODE {added} TO PARENT {}", teams[1]),
            );
            is_valid(&rt, &when);
            exec(&rt, &format!("TREE DELETE forest.org NODE {}", teams[1]));
            is_valid(&rt, &when);
            let left = 1 + MEMBERS;
            assert_eq!(count(&rt), (whole.0 - left, whole.1 - left));
            rt.checkpoint().expect("");
            drop(rt);
            let rt = open(preset, folder);
            is_valid(&rt, &when);
            exec(&rt, "DROP TREE org IN forest");
            assert_eq!(count(&rt), (1, 0));
        }
    }
}

#[test]
fn test_generic_edge_insert_rejects_reserved_tree_label() {
    let rt = rt();
    exec(
        &rt,
        "INSERT INTO forest NODE (label, node_type) VALUES ('left', 'Host')",
    );
    exec(
        &rt,
        "INSERT INTO forest NODE (label, node_type) VALUES ('right', 'Host')",
    );
    let ids: Vec<u64> = rt
        .db()
        .store()
        .get_collection("forest")
        .expect("")
        .query_all(|entity| matches!(entity.kind, EntityKind::GraphNode(_)))
        .into_iter()
        .map(|entity| entity.id.raw())
        .collect();
    assert_eq!(ids.len(), 2);
    let err = &rt
        .execute(ExecuteQueryInput {
            query: format!(
                "INSERT INTO forest EDGE (label, from, to, weight) VALUES ('TREE_CHILD', {}, {}, 1.0)",
                ids[0], ids[1]
            ),
        })
        .expect_err("generic edge insert must reject reserved tree label");
    assert!(err.to_string().contains("reserved for managed trees"));
}
