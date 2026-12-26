use super::RedDBRuntime;
use crate::storage::{Query, UnifiedEntity};
use crate::RedDBOptions;
use reddb_types::Value;
use std::collections::{HashMap, HashSet};

struct Case<'a> {
    /// The collections that must be on disk after a checkpoint.
    collections: &'a [&'a str],
    prepare: &'a dyn Fn(&RedDBRuntime),
    /// Changes and removes rows, and adds some.
    change: &'a dyn Fn(&RedDBRuntime),
    /// Sees the rows as `prepare` or `change` left them. It may write.
    ask: &'a dyn Fn(&RedDBRuntime) -> String,
    answer: &'a str,
    answer_after_change: &'a str,
}

fn open(directory: &tempfile::TempDir) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("rows.rdb"))
        .with_bounded_disk_residency(true)
        .with_auto_checkpoint(0);
    RedDBRuntime::with_options(options).expect("runtime")
}

fn look(case: Case<'_>) {
    let mut wrong = false;
    let mut table = String::new();
    for (state, saved, opened_again, changed) in [
        ("in memory", false, false, false),
        ("in memory, changed", false, false, true),
        ("saved", true, false, false),
        ("saved, changed", true, false, true),
        ("saved, opened again", true, true, false),
        ("saved, opened again, changed", true, true, true),
    ] {
        let directory = tempfile::tempdir().expect("directory");
        let mut runtime = open(&directory);
        (case.prepare)(&runtime);
        if saved {
            runtime.checkpoint().expect("checkpoint");
        }
        if opened_again {
            drop(runtime);
            runtime = open(&directory);
        }
        for name in case.collections {
            let manager = runtime.db().store().get_collection(name).expect(name);
            assert_eq!(manager.has_backing(), saved, "{state}: {name} on disk");
        }
        if changed {
            (case.change)(&runtime);
        }
        let right = if changed {
            case.answer_after_change
        } else {
            case.answer
        };
        let answer = (case.ask)(&runtime);
        let mark = if answer == right { "ok   " } else { "WRONG" };
        wrong |= answer != right;
        table += &format!("\n{mark} {state}: {answer} (right: {right})");
    }
    assert!(!wrong, "{table}");
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn text(value: Option<&Value>) -> String {
    match value {
        Some(Value::Text(text)) => text.to_string(),
        other => format!("{other:?}"),
    }
}

/// All rows of a collection, from disk and memory.
fn rows(runtime: &RedDBRuntime, collection: &str) -> Vec<UnifiedEntity> {
    let mut rows = Vec::new();
    if let Some(manager) = runtime.db().store().get_collection(collection) {
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                if entity.xmax == 0 {
                    rows.push(entity.clone());
                }
                true
            })
            .expect("read the collection");
    }
    rows
}

fn remove(runtime: &RedDBRuntime, collection: &str, wanted: impl Fn(&UnifiedEntity) -> bool) {
    let old = rows(runtime, collection).into_iter().find(wanted);
    let id = old.expect("the row to remove").id;
    let removed = runtime.db().store().delete(collection, id);
    assert!(removed.expect("delete"));
}
#[test]
fn ask_finds_rows_on_disk() {
    use super::ask_pipeline::{try_filter_values, CandidateCollections, TokenSet};
    look(Case {
        collections: &["items"],
        prepare: &|runtime| {
            run(runtime, "CREATE TABLE items (id INTEGER, name TEXT)");
            run(
                runtime,
                "INSERT INTO items (id, name) VALUES (1, 'FDD-12313'), (2, 'other'), (3, 'FDD-12313')",
            );
        },
        change: &|runtime| {
            run(runtime, "DELETE FROM items WHERE id = 3");
            run(
                runtime,
                "INSERT INTO items (id, name) VALUES (4, 'FDD-12313'), (5, 'FDD-12313')",
            );
        },
        ask: &|runtime| {
            let scope = super::statement_frame::EffectiveScope {
                captured_snapshot: None,
                tenant: None,
                identity: None,
                auth_principal: None,
                snapshot: runtime.current_snapshot(),
                visible_collections: Some(HashSet::from(["items".to_string()])),
            };
            let candidates = CandidateCollections {
                collections: vec!["items".to_string()],
                columns_by_collection: HashMap::from([(
                    "items".to_string(),
                    vec!["name".to_string()],
                )]),
            };
            let tokens = TokenSet {
                keywords: Vec::new(),
                literals: vec!["FDD-12313".to_string()],
            };
            let find = |limit| {
                try_filter_values(runtime, &scope, &candidates, &tokens, limit).expect("ASK")
            };
            assert!(find(0).is_empty());
            assert_eq!(find(1).len(), 1);
            let found = find(10);
            format!("{} rows", found.len())
        },
        answer: "2 rows",
        answer_after_change: "3 rows",
    });
}
#[test]
fn library_queries_read_rows_on_disk() {
    let add = |runtime: &RedDBRuntime, name: &str, color: &str| {
        let row = vec![("name", Value::text(name)), ("color", Value::text(color))];
        runtime.db().row("things", row).save().expect("row");
    };
    look(Case {
        collections: &["things"],
        prepare: &|runtime| {
            for (name, color) in [("a", "red"), ("b", "blue"), ("c", "red")] {
                add(runtime, name, color);
            }
        },
        change: &|runtime| {
            remove(runtime, "things", |entity| {
                let row = entity.data.as_row().expect("a row");
                text(row.get_field("name")) == "c"
            });
            add(runtime, "d", "red");
            add(runtime, "e", "red");
        },
        ask: &|runtime| {
            let db = runtime.db();
            let store = db.store();
            let table = Query::table("things").where_("color").equals("red");
            let table = table.execute(&store).expect("table").matches.len();
            let all = Query::all_in("things").execute(&store).expect("all_in");
            let all = all.matches.len();
            let fluent = db.query().collection("things");
            let fluent = fluent.where_prop("color", Value::text("red"));
            let fluent = fluent.execute().expect("query").items.len();
            format!("table {table}, all_in {all}, query {fluent}")
        },
        answer: "table 2, all_in 3, query 2",
        answer_after_change: "table 3, all_in 4, query 3",
    });
}
