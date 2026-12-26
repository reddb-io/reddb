use super::RedDBRuntime;
use crate::storage::{EntityData, EntityId, Query, UnifiedEntity};
use crate::RedDBOptions;
use reddb_types::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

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
    for (state, saved, opened_again, changed, resave) in [
        ("in memory", false, false, false, false),
        ("in memory, changed", false, false, true, false),
        ("saved", true, false, false, false),
        ("saved, changed", true, false, true, false),
        ("saved, opened again", true, true, false, false),
        ("saved, opened again, changed", true, true, true, false),
        ("changed, saved again, reopened", true, true, true, true),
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
        if resave {
            runtime.checkpoint().expect("save changed rows");
            drop(runtime);
            runtime = open(&directory);
            for name in case.collections {
                let manager = runtime.db().store().get_collection(name).expect(name);
                assert!(manager.has_backing(), "{state}: {name} missing saved base");
            }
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
            let mut ids: Vec<_> = find(10)
                .into_iter()
                .map(|hit| {
                    assert_eq!(hit.collection, "items");
                    assert_eq!(hit.matched_literal, "FDD-12313");
                    let row = hit.entity.data.as_row().expect("matched table row");
                    assert_eq!(text(row.get_field("name")), "FDD-12313");
                    whole(row.get_field("id"))
                })
                .collect();
            ids.sort_unstable();
            format!("{ids:?}")
        },
        answer: "[1, 3]",
        answer_after_change: "[1, 4, 5]",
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
            let table = table.execute(&store).expect("table");
            let all = Query::all_in("things").execute(&store).expect("all_in");
            let fluent = db.query().collection("things");
            let fluent = fluent.where_prop("color", Value::text("red"));
            let fluent = fluent.execute().expect("query");
            let pair = |entity: &UnifiedEntity| {
                let row = entity.data.as_row().expect("table row");
                (text(row.get_field("name")), text(row.get_field("color")))
            };
            let mut all: Vec<_> = all.matches.iter().map(|hit| pair(&hit.entity)).collect();
            all.sort_unstable();
            let red: Vec<_> = all
                .iter()
                .filter(|(_, color)| color == "red")
                .cloned()
                .collect();
            let mut filtered: Vec<_> = table.matches.iter().map(|hit| pair(&hit.entity)).collect();
            filtered.sort_unstable();
            assert_eq!(filtered, red, "table query");
            let mut filtered: Vec<_> = fluent.items.iter().map(|hit| pair(&hit.entity)).collect();
            filtered.sort_unstable();
            assert_eq!(filtered, red, "fluent query");
            format!("{all:?}")
        },
        answer: r#"[("a", "red"), ("b", "blue"), ("c", "red")]"#,
        answer_after_change: r#"[("a", "red"), ("b", "blue"), ("d", "red"), ("e", "red")]"#,
    });
}

#[test]
fn library_keys_are_found_on_disk() {
    let put = |runtime: &RedDBRuntime, key: &str, value: &str| {
        let db = runtime.db();
        let kv = db.kv("pairs", key, Value::text(value));
        kv.save().expect("key");
    };
    look(Case {
        collections: &["pairs"],
        prepare: &|runtime| {
            put(runtime, "a", "1");
            put(runtime, "b", "2");
            put(runtime, "z", "4");
        },
        change: &|runtime| {
            let db = runtime.db();
            let store = db.store();
            let replacement = Query::kv("pairs")
                .set("b", Value::text("changed"))
                .execute(&store)
                .expect("replace");
            assert_eq!(replacement.matches.len(), 1);
            assert_eq!(db.get_kv("pairs", "b").unwrap().0, Value::text("changed"));
            Query::kv("pairs")
                .delete("a")
                .execute(&store)
                .expect("delete a");
            assert!(db.delete_kv("pairs", "z").expect("delete z"));
            put(runtime, "c", "3");
        },
        ask: &|runtime| {
            let db = runtime.db();
            let store = db.store();
            let list = Query::kv("pairs").list().execute(&store).expect("list");
            let mut found = BTreeMap::new();
            for hit in list.matches {
                let row = hit.entity.data.as_row().expect("key/value row");
                let key = text(row.get_field("key"));
                let value = text(row.get_field("value"));
                assert!(
                    found.insert(key.clone(), value).is_none(),
                    "duplicate key {key}"
                );
            }
            for key in ["a", "b", "c", "z"] {
                let stored = db.try_get_kv("pairs", key).expect("read");
                let built = Query::kv("pairs").get(key).execute(&store).expect("get");
                assert_eq!(
                    built.matches.len(),
                    usize::from(found.contains_key(key)),
                    "{key}"
                );
                assert_eq!(stored.is_some(), found.contains_key(key), "{key}");
                if let Some((value, id)) = stored {
                    let entity = &built.matches[0].entity;
                    assert_eq!(entity.id, id);
                    let row = entity.data.as_row().expect("key/value row");
                    assert_eq!(text(row.get_field("key")), key);
                    assert_eq!(row.get_field("value"), Some(&value));
                    assert_eq!(text(Some(&value)), found[key]);
                }
            }
            format!("{found:?}")
        },
        answer: r#"{"a": "1", "b": "2", "z": "4"}"#,
        answer_after_change: r#"{"b": "changed", "c": "3"}"#,
    });
}

fn direction(n: usize) -> Vec<f32> {
    let angle = n as f32 * 0.01;
    vec![angle.cos(), angle.sin()]
}

fn add_vector(runtime: &RedDBRuntime, name: &str, n: usize) -> EntityId {
    let db = runtime.db();
    let vector = db.vector("points").dense(direction(n)).content(name);
    vector.save().expect("vector")
}

fn vector_name(entity: &UnifiedEntity) -> String {
    match &entity.data {
        EntityData::Vector(vector) => vector.content.clone().unwrap_or_default(),
        other => format!("{other:?}"),
    }
}

#[test]
fn library_vector_search_reads_vectors_on_disk() {
    for count in [10, 150] {
        let confirmed = std::cell::RefCell::new(BTreeMap::new());
        look(Case {
            collections: &["points"],
            prepare: &|runtime| {
                let mut confirmed = confirmed.borrow_mut();
                confirmed.clear();
                for n in 0..count {
                    let name = format!("v{n}");
                    let id = add_vector(runtime, &name, n);
                    assert!(confirmed.insert(name, (id, n)).is_none());
                }
            },
            change: &|runtime| {
                let prior = runtime
                    .db()
                    .try_similar("points", &direction(7), 2)
                    .expect("warm index");
                assert_eq!(vector_name(&prior[0].entity), "v7");
                let (id, _) = confirmed.borrow_mut().remove("v7").unwrap();
                assert_eq!(prior[0].entity.id, id);
                assert!(runtime
                    .db()
                    .store()
                    .delete("points", id)
                    .expect("delete v7"));
                let id = add_vector(runtime, "new", 7);
                confirmed.borrow_mut().insert("new".to_owned(), (id, 7));
            },
            ask: &|runtime| {
                let db = runtime.db();
                let confirmed = confirmed.borrow();
                let mut seen = HashSet::new();
                for entity in rows(runtime, "points") {
                    let name = vector_name(&entity);
                    let (id, n) = confirmed[&name];
                    assert_eq!(entity.id, id, "{name}");
                    assert!(seen.insert(name.clone()), "duplicate vector {name}");
                    let EntityData::Vector(vector) = &entity.data else {
                        panic!("expected a vector")
                    };
                    assert_eq!(vector.dense, direction(n), "{name}");
                }
                assert_eq!(seen.len(), confirmed.len());
                let wanted = direction(7);
                let similar = db.try_similar("points", &wanted, 2).expect("search");
                assert_eq!(similar.len(), 2);
                assert_ne!(similar[0].entity.id, similar[1].entity.id);
                for hit in &similar {
                    assert_eq!(hit.entity.id, confirmed[&vector_name(&hit.entity)].0);
                }
                let similar = &similar[..1];
                let rag = crate::storage::query::rag::UnifiedStoreAdapter::new(db.store());
                let top = rag
                    .vector_search(&wanted, Some(&["points"]), 1, None)
                    .expect("RAG search");
                assert_eq!(top.entities.len(), 1);
                assert_eq!(top.entities[0].entity.id, similar[0].entity.id);
                assert_eq!(
                    vector_name(&top.entities[0].entity),
                    vector_name(&similar[0].entity)
                );
                let similar = similar.iter().map(|hit| vector_name(&hit.entity));
                let built = Query::similar_to(&wanted, 1)
                    .in_collection("points")
                    .execute(&db.store())
                    .expect("similar_to");
                let built = built.matches.iter().map(|hit| vector_name(&hit.entity));
                let fluent = db
                    .query()
                    .collection("points")
                    .similar_to(wanted.clone(), 0.0)
                    .limit(1)
                    .execute()
                    .expect("query");
                let fluent = fluent.items.iter().map(|hit| vector_name(&hit.entity));
                format!(
                    "similar {:?}, similar_to {:?}, query {:?}",
                    similar.collect::<Vec<_>>(),
                    built.collect::<Vec<_>>(),
                    fluent.collect::<Vec<_>>()
                )
            },
            answer: r#"similar ["v7"], similar_to ["v7"], query ["v7"]"#,
            answer_after_change: r#"similar ["new"], similar_to ["new"], query ["new"]"#,
        });
    }
}

fn whole(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => i64::try_from(*n).expect("integer in range"),
        other => panic!("not a number: {other:?}"),
    }
}

#[test]
fn log_retention_removes_entries_on_disk() {
    use crate::log::store::{LogCollection, LogCollectionConfig, LogRetention};
    let log = |runtime: &RedDBRuntime| {
        let mut config = LogCollectionConfig::new("app_log");
        config.retention = LogRetention::MaxEntries(3);
        config.batch_size = 1;
        LogCollection::new(runtime.db().store().clone(), config)
    };
    let confirmed = std::cell::RefCell::new(Vec::new());
    let append = |runtime: &RedDBRuntime, numbers: std::ops::Range<i64>| {
        let log = log(runtime);
        for number in numbers {
            let id = log
                .append_checked(HashMap::from([("n".into(), Value::Integer(number))]))
                .expect("confirmed append");
            let mut confirmed = confirmed.borrow_mut();
            assert!(confirmed.last().is_none_or(|&(last, _)| last < id.raw()));
            confirmed.push((id.raw(), number));
        }
    };
    look(Case {
        collections: &["app_log"],
        prepare: &|runtime| {
            confirmed.borrow_mut().clear();
            append(runtime, 0..5);
        },
        change: &|runtime| {
            append(runtime, 5..7);
            assert_eq!(
                log(runtime)
                    .try_apply_retention()
                    .expect("expire mixed rows"),
                4
            );
        },
        ask: &|runtime| {
            let log = log(runtime);
            let removed = log.try_apply_retention().expect("retention");
            assert_eq!(log.try_apply_retention().expect("idempotent"), 0);
            let left = log.try_recent(100).expect("read retained entries");
            let actual: Vec<_> = left
                .iter()
                .map(|entry| (entry.id.raw(), whole(entry.fields.get("n"))))
                .collect();
            let expected: Vec<_> = confirmed.borrow().iter().rev().take(3).copied().collect();
            assert_eq!(actual, expected);
            let left = left.iter().map(|entry| whole(entry.fields.get("n")));
            format!("{removed} removed, left {:?}", left.collect::<Vec<_>>())
        },
        answer: "2 removed, left [4, 3, 2]",
        answer_after_change: "0 removed, left [6, 5, 4]",
    });
}

fn items(runtime: &RedDBRuntime) {
    run(runtime, "CREATE TABLE items (id INTEGER, name TEXT)");
    run(
        runtime,
        "INSERT INTO items (id, name) VALUES (1, 'red'), (2, 'blue'), (3, 'red'), (4, 'red')",
    );
}

#[test]
fn the_number_of_a_row_finds_its_version_on_disk() {
    let first = std::cell::Cell::new(EntityId::new(0));
    look(Case {
        collections: &["items"],
        prepare: &|runtime| {
            items(runtime);
            let rows = rows(runtime, "items");
            let first_row = rows
                .iter()
                .find(|entity| {
                    let row = entity.data.as_row().unwrap();
                    whole(row.get_field("id").or_else(|| row.columns.first())) == 1
                })
                .expect("row with id 1");
            first.set(first_row.logical_id());
            run(runtime, "UPDATE items SET name = 'second' WHERE id = 1");
        },
        change: &|runtime| run(runtime, "UPDATE items SET name = 'third' WHERE id = 1"),
        ask: &|runtime| {
            let policy = crate::catalog::EmbedPolicy {
                fields: vec!["name".into()],
                provider: "local".into(),
                model: String::new(),
            };
            // An empty model reaches local input validation without installing a global backend.
            let error = runtime
                .enrich_row_embedding("items", first.get().raw(), &policy)
                .expect_err("saved text must reach the embedding provider");
            assert!(
                error.to_string().contains("model' field cannot be empty"),
                "{error}"
            );
            let store = runtime.db().store();
            let row = store.get_table_row_by_logical_id("items", first.get());
            let Some(row) = row else {
                return "no row".into();
            };
            assert_eq!(row.logical_id(), first.get());
            let row = row.data.as_row().expect("a table row");
            assert_eq!(
                whole(row.get_field("id").or_else(|| row.columns.first())),
                1
            );
            let value = text(row.get_field("name").or_else(|| row.columns.get(1)));
            let mut visible: Vec<_> = rows(runtime, "items")
                .iter()
                .map(|entity| {
                    let row = entity.data.as_row().unwrap();
                    let id = whole(row.get_field("id").or_else(|| row.columns.first()));
                    let name = text(row.get_field("name").or_else(|| row.columns.get(1)));
                    (id, name)
                })
                .collect();
            visible.sort_unstable();
            assert_eq!(
                visible,
                [
                    (1, value.clone()),
                    (2, "blue".into()),
                    (3, "red".into()),
                    (4, "red".into())
                ]
            );
            value
        },
        answer: "second",
        answer_after_change: "third",
    });
}
