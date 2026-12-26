//! Every statement and library call answers the same, wherever the rows are:
//! in memory, on disk, or on disk with newer changes in memory.
//!
//! One test per call. Each one writes down the right answer first, and then
//! asks in every state. The message of a failed test lists all its states.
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

fn whole(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("not a number: {other:?}"),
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

fn items(runtime: &RedDBRuntime) {
    run(runtime, "CREATE TABLE items (id INTEGER, name TEXT)");
    run(
        runtime,
        "INSERT INTO items (id, name) VALUES (1, 'red'), (2, 'blue'), (3, 'red'), (4, 'red')",
    );
}

/// Leaves the rows 1, 3 and 5 with the name `red`.
fn change_items(runtime: &RedDBRuntime) {
    run(runtime, "DELETE FROM items WHERE id = 4");
    run(runtime, "UPDATE items SET name = 'green' WHERE id = 2");
    run(runtime, "INSERT INTO items (id, name) VALUES (5, 'red')");
}

/// The way that is known to be right. It shows that the states are real.
#[test]
fn select_reads_rows_on_disk() {
    look(Case {
        collections: &["items"],
        prepare: &items,
        change: &change_items,
        ask: &|runtime| {
            let answer = runtime
                .execute_query("SELECT id FROM items WHERE name = 'red' ORDER BY id")
                .expect("select");
            let ids = answer.result.records.iter().map(|row| whole(row.get("id")));
            format!("{:?}", ids.collect::<Vec<_>>())
        },
        answer: "[1, 3, 4]",
        answer_after_change: "[1, 3, 5]",
    });
}

fn backfill(runtime: &RedDBRuntime) -> String {
    let answer = runtime
        .execute_query("EVENTS BACKFILL items TO audit")
        .expect("backfill");
    let record = &answer.result.records[0];
    ["matched", "enqueued", "skipped"]
        .map(|name| format!("{name} {}", whole(record.get(name))))
        .join(", ")
}

/// B-362.
#[test]
fn events_backfill_reads_rows_on_disk() {
    look(Case {
        collections: &["items"],
        prepare: &|runtime| {
            items(runtime);
            run(runtime, "ALTER TABLE items ENABLE EVENTS TO audit");
        },
        change: &change_items,
        ask: &backfill,
        answer: "matched 4, enqueued 4, skipped 0",
        answer_after_change: "matched 4, enqueued 4, skipped 0",
    });
}

/// B-362, its second half: the events that are already in the queue.
#[test]
fn events_backfill_knows_events_on_disk() {
    look(Case {
        collections: &["items", "audit"],
        prepare: &|runtime| {
            items(runtime);
            run(runtime, "ALTER TABLE items ENABLE EVENTS TO audit");
            backfill(runtime);
        },
        change: &|runtime| {
            run(runtime, "DELETE FROM items WHERE id = 4");
            run(runtime, "INSERT INTO items (id, name) VALUES (5, 'red')");
        },
        ask: &backfill,
        answer: "matched 4, enqueued 0, skipped 4",
        answer_after_change: "matched 4, enqueued 1, skipped 3",
    });
}

#[derive(Clone, PartialEq, prost::Message)]
struct Write {
    #[prost(message, repeated, tag = "1")]
    series: Vec<Series>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Series {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<Label>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<Sample>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Label {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Sample {
    #[prost(double, tag = "1")]
    value: f64,
    #[prost(int64, tag = "2")]
    timestamp: i64,
}

const HOUR_MS: i64 = 3_600_000;

/// The start of a full hour, `ago` hours before this one.
fn hour(ago: i64) -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    (now / HOUR_MS - ago) * HOUR_MS
}

/// One request of the metrics endpoint, with one point per (time, value).
fn write_points(runtime: &RedDBRuntime, points: &[(i64, f64)]) {
    let samples = points.iter().map(|(timestamp, value)| Sample {
        value: *value,
        timestamp: *timestamp,
    });
    let request = Write {
        series: vec![Series {
            labels: vec![Label {
                name: "__name__".into(),
                value: "requests".into(),
            }],
            samples: samples.collect(),
        }],
    };
    let body = prost::Message::encode_to_vec(&request);
    let write = reddb_grpc_proto::supervisor::ClusterMetricsWrite {
        tenant: "default".into(),
        namespace: "default".into(),
        snappy_write_request: snap::raw::Encoder::new()
            .compress_vec(&body)
            .expect("compress"),
    };
    runtime
        .insert_cluster_metrics("sre", write)
        .expect("write the points");
}

/// The values of all points, oldest first.
fn point_values(runtime: &RedDBRuntime, collection: &str) -> String {
    let rows = rows(runtime, collection);
    let mut points: Vec<_> = rows
        .iter()
        .filter_map(|entity| match &entity.data {
            EntityData::TimeSeries(point) => Some((point.timestamp_ns, point.value)),
            _ => None,
        })
        .collect();
    points.sort_by(|a, b| a.partial_cmp(b).expect("finite values"));
    let values: Vec<_> = points.iter().map(|(_, value)| value).collect();
    format!("{values:?}")
}

/// The retention of raw points removes the old ones, and keeps their sums.
#[test]
fn metrics_retention_removes_points_on_disk() {
    let old = hour(5);
    let new = hour(0);
    look(Case {
        collections: &["sre"],
        prepare: &|runtime| {
            run(
                runtime,
                "CREATE METRICS sre RETENTION 3 h DOWNSAMPLE 1h:raw:sum",
            );
            write_points(runtime, &[(old, 1.0), (old + 1, 2.0)]);
            write_points(runtime, &[(new, 4.0)]);
        },
        change: &|runtime| write_points(runtime, &[(old + 2, 8.0), (new + 1, 16.0)]),
        ask: &|runtime| {
            runtime.apply_retention_policy().expect("retention");
            format!(
                "points {}, sums {}",
                point_values(runtime, "sre"),
                point_values(runtime, "red_metrics_rollup_sre_1h")
            )
        },
        answer: "points [4.0], sums [3.0, 4.0]",
        answer_after_change: "points [4.0, 16.0], sums [11.0, 20.0]",
    });
}

/// A write computes the sum of its hour from all points of the hour.
#[test]
fn metrics_sums_use_points_on_disk() {
    let start = hour(5);
    look(Case {
        collections: &["sre", "red_metrics_rollup_sre_1h"],
        prepare: &|runtime| {
            run(
                runtime,
                "CREATE METRICS sre RETENTION 7 d DOWNSAMPLE 1h:raw:sum",
            );
            write_points(runtime, &[(start, 1.0), (start + 1, 2.0)]);
        },
        change: &|runtime| write_points(runtime, &[(start + 2, 8.0)]),
        ask: &|runtime| {
            write_points(runtime, &[(start + 3, 16.0)]);
            let sums = point_values(runtime, "red_metrics_rollup_sre_1h");
            format!("sums {sums}")
        },
        answer: "sums [19.0]",
        answer_after_change: "sums [27.0]",
    });
}

/// The limit of different series is a setting. Settings are rows, too.
#[test]
fn the_limit_of_series_is_read_from_disk() {
    let point = |host: &str| {
        format!(
            r#"INSERT INTO cpu (metric, value, tags, timestamp) VALUES ('load', 1.0, '{{"host":"{host}"}}', 1700000000000)"#
        )
    };
    let key = "storage.time_series.max_series_per_collection";
    look(Case {
        collections: &["red.config"],
        prepare: &|runtime| {
            run(runtime, "CREATE TIMESERIES cpu RETENTION 90 d");
            run(runtime, &format!("SET CONFIG {key} = 2"));
        },
        change: &|runtime| run(runtime, &format!("SET CONFIG {key} = 1")),
        ask: &|runtime| {
            let stored = ["a", "b", "c"].map(|host| runtime.execute_query(&point(host)).is_ok());
            format!("{stored:?}")
        },
        answer: "[true, true, false]",
        answer_after_change: "[true, false, false]",
    });
}

/// The fields whose changes are collected are settings, too. They are read at
/// the start, so this compares a start without a checkpoint and one after it.
#[test]
fn collected_fields_are_read_from_disk_at_the_start() {
    let mut found = Vec::new();
    for saved in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory);
        run(&runtime, "SET CONFIG ec.orders.fields = '[\"total\"]'");
        if saved {
            runtime.checkpoint().expect("checkpoint");
        }
        drop(runtime);
        let runtime = open(&directory);
        found.push(runtime.inner.ec_registry.is_ec_field("orders", "total"));
    }
    assert_eq!(found, [true, true], "without and after a checkpoint");
}

/// `ASK` looks for names and numbers of the question in the rows.
#[test]
fn ask_finds_rows_on_disk() {
    use super::ask_pipeline::{filter_values, CandidateCollections, TokenSet};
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
            let found = filter_values(runtime, &scope, &candidates, &tokens, 10);
            format!("{} rows", found.len())
        },
        answer: "2 rows",
        answer_after_change: "3 rows",
    });
}

/// An `UPDATE` stores a new version under its own number. The first number
/// still names the row.
#[test]
fn the_number_of_a_row_finds_its_version_on_disk() {
    let first = std::cell::Cell::new(EntityId::new(0));
    look(Case {
        collections: &["items"],
        prepare: &|runtime| {
            items(runtime);
            let rows = rows(runtime, "items");
            let id = rows.iter().map(|row| row.logical_id().raw()).min();
            first.set(EntityId::new(id.expect("a row")));
            run(runtime, "UPDATE items SET name = 'second' WHERE id = 1");
        },
        change: &|runtime| run(runtime, "UPDATE items SET name = 'third' WHERE id = 1"),
        ask: &|runtime| {
            let store = runtime.db().store();
            let row = store.get_table_row_by_logical_id("items", first.get());
            let Some(row) = row else {
                return "no row".into();
            };
            let row = row.data.as_row().expect("a table row");
            text(row.get_field("name").or_else(|| row.columns.get(1)))
        },
        answer: "second",
        answer_after_change: "third",
    });
}

#[test]
fn invalidate_tags_finds_keys_on_disk() {
    look(Case {
        collections: &["sessions"],
        prepare: &|runtime| {
            run(runtime, "KV PUT sessions.a = '1' TAGS [org:7]");
            run(runtime, "KV PUT sessions.b = '2' TAGS [org:7]");
            run(runtime, "KV PUT sessions.c = '3' TAGS [org:8]");
        },
        change: &|runtime| {
            run(runtime, "KV DELETE sessions.a");
            run(runtime, "KV PUT sessions.d = '4' TAGS [org:7]");
            run(runtime, "KV PUT sessions.e = '5' TAGS [org:7]");
        },
        ask: &|runtime| {
            let answer = runtime
                .execute_query("INVALIDATE TAGS [org:7] FROM sessions")
                .expect("invalidate");
            format!("{} removed", answer.affected_rows)
        },
        answer: "2 removed",
        answer_after_change: "3 removed",
    });
}

/// The library: a log that keeps its three newest entries.
#[test]
fn log_retention_removes_entries_on_disk() {
    use crate::log::store::{LogCollection, LogCollectionConfig, LogRetention};
    let log = |runtime: &RedDBRuntime| {
        let mut config = LogCollectionConfig::new("app_log");
        config.retention = LogRetention::MaxEntries(3);
        config.batch_size = 1;
        LogCollection::new(runtime.db().store().clone(), config)
    };
    let append = |runtime: &RedDBRuntime, numbers: std::ops::Range<i64>| {
        let log = log(runtime);
        for number in numbers {
            log.append_fields(vec![("n", Value::Integer(number))]);
        }
    };
    look(Case {
        collections: &["app_log"],
        prepare: &|runtime| append(runtime, 0..5),
        change: &|runtime| append(runtime, 5..7),
        ask: &|runtime| {
            let log = log(runtime);
            let removed = log.apply_retention();
            let left = log.recent(100);
            let left = left.iter().map(|entry| whole(entry.fields.get("n")));
            format!("{removed} removed, left {:?}", left.collect::<Vec<_>>())
        },
        answer: "2 removed, left [4, 3, 2]",
        answer_after_change: "4 removed, left [6, 5, 4]",
    });
}

/// The direction of vector `n`, each one a little further than the last.
fn direction(n: usize) -> Vec<f32> {
    let angle = n as f32 * 0.01;
    vec![angle.cos(), angle.sin()]
}

fn add_vector(runtime: &RedDBRuntime, name: &str, n: usize) {
    let db = runtime.db();
    let vector = db.vector("points").dense(direction(n)).content(name);
    vector.save().expect("vector");
}

fn vector_name(entity: &UnifiedEntity) -> String {
    match &entity.data {
        EntityData::Vector(vector) => vector.content.clone().unwrap_or_default(),
        other => format!("{other:?}"),
    }
}

fn remove(runtime: &RedDBRuntime, collection: &str, wanted: impl Fn(&UnifiedEntity) -> bool) {
    let old = rows(runtime, collection).into_iter().find(wanted);
    let id = old.expect("the row to remove").id;
    let removed = runtime.db().store().delete(collection, id);
    assert!(removed.expect("delete"));
}

/// The library's vector searches, below and above the size where they build
/// an index. The change removes the nearest vector and stores a new one there.
#[test]
fn library_vector_search_reads_vectors_on_disk() {
    for count in [10, 150] {
        look(Case {
            collections: &["points"],
            prepare: &|runtime| {
                for n in 0..count {
                    add_vector(runtime, &format!("v{n}"), n);
                }
            },
            change: &|runtime| {
                remove(runtime, "points", |entity| vector_name(entity) == "v7");
                add_vector(runtime, "new", 7);
            },
            ask: &|runtime| {
                let db = runtime.db();
                let wanted = direction(7);
                let similar = db.similar("points", &wanted, 1);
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

/// The library's query builders over rows with names.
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

/// The library's calls for keys.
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
        },
        change: &|runtime| {
            remove(runtime, "pairs", |entity| {
                let row = entity.data.as_row().expect("a row");
                text(row.get_field("key")) == "a"
            });
            put(runtime, "c", "3");
        },
        ask: &|runtime| {
            let db = runtime.db();
            let store = db.store();
            let mut found = BTreeMap::new();
            for key in ["a", "b", "c"] {
                let stored = db.get_kv("pairs", key);
                let stored = stored.map(|(value, _)| text(Some(&value)));
                let built = Query::kv("pairs").get(key).execute(&store);
                let built = built.expect("get").matches.len();
                found.insert(key, (stored.unwrap_or_default(), built));
            }
            let list = Query::kv("pairs").list().execute(&store).expect("list");
            let list = list.matches.len();
            let deleted = db.delete_kv("pairs", "b").expect("delete");
            format!("{found:?}, list {list}, deleted {deleted}")
        },
        answer: r#"{"a": ("1", 1), "b": ("2", 1), "c": ("", 0)}, list 2, deleted true"#,
        answer_after_change: r#"{"a": ("", 0), "b": ("2", 1), "c": ("3", 1)}, list 2, deleted true"#,
    });
}
