//! Clients that change one row, document, node, edge or vector by its id at
//! the same moment. A change that was confirmed is there in the end (B-998),
//! and the row is there once (B-1065).

use reddb_server::application::entity::{DeleteEntityInput, PatchEntityInput};
use reddb_server::application::ports::RuntimeEntityPort;
use reddb_server::storage::{EntityData, EntityId, MetadataValue};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::serde_json::from_str;
use reddb_types::Value;
use std::sync::Barrier;

/// Every client has a field of its own, so no two changes exclude each other.
const CLIENTS: usize = 8;
const ROUNDS: i64 = 25;

fn number(value: Option<&Value>) -> i64 {
    match value {
        Some(Value::Integer(number)) => *number,
        Some(Value::UnsignedInteger(number)) => *number as i64,
        Some(Value::Float(number)) => *number as i64,
        other => panic!("no number: {other:?}"),
    }
}

/// `f0` to `f7`, with `each` for one of them.
fn fields(each: impl Fn(usize) -> String) -> String {
    (0..CLIENTS).map(each).collect::<Vec<_>>().join(", ")
}

/// Runs `test` on a database in memory and on one with files, and `after` on
/// each of them and after a restart. Both answer with what is wrong there.
fn each_database(
    test: impl Fn(&RedDBRuntime, &str) -> Vec<String>,
    after: impl Fn(&RedDBRuntime, &str) -> Vec<String>,
) {
    let memory = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let mut wrong = test(&memory, "in memory");
    wrong.extend(after(&memory, "in memory"));
    let folder = tempfile::tempdir().expect("folder");
    let options = RedDBOptions::persistent(folder.path().join("data.rdb"));
    {
        let files = RedDBRuntime::with_options(options.clone()).expect("runtime");
        wrong.extend(test(&files, "on disk"));
        wrong.extend(after(&files, "on disk"));
    }
    let files = RedDBRuntime::with_options(options).expect("runtime");
    wrong.extend(after(&files, "after a restart"));
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
}

/// How many rows the table `t` has, by `COUNT(*)` and by reading them.
fn count(runtime: &RedDBRuntime, place: &str, condition: &str, expected: usize) -> Vec<String> {
    let sql = "SELECT COUNT(*) AS n FROM t";
    let answer = runtime.execute_query(sql).expect(sql);
    let counted = number(answer.result.records[0].get("n"));
    let sql = format!("SELECT id FROM t{condition}");
    let read = runtime.execute_query(&sql).expect(&sql);
    let read = read.result.records.len();
    println!(
        "RESULT {} {place}: COUNT(*) {counted}, read {read}, must be {expected}",
        std::thread::current().name().unwrap_or("?")
    );
    if counted as usize == expected && read == expected {
        return Vec::new();
    }
    vec![format!(
        "{place}: COUNT(*) {counted}, read {read}, not {expected}"
    )]
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// Fills the collection `t`. The answer is the id of the first entity that
/// `wanted` takes.
fn fill(runtime: &RedDBRuntime, setup: &[String], wanted: fn(&EntityData) -> bool) -> EntityId {
    for sql in setup {
        run(runtime, sql);
    }
    let page = runtime.scan_collection("t", None, 10).expect("scan");
    let found = page.items.iter().find(|item| wanted(&item.data));
    found.expect("an entity").id
}

fn patch(runtime: &RedDBRuntime, id: EntityId, payload: &str) -> Result<(), String> {
    runtime
        .patch_entity(PatchEntityInput {
            collection: "t".into(),
            id,
            payload: from_str(payload).expect(payload),
            operations: Vec::new(),
        })
        .map(|_| ())
        .map_err(|error| format!("PATCH: {error}"))
}

/// An `UPDATE` that must find one entity.
fn update(runtime: &RedDBRuntime, sql: &str) -> Result<(), String> {
    match runtime.execute_query(sql) {
        Ok(answer) if answer.affected_rows == 1 => Ok(()),
        Ok(answer) => Err(format!(
            "UPDATE: not found: {} changed",
            answer.affected_rows
        )),
        Err(error) => Err(format!("UPDATE: {error}")),
    }
}

/// `f0` to `f7` of the row or document 1, or of one of its copies.
fn read_sql(runtime: &RedDBRuntime, _: EntityId) -> Vec<i64> {
    let sql = format!("SELECT {} FROM t WHERE id = 1", fields(|i| format!("f{i}")));
    let answer = runtime.execute_query(&sql).expect(&sql);
    (0..CLIENTS)
        .map(|i| number(answer.result.records[0].get(&format!("f{i}"))))
        .collect()
}

/// `f0` to `f7` of a node or an edge.
fn read_properties(runtime: &RedDBRuntime, id: EntityId) -> Vec<i64> {
    let entity = runtime.get_collection_entity("t", id).expect("read");
    let entity = entity.expect("it is there");
    let properties = match &entity.data {
        EntityData::Node(node) => &node.properties,
        EntityData::Edge(edge) => &edge.properties,
        other => panic!("{other:?}"),
    };
    (0..CLIENTS)
        .map(|i| number(properties.get(&format!("f{i}"))))
        .collect()
}

/// `f0` to `f7` in the metadata of a vector.
fn read_metadata(runtime: &RedDBRuntime, id: EntityId) -> Vec<i64> {
    let metadata = runtime.db().store().get_metadata("t", id);
    let metadata = metadata.expect("metadata");
    (0..CLIENTS)
        .map(|i| match metadata.get(&format!("f{i}")) {
            Some(MetadataValue::Int(number)) => *number,
            Some(MetadataValue::Float(number)) => *number as i64,
            other => panic!("no number: {other:?}"),
        })
        .collect()
}

/// `change` runs for every client at the same moment, `ROUNDS` times. It gets
/// the number of the client, a new value and the value of now for its field,
/// and answers with the value that must be there after it. A change that was
/// refused must not be there.
fn check(
    runtime: &RedDBRuntime,
    place: &str,
    id: EntityId,
    change: impl Fn(usize, i64, i64) -> Result<i64, String> + Sync,
    read: fn(&RedDBRuntime, EntityId) -> Vec<i64>,
) -> Vec<String> {
    let mut before = read(runtime, id);
    let mut wrong = Vec::new();
    let mut refusals: Vec<String> = Vec::new();
    for value in 1..=ROUNDS {
        let start = Barrier::new(CLIENTS);
        let answers: Vec<_> = std::thread::scope(|scope| {
            let clients: Vec<_> = (0..CLIENTS)
                .map(|client| {
                    let (start, change, before) = (&start, &change, before[client]);
                    scope.spawn(move || {
                        start.wait();
                        change(client, value * 100, before)
                    })
                })
                .collect();
            clients
                .into_iter()
                .map(|client| client.join().expect("client"))
                .collect()
        });
        let found = read(runtime, id);
        for (client, answer) in answers.into_iter().enumerate() {
            let expected = answer.unwrap_or_else(|error| {
                if error.contains("not found") {
                    wrong.push(format!("{place}, round {value}, client {client}: {error}"));
                }
                refusals.push(error);
                before[client]
            });
            if found[client] != expected {
                wrong.push(format!(
                    "{place}, round {value}, client {client}: {} instead of {expected}",
                    found[client]
                ));
            }
        }
        before = found;
    }
    let updates = refusals
        .iter()
        .filter(|refusal| refusal.starts_with("UPDATE"))
        .count();
    println!(
        "RESULT {} {place}: {} changes, {} refused ({updates} of them UPDATEs), {} lost {:?}",
        std::thread::current().name().unwrap_or("?"),
        CLIENTS as i64 * ROUNDS,
        refusals.len(),
        wrong.len(),
        refusals.first()
    );
    wrong
}

fn table(rule: &str) -> Vec<String> {
    let columns = fields(|i| format!("f{i} INT"));
    vec![format!("CREATE TABLE t (id INT{rule}, {columns})"), row(1)]
}

fn row(id: i64) -> String {
    let (names, values) = (fields(|i| format!("f{i}")), fields(|_| "0".into()));
    format!("INSERT INTO t (id, {names}) VALUES ({id}, {values})")
}

fn documents() -> Vec<String> {
    vec!["CREATE DOCUMENT t".into(), document(1)]
}

fn document(id: i64) -> String {
    let zeros = fields(|i| format!("\"f{i}\": 0"));
    format!("INSERT INTO t DOCUMENT VALUES ({{\"id\": {id}, {zeros}}})")
}

fn graph() -> Vec<String> {
    let (names, values) = (fields(|i| format!("f{i}")), fields(|_| "0".into()));
    vec![
        "CREATE GRAPH t".into(),
        format!("INSERT INTO t NODE (label, node_type, {names}) VALUES ('a', 'N', {values})"),
        "INSERT INTO t NODE (label, node_type) VALUES ('b', 'N')".into(),
        format!("INSERT INTO t EDGE (from, to, label, {names}) VALUES ('a', 'b', 'E', {values})"),
    ]
}

fn is_row(data: &EntityData) -> bool {
    matches!(data, EntityData::Row(_))
}

fn is_node(data: &EntityData) -> bool {
    matches!(data, EntityData::Node(node) if node.properties.contains_key("f0"))
}

fn is_edge(data: &EntityData) -> bool {
    matches!(data, EntityData::Edge(_))
}

fn in_fields(field: usize, value: i64) -> String {
    format!(r#"{{"fields": {{"f{field}": {value}}}}}"#)
}

fn alone(field: usize, value: i64) -> String {
    format!(r#"{{"f{field}": {value}}}"#)
}

/// A row or a document, changed by all clients with a `PATCH`. With `beside`
/// every second client uses an `UPDATE`.
fn rows(setup: Vec<String>, payload: fn(usize, i64) -> String, beside: bool) {
    let test = |runtime: &RedDBRuntime, place: &str| {
        let id = fill(runtime, &setup, is_row);
        let change = |i: usize, value: i64, _: i64| {
            if beside && i % 2 == 1 {
                update(
                    runtime,
                    &format!("UPDATE t SET f{i} = {value} WHERE id = 1"),
                )?;
            } else {
                patch(runtime, id, &payload(i, value))?;
            }
            Ok(value)
        };
        check(runtime, place, id, change, read_sql)
    };
    each_database(test, |runtime, place| {
        count(runtime, place, " WHERE id = 1", 1)
    });
}

#[test]
fn rows_without_a_key() {
    rows(table(""), in_fields, false);
}

#[test]
fn rows_with_a_key() {
    rows(table(" PRIMARY KEY"), in_fields, false);
}

#[test]
fn rows_beside_an_update() {
    rows(table(""), in_fields, true);
}

#[test]
fn documents_alone() {
    rows(documents(), alone, false);
}

#[test]
fn documents_beside_an_update() {
    rows(documents(), alone, true);
}

#[derive(Clone, Copy)]
enum Way {
    Patch,
    /// `SET f1 = 100`
    Constant,
    /// `SET f1 = f1 + 1`
    Increment,
}

/// The node `a` or the edge `E`. The clients take the two ways in turn.
fn part_of_a_graph(edge: bool, ways: [Way; 2]) {
    let (wanted, target): (fn(&EntityData) -> bool, _) = if edge {
        (is_edge, ("EDGES", "E"))
    } else {
        (is_node, ("NODES", "a"))
    };
    let test = |runtime: &RedDBRuntime, place: &str| {
        let id = fill(runtime, &graph(), wanted);
        let change = |i: usize, value: i64, before: i64| {
            let set = |to: String| {
                let (target, label) = target;
                let sql = format!("UPDATE t {target} SET f{i} = {to} WHERE label = '{label}'");
                update(runtime, &sql)
            };
            match ways[i % 2] {
                Way::Patch => patch(runtime, id, &in_fields(i, value)).map(|()| value),
                Way::Constant => set(value.to_string()).map(|()| value),
                Way::Increment => set(format!("f{i} + 1")).map(|()| before + 1),
            }
        };
        check(runtime, place, id, change, read_properties)
    };
    each_database(test, |_, _| Vec::new());
}

#[test]
fn nodes() {
    part_of_a_graph(false, [Way::Patch, Way::Patch]);
}

#[test]
fn nodes_beside_an_update() {
    part_of_a_graph(false, [Way::Patch, Way::Constant]);
}

#[test]
fn nodes_beside_an_increment() {
    part_of_a_graph(false, [Way::Patch, Way::Increment]);
}

#[test]
fn nodes_in_updates_only() {
    part_of_a_graph(false, [Way::Constant, Way::Constant]);
}

#[test]
fn edges() {
    part_of_a_graph(true, [Way::Patch, Way::Patch]);
}

#[test]
fn edges_beside_an_update() {
    part_of_a_graph(true, [Way::Patch, Way::Constant]);
}

#[test]
fn edges_beside_an_increment() {
    part_of_a_graph(true, [Way::Patch, Way::Increment]);
}

#[test]
fn edges_in_updates_only() {
    part_of_a_graph(true, [Way::Constant, Way::Constant]);
}

#[test]
fn vectors() {
    let test = |runtime: &RedDBRuntime, place: &str| {
        let vector = "INSERT INTO t VECTOR (dense, content) VALUES ([1.0, 0.0], 'a')";
        let id = fill(runtime, &[vector.into()], |data| {
            matches!(data, EntityData::Vector(_))
        });
        let zeros = fields(|i| format!("\"f{i}\": 0"));
        patch(runtime, id, &format!("{{\"metadata\": {{{zeros}}}}}")).expect("start");
        let change = |i: usize, value: i64, _: i64| {
            let payload = format!(r#"{{"metadata": {{"f{i}": {value}}}}}"#);
            patch(runtime, id, &payload).map(|()| value)
        };
        check(runtime, place, id, change, read_metadata)
    };
    each_database(test, |_, _| Vec::new());
}

/// A `DELETE` by id beside three changes. A row that was removed stays away,
/// and one that stays has every confirmed change.
fn beside_a_delete(create: &str, insert: fn(i64) -> String, payload: fn(usize, i64) -> String) {
    let left = std::cell::Cell::new(0);
    let test = |runtime: &RedDBRuntime, place: &str| {
        run(runtime, create);
        let mut wrong = Vec::new();
        let (mut removed, mut refused) = (0, 0);
        let mut rows_left = 0;
        for id in 1..=ROUNDS * 4 {
            run(runtime, &insert(id));
            let page = runtime.scan_collection("t", None, 1000).expect("scan");
            let last = page.items.iter().map(|item| item.id).max();
            let entity = last.expect("the new row");
            let start = Barrier::new(4);
            let (deleted, patched) = std::thread::scope(|scope| {
                let patches: Vec<_> = (0..3)
                    .map(|i| {
                        let start = &start;
                        scope.spawn(move || {
                            start.wait();
                            patch(runtime, entity, &payload(i, id))
                        })
                    })
                    .collect();
                let delete = scope.spawn(|| {
                    start.wait();
                    runtime.delete_entity(DeleteEntityInput {
                        collection: "t".into(),
                        id: entity,
                    })
                });
                let deleted = delete.join().expect("client");
                let patched: Vec<_> = patches
                    .into_iter()
                    .map(|patch| patch.join().expect("client"))
                    .collect();
                (deleted, patched)
            });
            let sql = format!("SELECT f0, f1, f2 FROM t WHERE id = {id}");
            let answer = runtime.execute_query(&sql).expect(&sql);
            let rows = &answer.result.records;
            rows_left += usize::from(!rows.is_empty());
            match deleted {
                Ok(answer) if answer.deleted => {
                    removed += 1;
                    if !rows.is_empty() {
                        wrong.push(format!("{place}: row {id} is back after {patched:?}"));
                    }
                    continue;
                }
                Ok(_) => wrong.push(format!("{place}: row {id} was not found")),
                Err(_) => refused += 1,
            }
            if rows.len() != 1 {
                wrong.push(format!("{place}: row {id} is there {} times", rows.len()));
                continue;
            }
            for (i, answer) in patched.iter().enumerate() {
                let found = number(rows[0].get(&format!("f{i}")));
                if (found == id) != answer.is_ok() {
                    wrong.push(format!(
                        "{place}: row {id}, f{i} is {found} after {answer:?}"
                    ));
                }
            }
        }
        println!(
            "RESULT {} {place}: {removed} removed, {refused} refused, {} wrong",
            std::thread::current().name().unwrap_or("?"),
            wrong.len()
        );
        left.set(rows_left);
        wrong
    };
    each_database(test, |runtime, place| count(runtime, place, "", left.get()));
}

#[test]
fn rows_beside_a_delete() {
    beside_a_delete(&table("")[0], row, in_fields);
}

#[test]
fn documents_beside_a_delete() {
    beside_a_delete("CREATE DOCUMENT t", document, alone);
}
