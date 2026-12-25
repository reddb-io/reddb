use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::primary_queue_store::BEFORE_TAKE;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

/// The columns `names` of every row of the answer, separated by `|`.
fn rows(rt: &RedDBRuntime, connection: u64, sql: &str, names: &[&str]) -> Vec<String> {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    let text = |value: Option<&Value>| match value {
        Some(Value::Text(text)) => text.to_string(),
        Some(other) => format!("{other:?}"),
        None => String::new(),
    };
    let records = result.result.records.iter();
    records
        .map(|record| {
            let values: Vec<_> = names.iter().map(|name| text(record.get(name))).collect();
            values.join("|")
        })
        .collect()
}

fn run(rt: &RedDBRuntime, sql: &str) {
    rows(rt, 1, sql, &[]);
}

fn payloads(rt: &RedDBRuntime, sql: &str) -> Vec<String> {
    rows(rt, 1, sql, &["payload"])
}

/// A READ that comes when a POP has chosen its message, but not removed it.
#[test]
fn a_read_during_a_pop_does_not_get_the_same_message() {
    let mut wrong = Vec::new();
    for create in ["CREATE QUEUE q", "CREATE QUEUE q FANOUT"] {
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            run(&rt, create);
            run(&rt, "QUEUE GROUP CREATE q g");
            for message in ["one", "two"] {
                run(&rt, &format!("QUEUE PUSH q '{message}'"));
            }
            let (sender, receiver) = std::sync::mpsc::channel();
            let reader = rt.clone();
            BEFORE_TAKE.with(|action| {
                *action.borrow_mut() = Some(Box::new(move || {
                    let read = std::thread::spawn(move || {
                        let sql = "QUEUE READ q GROUP g CONSUMER c COUNT 1";
                        rows(&reader, 2, sql, &["payload"])
                    });
                    sender.send(read.join().expect("read")).expect("send");
                }));
            });
            let popped = payloads(&rt, "QUEUE POP q");
            let read = receiver.try_recv().expect("the read ran during the pop");
            let mut both = [popped.clone(), read.clone()].concat();
            both.sort();
            if both != ["one", "two"] {
                wrong.push(format!("{create}: POP {popped:?}, READ {read:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
