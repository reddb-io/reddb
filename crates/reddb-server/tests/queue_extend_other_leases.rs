//! `QUEUE EXTEND` changes one delivery. The deliveries of other queues, also
//! those that are only in memory, still belong to their consumers.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn read(rt: &RedDBRuntime, queue: &str) -> Option<String> {
    rt.execute_query(&format!(
        "QUEUE READ {queue} GROUP workers CONSUMER c COUNT 1"
    ))
    .expect("read")
    .result
    .records
    .first()
    .map(|row| match row.get("delivery_id") {
        Some(Value::Text(id)) => id.to_string(),
        other => panic!("delivery_id: {other:?}"),
    })
}

#[test]
fn extending_a_stored_delivery_keeps_the_deliveries_of_other_queues() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let mut deliveries = Vec::new();
    for (queue, options) in [
        ("stored", ""),
        ("work", "LEASE_DURABILITY VOLATILE"),
        ("events", "FANOUT LEASE_DURABILITY VOLATILE"),
    ] {
        for sql in [
            format!("CREATE QUEUE {queue} {options}"),
            format!("QUEUE GROUP CREATE {queue} workers"),
            format!("QUEUE PUSH {queue} 'job'"),
        ] {
            rt.execute_query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        deliveries.push((queue, read(&rt, queue).expect("the only message")));
    }

    let stored = &deliveries[0].1;
    rt.execute_query(&format!(
        "QUEUE EXTEND stored WITH delivery_id = '{stored}'"
    ))
    .expect("extend");

    let mut lost = Vec::new();
    for (queue, delivery) in &deliveries {
        if let Err(error) = rt.execute_query(&format!(
            "QUEUE ACK {queue} WITH delivery_id = '{delivery}'"
        )) {
            lost.push(format!("{queue}: {error}"));
        }
        if read(&rt, queue).is_some() {
            lost.push(format!("{queue}: the message was delivered again"));
        }
    }
    assert!(lost.is_empty(), "{}", lost.join("\n"));
}
