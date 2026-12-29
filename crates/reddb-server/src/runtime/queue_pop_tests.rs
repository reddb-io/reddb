//! POP takes its messages from the list in memory that READ uses, so that its
//! cost doesn't grow with the queue (B-900). It must give the same messages in
//! the same order as reading the whole queue, and each message to one consumer.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::primary_queue_store::{BEFORE_TAKE, POP_READS_THE_QUEUE};
use crate::api::DurabilityMode;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const CREATE: &str = "CREATE QUEUE q MAX_ATTEMPTS 3 LOCK_DEADLINE_MS 3600000";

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

fn persistent(directory: &Path) -> RedDBOptions {
    RedDBOptions::persistent(directory.join("data.rdb"))
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// Rows about messages in `red.queue.meta`. None may stay behind.
fn message_rows(rt: &RedDBRuntime) -> usize {
    let Some(meta) = rt.db().store().get_collection("red.queue.meta") else {
        return 0;
    };
    let mut count = 0;
    meta.try_for_each_entity(usize::MAX, |entity| {
        let row = entity.data.as_row();
        if entity.xmax == 0 && row.is_some_and(|row| row.get_field("message_id").is_some()) {
            count += 1;
        }
        true
    })
    .expect("rows");
    count
}

/// A server and its deliveries that are not finished.
struct Server {
    rt: RedDBRuntime,
    reads_the_queue: bool,
    in_work: Vec<String>,
}

impl Server {
    fn new(options: RedDBOptions, reads_the_queue: bool, longest_list: usize) -> Self {
        let rt = RedDBRuntime::with_options(options).expect("runtime");
        run(&rt, CREATE);
        run(&rt, "QUEUE GROUP CREATE q g");
        rt.queue_hot_index()
            .test_ready_entries_max
            .store(longest_list, Ordering::Relaxed);
        Self {
            rt,
            reads_the_queue,
            in_work: Vec::new(),
        }
    }

    /// Runs one command and returns what a client sees.
    fn step(&mut self, sql: &str, delivery: usize) -> Vec<String> {
        POP_READS_THE_QUEUE.set(self.reads_the_queue);
        let seen = if sql.starts_with("QUEUE READ") {
            let read = rows(&self.rt, 1, sql, &["delivery_id", "payload", "attempts"]);
            read.into_iter()
                .map(|row| {
                    let (id, rest) = row.split_once('|').expect("delivery");
                    self.in_work.push(id.to_string());
                    rest.to_string()
                })
                .collect()
        } else if sql.contains("{delivery}") {
            if !self.in_work.is_empty() {
                let id = self.in_work.remove(delivery % self.in_work.len());
                run(&self.rt, &sql.replace("{delivery}", &id));
            }
            Vec::new()
        } else if sql == "CHECKPOINT" {
            self.rt.checkpoint().expect("checkpoint");
            Vec::new()
        } else {
            payloads(&self.rt, sql)
        };
        POP_READS_THE_QUEUE.set(false);
        seen
    }
}

#[test]
fn pop_gives_the_same_messages_as_reading_the_whole_queue() {
    let directory = tempfile::tempdir().expect("directory");
    for (case, (stored, bounded, longest_list, keys)) in [
        (false, false, 0, false),
        (false, false, 0, true),
        (false, false, 5, false),
        (true, false, 5, true),
        (true, true, 0, false),
        (true, true, 5, false),
    ]
    .into_iter()
    .enumerate()
    {
        for seed in 1..=3u64 {
            let options = |name: &str| {
                if !stored {
                    return RedDBOptions::in_memory();
                }
                let path = directory.path().join(format!("{case}-{seed}-{name}"));
                std::fs::create_dir(&path).expect("directory");
                persistent(&path).with_bounded_disk_residency(bounded)
            };
            let mut list = Server::new(options("list"), false, longest_list);
            let mut whole = Server::new(options("whole"), true, 0);
            let mut random = Random(seed * 7919 + case as u64);
            for step in 0..400 {
                let count = random.below(4) + 1;
                // The queue grows first, and is then used up.
                let sql = match random.below(if step < 200 { 20 } else { 30 }) {
                    0..=4 => format!("QUEUE PUSH q 'm{step}'"),
                    5..=6 => format!("QUEUE LPUSH q 'm{step}'"),
                    7 => format!("QUEUE PUSH q 'm{step}' DELAY 1h"),
                    8 if keys => format!("QUEUE PUSH q 'm{step}' KEY 'k{count}'"),
                    8 => format!("QUEUE PUSH q BATCH ('m{step}a', 'm{step}b')"),
                    9 => format!("QUEUE LPUSH q 'm{step}' DELAY 1h"),
                    10 => "QUEUE RPOP q".to_string(),
                    11..=13 => format!("QUEUE READ q GROUP g CONSUMER c COUNT {count}"),
                    14..=15 => "QUEUE ACK q WITH delivery_id = '{delivery}'".to_string(),
                    16 => "QUEUE NACK q WITH delivery_id = '{delivery}'".to_string(),
                    17 if stored => "CHECKPOINT".to_string(),
                    _ => format!("QUEUE POP q COUNT {count}"),
                };
                let delivery = random.below(1000) as usize;
                assert_eq!(
                    list.step(&sql, delivery),
                    whole.step(&sql, delivery),
                    "case {case}, seed {seed}, step {step}: {sql}"
                );
            }
            let all = "QUEUE PEEK q COUNT 1000";
            assert_eq!(
                list.step(all, 0),
                whole.step(all, 0),
                "case {case}, seed {seed}"
            );
            assert_eq!(
                message_rows(&list.rt),
                message_rows(&whole.rt),
                "case {case}, seed {seed}"
            );
        }
    }
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir(to).expect("directory");
    for entry in std::fs::read_dir(from).expect("files") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

/// The files of a running server are what a kill leaves.
#[test]
fn the_order_survives_kills_between_pops() {
    let directory = tempfile::tempdir().expect("directory");
    for seed in 1..=3u64 {
        let place = |number: usize| directory.path().join(format!("{seed}-{number}"));
        std::fs::create_dir(place(0)).expect("directory");
        let open = |number: usize| {
            RedDBRuntime::with_options(persistent(&place(number))).expect("runtime")
        };
        let mut rt = open(0);
        run(&rt, CREATE);
        run(&rt, "QUEUE GROUP CREATE q g");
        let mut expected = VecDeque::new();
        let mut random = Random(seed * 104_729);
        for step in 0..300 {
            let what = random.below(if step < 150 { 10 } else { 16 });
            match what {
                0..=3 => {
                    run(&rt, &format!("QUEUE PUSH q 'm{step}'"));
                    expected.push_back(format!("m{step}"));
                }
                4 => {
                    run(&rt, &format!("QUEUE LPUSH q 'm{step}'"));
                    expected.push_front(format!("m{step}"));
                }
                5 => {
                    let last: Vec<_> = expected.pop_back().into_iter().collect();
                    assert_eq!(payloads(&rt, "QUEUE RPOP q"), last, "step {step}");
                }
                6 => {
                    let read = "QUEUE READ q GROUP g CONSUMER c COUNT 1";
                    let read = rows(&rt, 1, read, &["delivery_id", "payload"]);
                    let first = expected.pop_front();
                    assert_eq!(read.len(), usize::from(first.is_some()), "step {step}");
                    for (row, first) in read.iter().zip(first) {
                        let (id, payload) = row.split_once('|').expect("delivery");
                        assert_eq!(payload, first, "step {step}");
                        run(&rt, &format!("QUEUE ACK q WITH delivery_id = '{id}'"));
                    }
                }
                _ => {
                    let first: Vec<_> = expected.drain(..expected.len().min(2)).collect();
                    assert_eq!(payloads(&rt, "QUEUE POP q COUNT 2"), first, "step {step}");
                }
            }
            if step % 60 == 40 {
                rt.checkpoint().expect("checkpoint");
            }
            if step % 25 == 24 {
                let number = step / 25;
                copy(&place(number), &place(number + 1));
                rt = open(number + 1);
                assert_eq!(
                    payloads(&rt, "QUEUE PEEK q COUNT 1000"),
                    Vec::from(expected.clone()),
                    "seed {seed}, after the kill at step {step}"
                );
            }
        }
    }
}

#[test]
fn many_consumers_get_every_message_once() {
    const PUSHERS: usize = 4;
    const EACH: usize = 250;
    let directory = tempfile::tempdir().expect("directory");
    for (stored, longest_list) in [(false, 0), (true, 0), (true, 20)] {
        let options = if stored {
            let path = directory.path().join(longest_list.to_string());
            std::fs::create_dir(&path).expect("directory");
            persistent(&path)
        } else {
            RedDBOptions::in_memory()
        };
        let rt = RedDBRuntime::with_options(options).expect("runtime");
        run(&rt, CREATE);
        run(&rt, "QUEUE GROUP CREATE q g");
        rt.queue_hot_index()
            .test_ready_entries_max
            .store(longest_list, Ordering::Relaxed);
        let taken = Mutex::new(Vec::new());
        let count = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let deadline = Instant::now() + Duration::from_secs(120);
        let go_on = || {
            count.load(Ordering::Relaxed) < PUSHERS * EACH
                && !failed.load(Ordering::Relaxed)
                && Instant::now() < deadline
        };
        let keep = |messages: Vec<String>| {
            count.fetch_add(messages.len(), Ordering::Relaxed);
            taken.lock().expect("taken").extend(messages);
        };
        // A failed client must not keep the others waiting.
        let client = |work: &dyn Fn()| {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).is_err() {
                failed.store(true, Ordering::Relaxed);
            }
        };
        std::thread::scope(|scope| {
            let (rt, client, keep, go_on) = (&rt, &client, &keep, &go_on);
            for pusher in 0..PUSHERS {
                scope.spawn(move || {
                    client(&|| {
                        for number in 0..EACH {
                            let side = if number % 5 == 0 { "LPUSH" } else { "PUSH" };
                            let sql = format!("QUEUE {side} q 'm{pusher}-{number}'");
                            rows(rt, 10 + pusher as u64, &sql, &[]);
                        }
                    });
                });
            }
            for consumer in 0..4u64 {
                scope.spawn(move || {
                    client(&|| {
                        while go_on() {
                            let sql = match consumer {
                                0 => "QUEUE RPOP q",
                                1 => "QUEUE POP q COUNT 3",
                                _ => "QUEUE POP q",
                            };
                            keep(rows(rt, 20 + consumer, sql, &["payload"]));
                        }
                    });
                });
            }
            for reader in 0..3u64 {
                scope.spawn(move || {
                    client(&|| {
                        while go_on() {
                            let sql = format!("QUEUE READ q GROUP g CONSUMER c{reader} COUNT 2");
                            let read = rows(rt, 30 + reader, &sql, &["delivery_id", "payload"]);
                            for row in read {
                                let (id, payload) = row.split_once('|').expect("delivery");
                                let ack = format!("QUEUE ACK q WITH delivery_id = '{id}'");
                                rows(rt, 30 + reader, &ack, &[]);
                                keep(vec![payload.to_string()]);
                            }
                        }
                    });
                });
            }
        });
        assert!(!failed.load(Ordering::Relaxed), "a client failed");
        let mut taken = taken.into_inner().expect("taken");
        taken.sort();
        let mut pushed: Vec<_> = (0..PUSHERS)
            .flat_map(|pusher| (0..EACH).map(move |number| format!("m{pusher}-{number}")))
            .collect();
        pushed.sort();
        assert!(
            taken == pushed,
            "stored {stored}, list {longest_list}: {} taken, {} pushed",
            taken.len(),
            pushed.len()
        );
        assert_eq!(message_rows(&rt), 0);
    }
}

/// A READ that comes when a POP has chosen its message, but not removed it.
#[test]
fn a_read_during_a_pop_does_not_get_the_same_message() {
    let mut wrong = Vec::new();
    for create in ["CREATE QUEUE q", "CREATE QUEUE q FANOUT"] {
        for reads_the_queue in [false, true] {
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
            POP_READS_THE_QUEUE.set(reads_the_queue);
            let popped = payloads(&rt, "QUEUE POP q");
            POP_READS_THE_QUEUE.set(false);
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

/// Below its limit, a queue doesn't count its messages. The limit holds.
#[test]
fn a_limited_queue_takes_no_message_too_many() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&rt, "CREATE QUEUE q MAX_SIZE 3");
    for round in 0..3 {
        for message in 0..3 {
            run(&rt, &format!("QUEUE PUSH q 'm{round}{message}'"));
        }
        for refused in ["QUEUE PUSH q 'x'", "QUEUE PUSH q BATCH ('x', 'y')"] {
            let error = rt.execute_query(refused).expect_err("the queue is full");
            assert!(error.to_string().contains("is full"), "{error}");
        }
        assert_eq!(payloads(&rt, "QUEUE POP q COUNT 2").len(), 2);
        let two = rt.execute_query("QUEUE PUSH q BATCH ('x', 'y', 'z')");
        assert!(two.is_err(), "one waits, so two fit");
        assert_eq!(payloads(&rt, "QUEUE POP q COUNT 2").len(), 1);
    }
}
