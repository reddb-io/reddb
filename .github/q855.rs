//! The client of the B-855 measurement.
//! The client of the B-855 measurement.
//! The client of the B-855 measurement.
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Wire {
    stream: TcpStream,
    count: u64,
    buffer: Vec<u8>,
}

impl Wire {
    fn open(addr: &str) -> Wire {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        let mut wire = Wire {
            stream,
            count: 0,
            buffer: Vec::new(),
        };
        wire.stream.write_all(&[0xFE, 1]).unwrap();
        let token = std::env::var("TOKEN").unwrap_or_default();
        let (way, proof) = if token.is_empty() {
            ("anonymous", "{}".to_string())
        } else {
            ("bearer", format!("{{\"token\":{token:?}}}"))
        };
        let hello = format!(
            "{{\"versions\":[1],\"auth_methods\":[\"{way}\"],\"features\":1,\"client_name\":\"queues\"}}"
        );
        wire.ask(0x10, hello.as_bytes(), 0x11);
        wire.ask(0x13, proof.as_bytes(), 0x14);
        wire
    }

    fn ask(&mut self, kind: u8, body: &[u8], want: u8) -> String {
        self.count += 1;
        self.buffer.clear();
        self.buffer
            .extend_from_slice(&(16 + body.len() as u32).to_le_bytes());
        self.buffer.extend_from_slice(&[kind, 0, 0, 0]);
        self.buffer.extend_from_slice(&self.count.to_le_bytes());
        self.buffer.extend_from_slice(body);
        self.stream.write_all(&self.buffer).unwrap();
        let mut head = [0; 16];
        self.stream.read_exact(&mut head).unwrap();
        self.buffer
            .resize(u32::from_le_bytes(head[..4].try_into().unwrap()) as usize - 16, 0);
        self.stream.read_exact(&mut self.buffer).unwrap();
        let text = String::from_utf8_lossy(&self.buffer);
        assert!(
            head[4] == want && !text.contains("\"ok\":false"),
            "answer {:#x} {text}",
            head[4]
        );
        text.into_owned()
    }
}

fn body(sql: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(sql.len() + 8);
    body.extend_from_slice(&(sql.len() as u32).to_le_bytes());
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body
}

fn times(name: &str, mut waits: Vec<u64>) -> String {
    waits.sort_unstable();
    let at = |part: usize| waits.get(waits.len() * part / 100).map_or(0, |t| t / 1000);
    format!("\"{name}_p50_us\":{},\"{name}_p99_us\":{}", at(50), at(99))
}

/// The id behind `"message_id":` in an answer.
fn message(answer: &str) -> String {
    let at = answer
        .find("\"message_id\":")
        .unwrap_or_else(|| panic!("no message in {answer}"))
        + 13;
    let digits: String = answer[at..]
        .trim_start_matches([' ', '"'])
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    assert!(!digits.is_empty(), "no message in {answer}");
    digits
}

fn main() {
    // ADDR push|work QUEUE_CONNECTIONS INSERT_CONNECTIONS WARM SECONDS
    let a: Vec<String> = std::env::args().skip(1).collect();
    let n = |k: usize| a[k].parse::<u64>().unwrap();
    let work = a[1] == "work";
    let phase = Arc::new(AtomicU8::new(0));
    let next = Arc::new(AtomicU64::new(1_000_000));
    let done = [Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0))];
    let threads: Vec<_> = (0..n(2) + n(3))
        .map(|which| {
            let queue = which < n(2);
            let done = done[usize::from(!queue)].clone();
            let (addr, next, phase) = (a[0].clone(), next.clone(), phase.clone());
            std::thread::spawn(move || {
                let mut wire = Wire::open(&addr);
                // PUSH, READ, ACK, INSERT
                let mut waits: [Vec<u64>; 4] = Default::default();
                let mut all = 0u64;
                while phase.load(SeqCst) < 2 {
                    let id = next.fetch_add(1, SeqCst);
                    let mut found = String::new();
                    for step in if !queue {
                        3..4
                    } else if work {
                        0..3
                    } else {
                        0..1
                    } {
                        let sql = match step {
                            0 => format!("QUEUE PUSH q 'm-{id}-{id:0>100}'"),
                            1 => format!("QUEUE READ q GROUP g CONSUMER c{which} COUNT 1"),
                            2 => format!("QUEUE ACK q GROUP g '{found}'"),
                            _ => format!("INSERT INTO t (id, v) VALUES ({id}, 'm-{id}-{id:0>100}')"),
                        };
                        let before = phase.load(SeqCst);
                        let began = Instant::now();
                        let answer = wire.ask(0x28, &body(&sql), 2);
                        if before == 1 && phase.load(SeqCst) == 1 {
                            waits[step].push(began.elapsed().as_nanos() as u64);
                        }
                        if step == 1 {
                            found = message(&answer);
                        }
                    }
                    all += 1;
                    done.fetch_add(1, SeqCst);
                }
                (queue, all, waits)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(n(4)));
    phase.store(1, SeqCst);
    let start = Instant::now();
    for second in 0..=n(5) {
        std::thread::sleep((start + Duration::from_secs(second)).saturating_duration_since(Instant::now()));
        println!("{} {}", done[0].load(SeqCst), done[1].load(SeqCst));
        std::io::stdout().flush().unwrap();
    }
    phase.store(2, SeqCst);
    let mut waits: [Vec<u64>; 4] = Default::default();
    let mut all = [0u64; 2];
    for thread in threads {
        let (queue, count, own) = thread.join().unwrap();
        all[usize::from(!queue)] += count;
        for (to, from) in waits.iter_mut().zip(own) {
            to.extend(from);
        }
    }
    let [push, read, ack, insert] = waits;
    println!(
        "{{\"queue_all\":{},\"insert_all\":{},{},{},{},{}}}",
        all[0],
        all[1],
        times("push", push),
        times("read", read),
        times("ack", ack),
        times("insert", insert)
    );
}
