//! queues ADDR cycle|push CONNECTIONS WARM SECONDS WAITING: `QUEUE PUSH` and then `QUEUE POP` of one message, or
//! `QUEUE PUSH` alone; one open request per connection. Every message has a number. One connection
//! checks the order, several check that no message comes twice.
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
        let hello = format!("{{\"versions\":[1],\"auth_methods\":[\"{way}\"],\"features\":1,\"client_name\":\"queues\"}}");
        wire.ask(0x10, hello.as_bytes(), 0x11);
        wire.ask(0x13, proof.as_bytes(), 0x14);
        wire
    }

    fn ask(&mut self, kind: u8, body: &[u8], want: u8) -> String {
        self.count += 1;
        self.buffer.clear();
        self.buffer.extend_from_slice(&(16 + body.len() as u32).to_le_bytes());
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
        assert!(head[4] == want && !text.contains("\"ok\":false"), "answer {:#x} {text}", head[4]);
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

/// The number of the message `m-<number>-...` in an answer.
fn number(answer: &str) -> u64 {
    let at = answer.find("m-").unwrap_or_else(|| panic!("no message in {answer}")) + 2;
    let digits: String = answer[at..].chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().unwrap()
}

fn times(name: &str, mut waits: Vec<u64>) -> String {
    waits.sort_unstable();
    let at = |part: usize| waits.get(waits.len() * part / 100).map_or(0, |t| t / 1000);
    format!("\"{name}_p50_us\":{},\"{name}_p99_us\":{}", at(50), at(99))
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let n = |k: usize| a[k].parse::<u64>().unwrap();
    let (cycle, connections, waiting) = (a[1] == "cycle", n(2), n(5));
    let (next, phase, done) = (
        Arc::new(AtomicU64::new(waiting + 1)),
        Arc::new(AtomicU8::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let threads: Vec<_> = (0..connections)
        .map(|_| {
            let (addr, next, phase, done) = (a[0].clone(), next.clone(), phase.clone(), done.clone());
            std::thread::spawn(move || {
                let mut wire = Wire::open(&addr);
                let (mut all, mut pushes, mut pops, mut got) = (0u64, Vec::new(), Vec::new(), Vec::new());
                while phase.load(SeqCst) < 2 {
                    let id = next.fetch_add(1, SeqCst);
                    let push = body(&format!("QUEUE PUSH q 'm-{id}-{:0>100}'", id));
                    let before = phase.load(SeqCst);
                    let began = Instant::now();
                    wire.ask(0x28, &push, 2);
                    let pushed = began.elapsed();
                    if cycle {
                        got.push(number(&wire.ask(0x28, &body("QUEUE POP q"), 2)));
                    }
                    let both = began.elapsed();
                    all += 1;
                    done.fetch_add(1, SeqCst);
                    if before == 1 && phase.load(SeqCst) == 1 {
                        pushes.push(pushed.as_nanos() as u64);
                        pops.push((both - pushed).as_nanos() as u64);
                    }
                }
                (all, pushes, pops, got)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(n(3)));
    phase.store(1, SeqCst);
    let start = Instant::now();
    for second in 0..=n(4) {
        std::thread::sleep((start + Duration::from_secs(second)).saturating_duration_since(Instant::now()));
        println!("{}", done.load(SeqCst));
        std::io::stdout().flush().unwrap();
    }
    phase.store(2, SeqCst);
    let (mut all, mut pushes, mut pops, mut got) = (0, Vec::new(), Vec::new(), Vec::new());
    for thread in threads {
        let (count, a, b, c) = thread.join().unwrap();
        all += count;
        pushes.extend(a);
        pops.extend(b);
        got.extend(c);
    }
    if connections == 1 {
        assert!(got.iter().copied().eq(1..=got.len() as u64), "messages out of order");
    }
    let count = got.len();
    got.sort_unstable();
    got.dedup();
    assert_eq!(count, got.len(), "a message came twice");
    println!("{{\"all\":{all},\"popped\":{count},{},{}}}", times("push", pushes), times("pop", pops));
}
