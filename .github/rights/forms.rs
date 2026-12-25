//! writes ADDR insert|update CONNECTIONS WARM SECONDS ROWS FIRST: one row per request, one open request per connection.
//! After the warm-up it prints the number of confirmed writes every second, and the times at the end.
//! TOKEN is the session of a user that has logged in.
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
        let hello = format!("{{\"versions\":[1],\"auth_methods\":[\"{way}\"],\"features\":1,\"client_name\":\"writes\"}}");
        wire.ask(0x10, hello.as_bytes(), 0x11);
        wire.ask(0x13, proof.as_bytes(), 0x14);
        wire
    }

    fn ask(&mut self, kind: u8, body: &[u8], want: u8) {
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
    }
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn number(body: &mut Vec<u8>, value: u64) {
    body.push(2);
    body.extend_from_slice(&value.to_le_bytes());
}

fn sql(kind: u8, table: u64) -> String {
    match kind {
        0 => format!("SELECT id, grp, amount, note FROM t{table} WHERE id = $1"),
        1 => format!("UPDATE t{table} SET amount = amount + 1 WHERE id = $1"),
        _ => format!("INSERT INTO t{table} (id, grp, amount, note) VALUES ($1, $2, $3, $4)"),
    }
}

/// The values for a statement that is prepared on this connection.
fn bound(kind: u8, table: u64, id: u64) -> Vec<u8> {
    let mut body = Vec::with_capacity(260);
    body.extend_from_slice(&(kind as u32 * 1000 + table as u32).to_le_bytes());
    body.extend_from_slice(&(if kind == 2 { 4u16 } else { 1 }).to_le_bytes());
    for value in [id, id % 100, 0].iter().take(if kind == 2 { 3 } else { 1 }) {
        body.push(1);
        body.extend_from_slice(&value.to_le_bytes());
    }
    if kind == 2 {
        let text: String = (0..13).map(|k| format!("{:016x}", mix(id * 1_000_003 + k))).collect();
        body.push(3);
        body.extend_from_slice(&76u32.to_le_bytes());
        body.extend_from_slice(&text.as_bytes()[..76]);
    }
    body
}

/// 0 reads, 1 changes, 2 inserts.
fn body(kind: u8, table: u64, id: u64) -> Vec<u8> {
    let sql = sql(kind, table);
    let mut body = Vec::with_capacity(400);
    body.extend_from_slice(&(sql.len() as u32).to_le_bytes());
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&(if kind == 2 { 4u32 } else { 1 }).to_le_bytes());
    number(&mut body, id);
    if kind == 2 {
        number(&mut body, id % 100);
        number(&mut body, 0);
        let text: String = (0..13).map(|k| format!("{:016x}", mix(id * 1_000_003 + k))).collect();
        body.push(4);
        body.extend_from_slice(&76u32.to_le_bytes());
        body.extend_from_slice(&text.as_bytes()[..76]);
    }
    body.extend_from_slice(b"RQP2\x01");
    body
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let n = |k: usize| a[k].parse::<u64>().unwrap();
    let (changes, inserts) = a[1].split_once(',').map(|(c, i)| (c.parse::<u64>().unwrap(), i.parse::<u64>().unwrap())).unwrap();
    let (connections, rows, tables) = (n(2), n(5), n(7));
    // With CHANGES the window ends after that many INSERTs and UPDATEs, the first seconds included.
    let goal: u64 = std::env::var("CHANGES").map_or(0, |n| n.parse().unwrap());
    let changed = Arc::new(AtomicU64::new(0));
    let (next, phase, done) = (
        Arc::new(AtomicU64::new(n(6))),
        Arc::new(AtomicU8::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let threads: Vec<_> = (0..connections)
        .map(|k| {
            let (addr, next, phase, done) = (a[0].clone(), next.clone(), phase.clone(), done.clone());
            let changed = changed.clone();
            std::thread::spawn(move || {
                let mut wire = Wire::open(&addr);
                let prepared = std::env::var("FORM").is_ok_and(|form| form == "prepared");
                for (kind, table) in (0..3u8).flat_map(|kind| (0..tables).map(move |table| (kind, table))) {
                    if prepared {
                        let text = sql(kind, table);
                        let mut body = (kind as u32 * 1000 + table as u32).to_le_bytes().to_vec();
                        body.extend_from_slice(&(text.len() as u32).to_le_bytes());
                        body.extend_from_slice(text.as_bytes());
                        wire.ask(0x0D, &body, 0x0E);
                    }
                }
                let (mut all, mut waits, mut turn) = (0u64, [Vec::new(), Vec::new(), Vec::new()], k << 40);
                let mut slow: Vec<(u64, u64, u8)> = Vec::new();
                while phase.load(SeqCst) < 2 {
                    turn += 1;
                    let (dice, table) = (mix(turn ^ 0x55AA) % 100, mix(turn ^ 0x3333) % tables);
                    let kind = if dice < inserts { 2 } else if dice < inserts + changes { 1 } else { 0u8 };
                    let id = if kind == 2 { next.fetch_add(1, SeqCst) } else { mix(turn) % rows + 1 };
                    let body = if prepared { bound(kind, table, id) } else { body(kind, table, id) };
                    if goal > 0 && kind > 0 && changed.fetch_add(1, SeqCst) >= goal {
                        phase.store(2, SeqCst);
                        break;
                    }
                    let before = phase.load(SeqCst);
                    let began = Instant::now();
                    wire.ask(if prepared { 0x0F } else { 0x28 }, &body, 2);
                    all += 1;
                    done.fetch_add(1, SeqCst);
                    if before == 1 && phase.load(SeqCst) == 1 {
                        let waited = began.elapsed().as_nanos() as u64;
                        waits[kind as usize].push(waited);
                        if waited > 20_000_000 {
                            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
                            slow.push((now, waited / 1_000_000, kind));
                        }
                    }
                }
                (all, waits, slow)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_secs(n(3)));
    phase.store(1, SeqCst);
    let start = Instant::now();
    for second in 0..=n(4) {
        std::thread::sleep((start + Duration::from_secs(second)).saturating_duration_since(Instant::now()));
        if phase.load(SeqCst) == 2 {
            break;
        }
        println!("{}", done.load(SeqCst));
        std::io::stdout().flush().unwrap();
    }
    phase.store(2, SeqCst);
    let (mut all, mut waits) = (0, [Vec::new(), Vec::new(), Vec::new()]);
    let mut slow = Vec::new();
    for thread in threads {
        let (count, mine, late) = thread.join().unwrap();
        slow.extend(late);
        all += count;
        for (to, from) in waits.iter_mut().zip(mine) {
            to.extend(from);
        }
    }
    // Statements above 20 ms that ended within 50 ms of each other are one stop:
    // its end, how many, the longest, and how many of each kind.
    slow.sort_unstable();
    let mut stops: Vec<(u64, u64, u64, [u64; 3])> = Vec::new();
    for (at, ms, kind) in slow {
        if stops.last().is_none_or(|stop| at > stop.0 + 50) {
            stops.push((at, 0, 0, [0; 3]));
        }
        let stop = stops.last_mut().unwrap();
        (stop.0, stop.1, stop.2) = (at, stop.1 + 1, stop.2.max(ms));
        stop.3[kind as usize] += 1;
    }
    for (at, count, longest, kinds) in stops {
        println!("STOP {at} {count} {longest} {} {} {}", kinds[0], kinds[1], kinds[2]);
    }
    // What a request waits on average that arrives at a random moment: every
    // connection sends one statement after the other, so a wait of t counts t times.
    let squares: f64 = waits.iter().flatten().map(|&ns| (ns as f64 / 1000.0).powi(2)).sum();
    let random = squares / (2.0 * (n(4) * connections) as f64 * 1e6);
    let part = |waits: &mut Vec<u64>, thousandth: usize| {
        waits.sort_unstable();
        waits.get(waits.len() * thousandth / 1000).map_or(0, |ns| ns / 1000)
    };
    let half: Vec<u64> = waits.iter_mut().map(|waits| part(waits, 500)).collect();
    let most: Vec<u64> = waits.iter_mut().map(|waits| part(waits, 990)).collect();
    let last: Vec<u64> = waits.iter_mut().map(|waits| part(waits, 999)).collect();
    let longest: Vec<u64> = waits.iter().map(|waits| waits.last().map_or(0, |ns| ns / 1000)).collect();
    println!("{{\"all\":{all},\"p50_us\":{half:?},\"p99_us\":{most:?},\"p999_us\":{last:?},\"longest_us\":{longest:?},\"random_us\":{random:.0}}}");
}
