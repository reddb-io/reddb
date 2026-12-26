//! many-rows ADDR CONNECTIONS ROWS_EACH TABLES SECONDS: INSERTs of many new rows, one open request per connection.
//! Prints the number of confirmed rows every half second, and one line of JSON at the end.
//! It ends without an error when the server goes away: the last number is what was confirmed.
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Wire {
    stream: TcpStream,
    count: u64,
    buffer: Vec<u8>,
}

impl Wire {
    fn open(addr: &str) -> std::io::Result<Wire> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        let mut wire = Wire { stream, count: 0, buffer: Vec::new() };
        wire.stream.write_all(&[0xFE, 1])?;
        let hello = "{\"versions\":[1],\"auth_methods\":[\"anonymous\"],\"features\":1,\"client_name\":\"rows\"}";
        wire.ask(0x10, hello.as_bytes(), 0x11)?;
        wire.ask(0x13, b"{}", 0x14)?;
        Ok(wire)
    }

    fn ask(&mut self, kind: u8, body: &[u8], want: u8) -> std::io::Result<()> {
        self.count += 1;
        self.buffer.clear();
        self.buffer.extend_from_slice(&(16 + body.len() as u32).to_le_bytes());
        self.buffer.extend_from_slice(&[kind, 0, 0, 0]);
        self.buffer.extend_from_slice(&self.count.to_le_bytes());
        self.buffer.extend_from_slice(body);
        self.stream.write_all(&self.buffer)?;
        let mut head = [0; 16];
        self.stream.read_exact(&mut head)?;
        self.buffer.resize(u32::from_le_bytes(head[..4].try_into().unwrap()) as usize - 16, 0);
        self.stream.read_exact(&mut self.buffer)?;
        let text = String::from_utf8_lossy(&self.buffer);
        assert!(head[4] == want && !text.contains("\"ok\":false"), "answer {:#x} {}", head[4], &text[..text.len().min(400)]);
        Ok(())
    }
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// `grp` is spread over a million values, so an index on it is changed everywhere.
fn statement(table: u64, first: u64, rows: u64) -> Vec<u8> {
    let mut sql = String::with_capacity(rows as usize * 150);
    let _ = write!(sql, "INSERT INTO t{table} (id, grp, amount, note) VALUES ");
    for id in first..first + rows {
        let r = mix(id);
        let comma = if id == first { "" } else { ", " };
        let _ = write!(sql, "{comma}({id}, {}, {}, '{r:016x}{:016x}{:016x}{:016x}{:016x}{:016x}')", r % 1_000_000, id % 1000, mix(r), mix(r + 1), mix(r + 2), mix(r + 3), mix(r + 4));
    }
    let mut body = Vec::with_capacity(sql.len() + 16);
    body.extend_from_slice(&(sql.len() as u32).to_le_bytes());
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(b"RQP2\x01");
    body
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let n = |k: usize| a[k].parse::<u64>().unwrap();
    let (connections, rows, tables, seconds) = (n(1), n(2), n(3), n(4));
    let next: Arc<Vec<AtomicU64>> = Arc::new((0..tables).map(|_| AtomicU64::new(0)).collect());
    let (stop, done, gone) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let began = Instant::now();
    let threads: Vec<_> = (0..connections)
        .map(|k| {
            let (addr, next, stop, done, gone) = (a[0].clone(), next.clone(), stop.clone(), done.clone(), gone.clone());
            std::thread::spawn(move || {
                let mut waits: Vec<u64> = Vec::new();
                let mut wire = Wire::open(&addr).unwrap();
                let table = k % tables;
                while !stop.load(SeqCst) {
                    let first = next[table as usize].fetch_add(rows, SeqCst) + 1;
                    let body = statement(table, first, rows);
                    let sent = Instant::now();
                    if wire.ask(0x28, &body, 2).is_err() {
                        gone.fetch_add(1, SeqCst);
                        break;
                    }
                    waits.push(sent.elapsed().as_micros() as u64);
                    done.fetch_add(rows, SeqCst);
                }
                waits
            })
        })
        .collect();
    for half in 1..=2 * seconds {
        std::thread::sleep((began + Duration::from_millis(500 * half)).saturating_duration_since(Instant::now()));
        println!("{}", done.load(SeqCst));
        std::io::stdout().flush().unwrap();
        if gone.load(SeqCst) == connections {
            break;
        }
    }
    let took = began.elapsed().as_secs_f64();
    stop.store(true, SeqCst);
    let mut waits: Vec<u64> = threads.into_iter().flat_map(|t| t.join().unwrap()).collect();
    waits.sort_unstable();
    let part = |thousandth: usize| waits.get(waits.len() * thousandth / 1000).copied().unwrap_or(0) as f64 / 1000.0;
    println!("{{\"rows\":{},\"seconds\":{took:.1},\"p50_ms\":{:.1},\"p99_ms\":{:.1},\"longest_ms\":{:.1},\"gone\":{}}}", done.load(SeqCst), part(500), part(990), waits.last().copied().unwrap_or(0) as f64 / 1000.0, gone.load(SeqCst));
}
