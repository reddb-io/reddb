use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};
#[repr(C)]
struct Time { s: i64, n: i64 }
extern "C" { fn clock_gettime(clock: i32, t: *mut Time) -> i32; }
/// CLOCK_MONOTONIC: the server's process reads the same clock, so the number of a frame says when it left.
fn clock() -> u64 { let mut t = Time { s: 0, n: 0 }; unsafe { clock_gettime(1, &mut t) }; t.s as u64 * 1_000_000_000 + t.n as u64 }
struct Wire { s: std::net::TcpStream, n: u64, out: Vec<u8>, inp: Vec<u8> }
impl Wire {
    fn open(addr: &str) -> Wire {
        let s = std::net::TcpStream::connect(addr).unwrap();
        s.set_nodelay(true).unwrap();
        let mut w = Wire { s, n: 0, out: vec![], inp: vec![0; 1 << 16] };
        w.s.write_all(&[0xFE, 1]).unwrap();
        w.send(0x10, br#"{"versions":[1],"auth_methods":["anonymous"],"features":1,"client_name":"load"}"#);
        w.answer();
        w.send(0x13, b"{}");
        w.answer();
        w
    }
    fn send(&mut self, kind: u8, body: &[u8]) {
        self.n = clock();
        self.out.clear();
        self.out.extend_from_slice(&(16 + body.len() as u32).to_le_bytes());
        self.out.extend_from_slice(&[kind, 0, 0, 0]);
        self.out.extend_from_slice(&self.n.to_le_bytes());
        self.out.extend_from_slice(body);
        let _ = self.s.write_all(&self.out);
    }
    fn answer(&mut self) -> (u8, usize) { self.try_answer().expect("closed") }
    fn try_answer(&mut self) -> Option<(u8, usize)> {
        let (mut have, mut want) = (0, 16);
        while have < want {
            let k = self.s.read(&mut self.inp[have..]).ok()?;
            if k == 0 { return None }
            have += k;
            if want == 16 && have >= 16 {
                want = u32::from_le_bytes(self.inp[..4].try_into().unwrap()) as usize;
                if want > self.inp.len() { self.inp.resize(want, 0) }
            }
        }
        Some((self.inp[4], want))
    }
    fn ask(&mut self, sql: &str, numbers: &[i64], text: Option<&str>) -> Option<usize> {
        let mut b = Vec::with_capacity(sql.len() + 64);
        b.extend_from_slice(&(sql.len() as u32).to_le_bytes());
        b.extend_from_slice(sql.as_bytes());
        b.extend_from_slice(&((numbers.len() + text.is_some() as usize) as u32).to_le_bytes());
        for x in numbers { b.push(2); b.extend_from_slice(&x.to_le_bytes()) }
        if let Some(t) = text { b.push(4); b.extend_from_slice(&(t.len() as u32).to_le_bytes()); b.extend_from_slice(t.as_bytes()) }
        b.extend_from_slice(b"RQP2\x01");
        self.send(0x28, &b);
        let (kind, n) = self.try_answer()?;
        let body = &self.inp[16..n];
        if kind != 2 || body.windows(11).take(200).any(|w| w == b"\"ok\":false,") { panic!("{sql}: {kind} {}", String::from_utf8_lossy(&body[..body.len().min(300)])) }
        Some(n)
    }
}
// save <addr> fill <rows> <connections>    a table t of made-up rows, 500 rows for each INSERT, and a small table s
// save <addr> pulse <rows>                 one connection changes rows of t and one rows of s, until stdin ends or the server is gone
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let rows = a[3].parse::<u64>().unwrap();
    if a[2] == "fill" {
        let mut w = Wire::open(&a[1]);
        w.ask("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, pad TEXT)", &[], None).unwrap();
        w.ask("CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER)", &[], None).unwrap();
        w.ask(&format!("INSERT INTO s (id, n) VALUES {}", (0..1000).map(|i| format!("({i}, 0)")).collect::<Vec<_>>().join(",")), &[], None).unwrap();
        let next = Arc::new(AtomicU64::new(0));
        let hands: Vec<_> = (0..a[4].parse::<u64>().unwrap()).map(|_| {
            let (addr, next) = (a[1].clone(), next.clone());
            std::thread::spawn(move || {
                let mut w = Wire::open(&addr);
                loop {
                    let from = next.fetch_add(500, SeqCst);
                    if from >= rows { return }
                    let v: Vec<String> = (from..from + 500).map(|i| format!("({i}, 0, 'made up text that is as long as a short note, about eighty characters in a row')")).collect();
                    w.ask(&format!("INSERT INTO t (id, n, pad) VALUES {}", v.join(",")), &[], None).unwrap();
                }
            })
        }).collect();
        for h in hands { h.join().unwrap() }
        return;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let (begun, over) = (Instant::now(), Arc::new(AtomicU64::new(u64::MAX)));
    let hands: Vec<_> = [("t", rows), ("s", 1000)].into_iter().map(|(table, rows)| {
        let (addr, stop, over) = (a[1].clone(), stop.clone(), over.clone());
        std::thread::spawn(move || {
            let mut w = Wire::open(&addr);
            let sql = format!("UPDATE {table} SET n = n + 1 WHERE id = $1");
            let (mut x, mut took, mut all) = (0x9E3779B97F4A7C15u64 ^ rows, Vec::new(), 0u64);
            while !stop.load(SeqCst) {
                x ^= x << 13; x ^= x >> 7; x ^= x << 17;
                let t = Instant::now();
                let during = over.load(SeqCst) == u64::MAX;
                if w.ask(&sql, &[(x % rows) as i64], None).is_none() { break }
                all += 1;
                if during { took.push(t.elapsed().as_nanos() as u64) }
                std::thread::sleep(Duration::from_millis(2));
            }
            let n = took.len(); took.sort_unstable();
            let at = |p: f64| if n == 0 { 0.0 } else { took[((n - 1) as f64 * p) as usize] as f64 / 1e6 };
            format!("\"{table}\":{{\"n\":{all},\"during\":{n},\"p50\":{:.2},\"p99\":{:.1},\"max\":{:.0},\"over_1s\":{}}}", at(0.5), at(0.99), at(1.0), took.iter().filter(|x| **x > 1_000_000_000).count())
        })
    }).collect();
    println!("ON");
    let mut byte = [0u8];
    while std::io::stdin().read(&mut byte).unwrap_or(0) == 1 { over.store(begun.elapsed().as_nanos() as u64, SeqCst) }
    stop.store(true, SeqCst);
    println!("{{{}}}", hands.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>().join(","));
}
