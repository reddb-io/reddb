use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;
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
// held <addr> fill <rows> <connections> <pad>              table t of made-up rows and a small table s
// held <addr> run <rows> <readers> <first> <file>          one connection changes rows of t from <first> on, one rows of s, <readers> look up rows of t, until stdin ends or the server is gone
fn main() {
    let a: Vec<String> = std::env::args().collect();
    if a[2] == "ask" {
        let sql = std::fs::read_to_string(&a[3]).unwrap();
        Wire::open(&a[1]).ask(&sql, &[], None).unwrap();
        return;
    }
    let rows = a[3].parse::<u64>().unwrap();
    if a[2] == "fill" {
        let mut w = Wire::open(&a[1]);
        w.ask("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, pad TEXT)", &[], None).unwrap();
        w.ask("CREATE TABLE s (id INTEGER PRIMARY KEY, n INTEGER)", &[], None).unwrap();
        w.ask(&format!("INSERT INTO s (id, n) VALUES {}", (0..1000).map(|i| format!("({i}, 0)")).collect::<Vec<_>>().join(",")), &[], None).unwrap();
        let next = Arc::new(AtomicU64::new(0));
        let pad = "made up text ".repeat(100)[..a[5].parse::<usize>().unwrap()].to_string();
        let hands: Vec<_> = (0..a[4].parse::<u64>().unwrap()).map(|_| {
            let (addr, next, pad) = (a[1].clone(), next.clone(), pad.clone());
            std::thread::spawn(move || {
                let mut w = Wire::open(&addr);
                loop {
                    let from = next.fetch_add(500, SeqCst);
                    if from >= rows { return }
                    let v: Vec<String> = (from..from + 500).map(|i| format!("({i}, 0, '{pad}')")).collect();
                    w.ask(&format!("INSERT INTO t (id, n, pad) VALUES {}", v.join(",")), &[], None).unwrap();
                }
            })
        }).collect();
        for h in hands { h.join().unwrap() }
        return;
    }
    let readers = a[4].parse::<u64>().unwrap();
    let first = a[5].parse::<u64>().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let kinds: Vec<(&'static str, u64, u64)> = [("t", first, rows), ("s", 0, 1000)].into_iter().chain((0..readers).map(|_| ("r", 0, rows))).collect();
    let hands: Vec<_> = kinds.into_iter().enumerate().map(|(k, (kind, from, to))| {
        let (addr, stop) = (a[1].clone(), stop.clone());
        std::thread::spawn(move || {
            let mut w = Wire::open(&addr);
            let sql = if kind == "r" { "SELECT n FROM t WHERE id = $1".to_string() } else { format!("UPDATE {kind} SET n = n + 1 WHERE id = $1") };
            let (mut x, mut seen, mut all) = (0x9E3779B97F4A7C15u64 ^ (k as u64 + 1) * 7919, Vec::<u8>::new(), 0u64);
            while !stop.load(SeqCst) {
                x ^= x << 13; x ^= x >> 7; x ^= x << 17;
                let begun = clock();
                // Every fourth reader sums 5,000 rows, which keeps it in the table for a while.
                let from = from + x % (to - from);
                let answer = if kind == "r" && k % 4 == 0 { w.ask(&format!("SELECT SUM(n) AS n FROM t WHERE id >= {from} AND id < {}", from + 5000), &[], None) } else { w.ask(&sql, &[from as i64], None) };
                if answer.is_none() { break }
                let took = clock() - begun;
                all += 1;
                if kind != "r" || took > 5_000_000 { seen.extend_from_slice(&begun.to_le_bytes()); seen.extend_from_slice(&took.to_le_bytes()) }
                if kind != "r" { std::thread::sleep(Duration::from_millis(2)) }
            }
            (kind, seen, all)
        })
    }).collect();
    println!("ON");
    let mut byte = [0u8];
    while std::io::stdin().read(&mut byte).unwrap_or(0) == 1 {}
    stop.store(true, SeqCst);
    let mut out = std::collections::BTreeMap::<&str, (Vec<u8>, u64)>::new();
    for h in hands { let (kind, seen, all) = h.join().unwrap(); let e = out.entry(kind).or_default(); e.0.extend(seen); e.1 += all }
    for (kind, (seen, _)) in &out { std::fs::write(format!("{}.{kind}", a[6]), seen).unwrap() }
    println!("{{{}}}", out.iter().map(|(k, v)| format!("\"{k}\":{}", v.1)).collect::<Vec<_>>().join(","));
}
