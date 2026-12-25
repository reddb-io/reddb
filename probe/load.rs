// load <addr> setup <tables> <rows>            16 tables with a key, made-up rows
// load <addr> run <tables> <rows> <connections> <seconds> <reads,updates,inserts> <first new id>
// One thread for each connection, one open request each. RedWire, SQL with values.
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier};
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
        self.s.write_all(&self.out).unwrap();
    }
    fn answer(&mut self) -> (u8, usize) {
        let (mut have, mut want) = (0, 16);
        while have < want {
            let k = self.s.read(&mut self.inp[have..]).unwrap();
            assert!(k > 0, "closed");
            have += k;
            if want == 16 && have >= 16 {
                want = u32::from_le_bytes(self.inp[..4].try_into().unwrap()) as usize;
                if want > self.inp.len() { self.inp.resize(want, 0) }
            }
        }
        (self.inp[4], want)
    }
    fn ask(&mut self, sql: &str, numbers: &[i64], text: Option<&str>) -> usize { self.try_ask(sql, numbers, text).unwrap_or_else(|e| panic!("{e}")) }
    fn try_ask(&mut self, sql: &str, numbers: &[i64], text: Option<&str>) -> Result<usize, String> {
        let mut b = Vec::with_capacity(sql.len() + 64);
        b.extend_from_slice(&(sql.len() as u32).to_le_bytes());
        b.extend_from_slice(sql.as_bytes());
        b.extend_from_slice(&((numbers.len() + text.is_some() as usize) as u32).to_le_bytes());
        for x in numbers { b.push(2); b.extend_from_slice(&x.to_le_bytes()) }
        if let Some(t) = text { b.push(4); b.extend_from_slice(&(t.len() as u32).to_le_bytes()); b.extend_from_slice(t.as_bytes()) }
        b.extend_from_slice(b"RQP2\x01");
        self.send(0x28, &b);
        let (kind, n) = self.answer();
        let body = &self.inp[16..n];
        if kind != 2 || body.windows(11).take(200).any(|w| w == b"\"ok\":false,") { return Err(format!("{sql}: {kind} {}", String::from_utf8_lossy(&body[..body.len().min(300)]))) }
        Ok(n)
    }
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let num = |i: usize| a[i].parse::<u64>().unwrap();
    let (tables, rows) = (num(3), num(4));
    // PAD: bytes added to every text. The server may then refuse a write for memory; it is counted.
    let pad = std::env::var("PAD").map_or(0, |x| x.parse::<usize>().unwrap()); let (batch, more) = (if pad > 0 { 50 } else { 500 }, "x".repeat(pad));
    if a[2] == "setup" {
        let mut w = Wire::open(&a[1]);
        for t in 0..tables {
            w.ask(&format!("CREATE TABLE t{t} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)"), &[], None);
            for from in (0..rows).step_by(batch) {
                let v: Vec<String> = (from..from + batch as u64).map(|i| format!("({i},{},{},'made-up note of row {i}, long enough to be a row{more}')", i % 100, i % 1000)).collect();
                w.ask(&format!("INSERT INTO t{t} (id, grp, amount, note) VALUES {}", v.join(",")), &[], None);
            }
        }
        return;
    }
    let (conns, seconds) = (num(5) as usize, num(6));
    let mix: Vec<u64> = a[7].split(',').map(|x| x.parse().unwrap()).collect();
    let next = Arc::new(AtomicU64::new(num(8)));
    let (on, stop, gate) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::new(Barrier::new(conns + 1)));
    let hands: Vec<_> = (0..conns).map(|c| {
        let (addr, mix, next, on, stop, gate) = (a[1].clone(), mix.clone(), next.clone(), on.clone(), stop.clone(), gate.clone());
        let note = format!("made-up note of a new row, long enough to be a row{more}");
        std::thread::Builder::new().stack_size(256 << 10).spawn(move || {
            let mut w = Wire::open(&addr);
            let mut x = 0x9E3779B97F4A7C15u64.wrapping_mul(c as u64 + 1) | 1;
            let sql: Vec<[String; 3]> = (0..tables).map(|t| [format!("SELECT amount, note FROM t{t} WHERE id = $1"), format!("UPDATE t{t} SET amount = amount + 1 WHERE id = $1"), format!("INSERT INTO t{t} (id, grp, amount, note) VALUES ($1, $2, $3, $4)")]).collect();
            let mut took: [Vec<u32>; 3] = Default::default();
            let mut ends: Vec<(u64, u32)> = vec![];
            let mut refused: Vec<String> = vec![];
            gate.wait();
            while !stop.load(SeqCst) {
                x ^= x << 13; x ^= x >> 7; x ^= x << 17;
                let (t, id, p) = ((x >> 8) % tables, (x >> 20) % rows, (x >> 45) % 100);
                let kind = if p < mix[0] { 0 } else if p < mix[0] + mix[1] { 1 } else { 2 };
                let started = Instant::now();
                match kind {
                    0 => assert!(w.ask(&sql[t as usize][0], &[id as i64], None) > 60, "no row"),
                    1 => if let Err(e) = w.try_ask(&sql[t as usize][1], &[id as i64], None) { assert!(pad > 0, "{e}"); refused.push(e) },
                    _ => { let i = next.fetch_add(1, SeqCst) as i64; if let Err(e) = w.try_ask(&sql[t as usize][2], &[i, i % 100, 0], Some(&note)) { assert!(pad > 0, "{e}"); refused.push(e) } }
                }
                if on.load(SeqCst) { let n = started.elapsed().as_nanos() as u32; took[kind].push(n); if kind > 0 && n > 30_000_000 { ends.push((clock() / 1_000_000, n / 1_000_000)) } }
            }
            (took, refused, ends)
        }).unwrap()
    }).collect();
    gate.wait();
    std::thread::sleep(Duration::from_secs(2));
    println!("ON");
    on.store(true, SeqCst);
    let started = Instant::now();
    std::thread::sleep(Duration::from_secs(seconds));
    on.store(false, SeqCst);
    let took = started.elapsed().as_secs_f64();
    println!("OFF");
    stop.store(true, SeqCst);
    let mut all: [Vec<u32>; 3] = Default::default();
    let mut refused = vec![];
    let mut ends: Vec<(u64, u32)> = vec![];
    for h in hands { let (took, no, late) = h.join().unwrap(); ends.extend(late); refused.extend(no); for (i, v) in took.into_iter().enumerate() { all[i].extend(v) } }
    if let Some(e) = refused.first() { eprintln!("REFUSED {} {}", refused.len(), &e[..e.len().min(400)]) }
    let mut out = vec![format!("\"per_s\":{:.0},\"next\":{},\"refused\":{}", all.iter().map(|v| v.len()).sum::<usize>() as f64 / took, next.load(SeqCst), refused.len())];
    for (i, k) in ["read", "update", "insert"].iter().enumerate() {
        let v = &mut all[i];
        v.sort_unstable();
        let at = |p: f64| if v.is_empty() { 0.0 } else { v[((v.len() - 1) as f64 * p) as usize] as f64 / 1e6 };
        out.push(format!("\"{k}\":{{\"n\":{},\"p50\":{:.3},\"p99\":{:.3},\"max\":{:.1},\"mean\":{:.3}}}", v.len(), at(0.5), at(0.99), at(1.0), v.iter().map(|x| *x as f64).sum::<f64>() / v.len().max(1) as f64 / 1e6));
    }
    // Writes above 30 ms, and the pauses they belong to: a gap of 20 ms between two ends starts a new pause.
    ends.sort_unstable();
    let pauses = ends.windows(2).filter(|w| w[1].0 - w[0].0 > 20).count() + !ends.is_empty() as usize;
    out.push(format!("\"slow_writes\":{},\"pauses\":{pauses},\"late\":[{}]", ends.len(), ends.iter().map(|(e, d)| format!("[{e},{d}]")).collect::<Vec<_>>().join(",")));
    println!("{{{}}}", out.join(","));
}
