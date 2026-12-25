// forms <pg|http|redwire> <text|values> <addr> <update|insert|read> <connections> <seconds> <first new id>
// One-row statements by the key as each protocol's clients send them. One thread
// and one open request for each connection. pg values = a named prepared
// statement, run again and again; http values = "params"; redwire values = $1.
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};
const TABLES: usize = 16;
const ROWS: u64 = 5000;
struct Link { s: TcpStream, kind: String, values: bool, buf: Vec<u8> }
fn cstr(out: &mut Vec<u8>, s: &str) { out.extend_from_slice(s.as_bytes()); out.push(0) }
impl Link {
    fn exact(&mut self, n: usize) { if self.buf.len() < n { self.buf.resize(n, 0) } self.s.read_exact(&mut self.buf[..n]).unwrap() }
    fn message(out: &mut Vec<u8>, tag: u8, body: &[u8]) { out.push(tag); out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes()); out.extend_from_slice(body) }
    /// Reads up to ReadyForQuery. Returns the number of rows.
    fn pg_ready(&mut self) -> usize {
        let mut rows = 0;
        loop {
            self.exact(5);
            let (tag, n) = (self.buf[0], u32::from_be_bytes(self.buf[1..5].try_into().unwrap()) as usize - 4);
            self.exact(n);
            if tag == b'E' { panic!("{}", String::from_utf8_lossy(&self.buf[..n])) }
            if tag == b'D' { rows += 1 }
            if tag == b'Z' { return rows }
        }
    }
    fn frame(&mut self, kind: u8, body: &[u8]) -> (u8, usize) {
        let mut o = (16 + body.len() as u32).to_le_bytes().to_vec();
        o.extend_from_slice(&[kind, 0, 0, 0]);
        o.extend_from_slice(&7u64.to_le_bytes());
        o.extend_from_slice(body);
        self.s.write_all(&o).unwrap();
        self.exact(16);
        let (kind, n) = (self.buf[4], u32::from_le_bytes(self.buf[..4].try_into().unwrap()) as usize - 16);
        self.exact(n);
        (kind, n)
    }
    fn open(kind: &str, values: bool, addr: &str, sql: &[String], args: usize) -> Link {
        let s = TcpStream::connect(addr).unwrap();
        s.set_nodelay(true).unwrap();
        let mut l = Link { s, kind: kind.into(), values, buf: vec![0; 1 << 16] };
        if kind == "pg" {
            let mut b = 196608u32.to_be_bytes().to_vec();
            cstr(&mut b, "user"); cstr(&mut b, "someone"); b.push(0);
            let mut o = (b.len() as u32 + 4).to_be_bytes().to_vec(); o.extend(b);
            l.s.write_all(&o).unwrap();
            l.pg_ready();
            if values {
                for (i, q) in sql.iter().enumerate() {
                    let (mut b, mut o) = (vec![], vec![]);
                    cstr(&mut b, &format!("s{i}")); cstr(&mut b, q);
                    b.extend_from_slice(&(args as i16).to_be_bytes());
                    for _ in 0..args { b.extend_from_slice(&20u32.to_be_bytes()) }
                    Link::message(&mut o, b'P', &b); Link::message(&mut o, b'S', &[]);
                    l.s.write_all(&o).unwrap();
                    l.pg_ready();
                }
            }
        }
        if kind == "redwire" {
            l.s.write_all(&[0xFE, 1]).unwrap();
            l.frame(0x10, br#"{"versions":[1],"auth_methods":["anonymous"],"features":1,"client_name":"forms"}"#);
            l.frame(0x13, b"{}");
        }
        l
    }
    /// Runs statement `at` with `args`, which stand in the text without `values`.
    fn ask(&mut self, at: usize, sql: &str, args: &[i64], read: bool) {
        let mut text = sql.to_string();
        if !self.values { for (i, a) in args.iter().enumerate().rev() { text = text.replace(&format!("${}", i + 1), &a.to_string()) } }
        match (self.kind.as_str(), self.values) {
            ("pg", true) => {
                let (mut b, mut o) = (vec![0], vec![]);
                cstr(&mut b, &format!("s{at}"));
                b.extend_from_slice(&1i16.to_be_bytes()); b.extend_from_slice(&1i16.to_be_bytes());
                b.extend_from_slice(&(args.len() as i16).to_be_bytes());
                for a in args { b.extend_from_slice(&8i32.to_be_bytes()); b.extend_from_slice(&a.to_be_bytes()) }
                b.extend_from_slice(&0i16.to_be_bytes());
                Link::message(&mut o, b'B', &b); Link::message(&mut o, b'E', &[0; 5]); Link::message(&mut o, b'S', &[]);
                self.s.write_all(&o).unwrap();
                assert!(self.pg_ready() == read as usize, "rows");
            }
            ("pg", false) => {
                let (mut b, mut o) = (vec![], vec![]);
                cstr(&mut b, &text); Link::message(&mut o, b'Q', &b);
                self.s.write_all(&o).unwrap();
                assert!(self.pg_ready() == read as usize, "rows");
            }
            ("http", values) => {
                let list = args.iter().map(|a| a.to_string()).collect::<Vec<_>>().join(",");
                let body = if values { format!("{{\"query\":\"{text}\",\"params\":[{list}]}}") } else { format!("{{\"query\":\"{text}\"}}") };
                let o = format!("POST /query HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len());
                self.s.write_all(o.as_bytes()).unwrap();
                let (mut have, mut want) = (0, usize::MAX);
                while have < want {
                    if have == self.buf.len() { self.buf.resize(have * 2, 0) }
                    let k = self.s.read(&mut self.buf[have..]).unwrap();
                    assert!(k > 0, "closed");
                    have += k;
                    if want == usize::MAX {
                        if let Some(e) = self.buf[..have].windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&self.buf[..e]).to_ascii_lowercase();
                            assert!(head.starts_with("http/1.1 200"), "{}", String::from_utf8_lossy(&self.buf[..have]));
                            let n: usize = head.split("content-length:").nth(1).expect("content-length").split("\r\n").next().unwrap().trim().parse().unwrap();
                            want = e + 4 + n;
                        }
                    }
                }
            }
            (_, values) => {
                let (kind, n) = if values {
                    let mut b = (text.len() as u32).to_le_bytes().to_vec();
                    b.extend_from_slice(text.as_bytes());
                    b.extend_from_slice(&(args.len() as u32).to_le_bytes());
                    for a in args { b.push(2); b.extend_from_slice(&a.to_le_bytes()) }
                    b.extend_from_slice(b"RQP2\x01");
                    self.frame(0x28, &b)
                } else { self.frame(1, text.as_bytes()) };
                assert!(kind == 2, "{}", String::from_utf8_lossy(&self.buf[..n]));
            }
        }
    }
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (conns, seconds, first) = (a[5].parse::<usize>().unwrap(), a[6].parse::<u64>().unwrap(), a[7].parse::<i64>().unwrap());
    let op = a[4].clone();
    let sql: Vec<String> = (0..TABLES).map(|t| match op.as_str() {
        "update" => format!("UPDATE t{t} SET amount = amount + $1 WHERE id = $2"),
        "set" => format!("UPDATE t{t} SET amount = $1 WHERE id = $2"),
        "insert" => format!("INSERT INTO t{t} (id, grp, amount) VALUES ($1, $2, $3)"),
        _ => format!("SELECT amount FROM t{t} WHERE id = $1"),
    }).collect();
    let (on, stop, gate) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::new(Barrier::new(conns + 1)));
    let hands: Vec<_> = (0..conns).map(|c| {
        let (a, op, sql, on, stop, gate) = (a.clone(), op.clone(), sql.clone(), on.clone(), stop.clone(), gate.clone());
        std::thread::Builder::new().stack_size(256 << 10).spawn(move || {
            let args = match op.as_str() { "update" | "set" => 2, "insert" => 3, _ => 1 };
            let mut l = Link::open(&a[1], a[2] == "values", &a[3], &sql, args);
            let mut x = 0x9E3779B97F4A7C15u64.wrapping_mul(c as u64 + 1) | 1;
            let (mut took, mut new) = (Vec::new(), first + c as i64);
            gate.wait();
            while !stop.load(SeqCst) {
                x ^= x << 13; x ^= x >> 7; x ^= x << 17;
                let (t, id) = ((x >> 8) as usize % TABLES, ((x >> 20) % ROWS) as i64);
                let started = Instant::now();
                match args {
                    2 => l.ask(t, &sql[t], &[if op == "set" { (x >> 40) as i64 % 100_000 } else { 1 }, id], false),
                    3 => { new += conns as i64; l.ask(t, &sql[t], &[new, new % 100, 0], false) }
                    _ => l.ask(t, &sql[t], &[id], true),
                }
                if on.load(SeqCst) { took.push(started.elapsed().as_nanos() as u32) }
            }
            (took, new)
        }).unwrap()
    }).collect();
    gate.wait();
    std::thread::sleep(Duration::from_secs(1));
    println!("ON");
    on.store(true, SeqCst);
    let started = Instant::now();
    std::thread::sleep(Duration::from_secs(seconds));
    on.store(false, SeqCst);
    let secs = started.elapsed().as_secs_f64();
    println!("OFF");
    stop.store(true, SeqCst);
    let (mut all, mut last) = (Vec::new(), first);
    for h in hands { let (v, n) = h.join().unwrap(); all.extend(v); last = last.max(n) }
    all.sort_unstable();
    let at = |p: f64| all[((all.len() - 1) as f64 * p) as usize] as f64 / 1e6;
    println!("{{\"per_s\":{:.0},\"p50\":{:.3},\"p99\":{:.3},\"max\":{:.1},\"next\":{}}}", all.len() as f64 / secs, at(0.5), at(0.99), at(1.0), last + conns as i64);
}
