// load <addr> setup <tables> <rows>            16 tables with a key, made-up rows
// load <addr> run <tables> <rows> <connections> <seconds> <reads,updates,inserts> <first new id>
// load <addr> fill <connections> <rows>         one large table
// TOKEN: log in. TX=1: BEGIN and COMMIT around each statement. COLD=<rows>: the first connection reads the large table. WARM: seconds before the clock.
// One thread for each connection, one open request each. RedWire, SQL with values.
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};
struct Wire { s: std::net::TcpStream, n: u64, out: Vec<u8>, inp: Vec<u8> }
impl Wire {
    fn open(addr: &str) -> Wire {
        let s = std::net::TcpStream::connect(addr).unwrap();
        s.set_nodelay(true).unwrap();
        let mut w = Wire { s, n: 0, out: vec![], inp: vec![0; 1 << 16] };
        w.s.write_all(&[0xFE, 1]).unwrap();
        let token = std::env::var("TOKEN").ok();
        let way = if token.is_some() { "bearer" } else { "anonymous" };
        w.send(0x10, format!(r#"{{"versions":[1],"auth_methods":["{way}"],"features":1,"client_name":"load"}}"#).as_bytes());
        w.answer();
        w.send(0x13, token.map_or("{}".into(), |t| format!(r#"{{"token":"{t}"}}"#)).as_bytes());
        assert_eq!(w.answer().0, 0x14, "login");
        w
    }
    fn send(&mut self, kind: u8, body: &[u8]) {
        self.n += 1;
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
    fn ask(&mut self, sql: &str, numbers: &[i64], text: Option<&str>) -> usize {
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
        if kind != 2 || body.windows(11).take(200).any(|w| w == b"\"ok\":false,") { panic!("{sql}: {kind} {}", String::from_utf8_lossy(&body[..body.len().min(300)])) }
        n
    }
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let num = |i: usize| a[i].parse::<u64>().unwrap();
    let (tables, rows) = (num(3), num(4));
    if a[2] == "fill" {
        // One large table: <rows> of about 1 KB, over <connections>.
        Wire::open(&a[1]).ask("CREATE TABLE big (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL, note TEXT NOT NULL)", &[], None);
        let hands: Vec<_> = (0..tables).map(|c| { let addr = a[1].clone(); std::thread::spawn(move || {
            let (mut w, text) = (Wire::open(&addr), "made-up text ".repeat(76));
            for from in (c * 100..rows).step_by(100 * tables as usize) {
                let v: Vec<String> = (from..rows.min(from + 100)).map(|i| format!("({i},{},'{i} {text}')", i % 1000)).collect();
                w.ask(&format!("INSERT INTO big (id, amount, note) VALUES {}", v.join(",")), &[], None);
            }
        }) }).collect();
        for h in hands { h.join().unwrap() }
        return;
    }
    if a[2] == "setup" {
        let mut w = Wire::open(&a[1]);
        for t in 0..tables {
            w.ask(&format!("CREATE TABLE t{t} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)"), &[], None);
            for from in (0..rows).step_by(500) {
                let v: Vec<String> = (from..from + 500).map(|i| format!("({i},{},{},'made-up note of row {i}, long enough to be a row')", i % 100, i % 1000)).collect();
                w.ask(&format!("INSERT INTO t{t} (id, grp, amount, note) VALUES {}", v.join(",")), &[], None);
            }
        }
        return;
    }
    let env = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let (conns, seconds) = (num(5) as usize, num(6));
    let (cold, tx) = (env("COLD"), env("TX") == 1);
    let mix: Vec<u64> = a[7].split(',').map(|x| x.parse().unwrap()).collect();
    let next = Arc::new(AtomicU64::new(num(8)));
    let (on, stop, gate) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::new(Barrier::new(conns + 1)));
    let hands: Vec<_> = (0..conns).map(|c| {
        let (addr, mix, next, on, stop, gate) = (a[1].clone(), mix.clone(), next.clone(), on.clone(), stop.clone(), gate.clone());
        std::thread::Builder::new().stack_size(256 << 10).spawn(move || {
            let mut w = Wire::open(&addr);
            let mut x = 0x9E3779B97F4A7C15u64.wrapping_mul(c as u64 + 1) | 1;
            let sql: Vec<[String; 3]> = (0..tables).map(|t| [format!("SELECT amount, note FROM t{t} WHERE id = $1"), format!("UPDATE t{t} SET amount = amount + 1 WHERE id = $1"), format!("INSERT INTO t{t} (id, grp, amount, note) VALUES ($1, $2, $3, $4)")]).collect();
            let mut took: [Vec<u32>; 4] = Default::default();
            gate.wait();
            while !stop.load(SeqCst) {
                x ^= x << 13; x ^= x >> 7; x ^= x << 17;
                let (t, id, p) = ((x >> 8) % tables, (x >> 20) % rows, (x >> 45) % 100);
                let kind = if cold > 0 && c < env("COLDS").max(1) as usize { 3 } else if p < mix[0] { 0 } else if p < mix[0] + mix[1] { 1 } else { 2 };
                let started = Instant::now();
                if tx { w.ask("BEGIN", &[], None); }
                match kind {
                    3 => assert!(w.ask("SELECT amount, note FROM big WHERE id = $1", &[((x >> 16) % cold) as i64], None) > 900, "no row"),
                    0 => assert!(w.ask(&sql[t as usize][0], &[id as i64], None) > 60, "no row"),
                    1 => { w.ask(&sql[t as usize][1], &[id as i64], None); }
                    _ => { let i = next.fetch_add(1, SeqCst) as i64; w.ask(&sql[t as usize][2], &[i, i % 100, 0], Some("made-up note of a new row, long enough to be a row")); }
                }
                if tx { w.ask("COMMIT", &[], None); }
                if on.load(SeqCst) { took[kind].push(started.elapsed().as_nanos() as u32) }
            }
            took
        }).unwrap()
    }).collect();
    gate.wait();
    std::thread::sleep(Duration::from_secs(env("WARM").max(2)));
    println!("ON");
    on.store(true, SeqCst);
    let started = Instant::now();
    std::thread::sleep(Duration::from_secs(seconds));
    on.store(false, SeqCst);
    let took = started.elapsed().as_secs_f64();
    println!("OFF");
    stop.store(true, SeqCst);
    let mut all: [Vec<u32>; 4] = Default::default();
    for h in hands { for (i, v) in h.join().unwrap().into_iter().enumerate() { all[i].extend(v) } }
    let mut out = vec![format!("\"per_s\":{:.0},\"next\":{}", all.iter().map(|v| v.len()).sum::<usize>() as f64 / took, next.load(SeqCst))];
    for (i, k) in ["read", "update", "insert", "cold"].iter().enumerate() {
        let v = &mut all[i];
        v.sort_unstable();
        let at = |p: f64| if v.is_empty() { 0.0 } else { v[((v.len() - 1) as f64 * p) as usize] as f64 / 1e6 };
        out.push(format!("\"{k}\":{{\"n\":{},\"p50\":{:.3},\"p99\":{:.3},\"max\":{:.1},\"mean\":{:.3}}}", v.len(), at(0.5), at(0.99), at(1.0), v.iter().map(|x| *x as f64).sum::<f64>() / v.len().max(1) as f64 / 1e6));
    }
    println!("{{{}}}", out.join(","));
}
