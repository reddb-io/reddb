// Build with -C panic=abort so an invalid warmup reply cannot strand the barrier.
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

fn fetch(
    s: &mut BufReader<TcpStream>,
    req: &[u8],
    expected: &[u8],
    hdr: &mut String,
    body: &mut [u8],
) {
    s.get_mut().write_all(req).unwrap();
    let mut size = 0;
    let mut no_store = false;
    for row in 0..80 {
        hdr.clear();
        let bytes = s.by_ref().take(8192).read_line(hdr).unwrap();
        assert!(bytes > 0 && hdr.ends_with("\r\n"));
        if row == 0 {
            assert!(hdr.starts_with("HTTP/1.1 200 "), "{hdr}");
        }
        if hdr == "\r\n" {
            break;
        }
        if let Some((k, v)) = hdr.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                size = v.trim().parse::<usize>().unwrap();
            }
            if k.eq_ignore_ascii_case("cache-control") {
                no_store = v.trim() == "no-store";
            }
        }
    }
    assert_eq!(size, expected.len());
    assert!(no_store);
    s.read_exact(&mut body[..size]).unwrap();
    assert!(
        expected == &body[..size],
        "cache GET returned unexpected bytes"
    );
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let clients = args.get(5).map_or(32, |s| s.parse::<usize>().unwrap());
    let port = args[1].parse::<u16>().unwrap();
    let n = args[2].parse::<usize>().unwrap();
    assert!(clients.is_power_of_two() && clients <= 64 && n >= clients && n % clients == 0);
    let rate = args[3].parse::<u64>().unwrap();
    let hot = args[4] == "l1";

    let rows: Vec<_> = std::fs::read_to_string("expected")
        .unwrap()
        .lines()
        .enumerate()
        .map(|(i, line)| {
            let req = format!(
                "GET /cache/ns/bench/key{i:02} HTTP/1.1\r\nHost: localhost\r\n\
                 Content-Type: application/json\r\nContent-Length: 0\r\n\r\n"
            );
            (req.into_bytes(), line.as_bytes().to_vec())
        })
        .collect();
    assert_eq!(rows.len(), 64);
    let ready = Barrier::new(clients + 1);
    let epoch = std::sync::OnceLock::new();
    let start = Barrier::new(clients + 1);
    let (all, elapsed) = thread::scope(|scope| {
        let workers: Vec<_> = (0..clients)
            .map(|lane| {
                let (rows, ready, epoch, start) = (&rows, &ready, &epoch, &start);
                scope.spawn(move || {
                    let sock = TcpStream::connect(("127.0.0.1", port)).unwrap();
                    sock.set_nodelay(true).unwrap();
                    sock.set_write_timeout(Some(Duration::from_secs(20)))
                        .unwrap();
                    sock.set_read_timeout(Some(Duration::from_secs(20)))
                        .unwrap();
                    let mut s = BufReader::new(sock);
                    let mut buf = vec![0; rows.iter().map(|r| r.1.len()).max().unwrap()];
                    let mut hdr = String::with_capacity(512);
                    let mut v = Vec::with_capacity(n.div_ceil(clients));
                    let mut get = |i: usize| {
                        let idx = if hot { 0 } else { i % 64 };
                        fetch(&mut s, &rows[idx].0, &rows[idx].1, &mut hdr, &mut buf)
                    };
                    for i in 0..16 {
                        get(lane + i * clients);
                    }
                    ready.wait();
                    start.wait();
                    let base: Instant = *epoch.get().unwrap();
                    for i in (lane..n).step_by(clients) {
                        let at = if rate == 0 {
                            Instant::now()
                        } else {
                            let t = base + Duration::from_nanos(i as u64 * 1_000_000_000 / rate);
                            if let Some(dt) = t.checked_duration_since(Instant::now()) {
                                thread::sleep(dt);
                            }
                            t
                        };
                        let sent = Instant::now();
                        get(i);
                        let end = Instant::now();
                        v.push([
                            (end - sent).as_nanos() as u64,
                            (end - at).as_nanos() as u64,
                            (sent - at).as_nanos() as u64,
                        ]);
                    }
                    v
                })
            })
            .collect();
        ready.wait();
        let clock = Instant::now()
            + if rate > 0 {
                Duration::from_millis(10)
            } else {
                Duration::ZERO
            };
        epoch.set(clock).unwrap();
        start.wait();
        let samples = workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>();
        let elapsed = clock.elapsed().as_secs_f64();
        (samples.into_iter().flatten().collect::<Vec<_>>(), elapsed)
    });
    assert_eq!(all.len(), n);
    print!("{} {:.3}", n, n as f64 / elapsed);
    for col in 0..3 {
        let mut v = all.iter().map(|r| r[col]).collect::<Vec<_>>();
        v.sort_unstable();
        for q in [500, 950, 990, 999] {
            print!(" {:.6}", v[(n * q).div_ceil(1000) - 1] as f64 / 1e6);
        }
    }
    println!();
}
