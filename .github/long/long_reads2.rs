//! What does the longest read of a mixed load wait for? Not for main.
//! Each long read is split into: on a processor, waiting for a processor,
//! and the rest (a lock or the disk). The log shows the checkpoints.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::*;

const TABLES: u64 = 16;
const ROWS: u64 = 12_500;

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(default)
}

fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_micros() as u64
}

/// Nanoseconds on a processor, and waiting for one, of this thread.
fn processor() -> (u64, u64) {
    let text = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
    let mut numbers = text.split(' ').filter_map(|text| text.parse().ok());
    (numbers.next().unwrap_or(0), numbers.next().unwrap_or(0))
}

fn next(random: &mut u64) -> u64 {
    *random ^= *random << 13;
    *random ^= *random >> 7;
    *random ^= *random << 17;
    *random
}

fn percentile(sorted: &[u64], part: f64) -> f64 {
    let index = ((sorted.len() as f64 - 1.0) * part).max(0.0) as usize;
    sorted.get(index).copied().unwrap_or(0) as f64 / 1_000.0
}

/// Stacks of all threads at the moment a read is already late.
mod stacks {
    use super::*;
    use std::sync::atomic::{AtomicPtr, AtomicUsize};
    pub const CLIENTS: usize = 64;
    pub static STARTED: [AtomicU64; CLIENTS] = [const { AtomicU64::new(0) }; CLIENTS];
    pub static THREAD: [AtomicU64; CLIENTS] = [const { AtomicU64::new(0) }; CLIENTS];
    const FRAMES: usize = 60;
    pub struct Sample {
        pub thread: u64,
        pub frames: [usize; FRAMES],
        pub count: usize,
        pub at: u64,
    }
    const SAMPLES: usize = 12_000;
    static BUFFER: AtomicPtr<Sample> = AtomicPtr::new(std::ptr::null_mut());
    pub static NEXT: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn record(_: libc::c_int) {
        let slot = NEXT.fetch_add(1, Relaxed);
        if slot >= SAMPLES {
            return;
        }
        // SAFETY: each slot is written once, by the thread that took it.
        unsafe {
            let sample = &mut *BUFFER.load(Relaxed).add(slot);
            sample.thread = libc::syscall(libc::SYS_gettid) as u64;
            sample.at = now_us();
            sample.count =
                libc::backtrace(sample.frames.as_mut_ptr().cast(), FRAMES as i32) as usize;
        }
    }

    pub fn install() {
        // SAFETY: plain memory of plain numbers, never freed.
        unsafe {
            let layout = std::alloc::Layout::array::<Sample>(SAMPLES).unwrap();
            BUFFER.store(std::alloc::alloc_zeroed(layout).cast(), Relaxed);
            let mut warm = [std::ptr::null_mut(); 4];
            libc::backtrace(warm.as_mut_ptr(), 4);
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = record as *const () as usize;
            action.sa_flags = libc::SA_RESTART;
            libc::sigaction(libc::SIGUSR2, &action, std::ptr::null_mut());
        }
    }

    pub fn all_threads(own: u64) -> Vec<(u64, String)> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
            let thread: u64 = entry.file_name().to_string_lossy().parse().unwrap();
            if thread == own {
                continue;
            }
            let stat = std::fs::read_to_string(entry.path().join("stat")).unwrap_or_default();
            let name = stat.split(['(', ')']).nth(1).unwrap_or("").replace(' ', "_");
            let state = stat.rsplit(") ").next().unwrap_or("?")[..1].to_string();
            found.push((thread, format!("{name}:{state}")));
        }
        for (thread, _) in &found {
            // SAFETY: a signal to a thread of this process.
            unsafe {
                libc::syscall(libc::SYS_tgkill, libc::getpid(), *thread as i32, libc::SIGUSR2);
            }
        }
        found
    }

    pub fn print() {
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        let exe = std::env::current_exe().unwrap();
        let exe = exe.to_string_lossy();
        let base = maps.lines().find(|line| line.ends_with(exe.as_ref())).unwrap();
        println!("BASE {}", base.split('-').next().unwrap());
        for slot in 0..NEXT.load(Relaxed).min(SAMPLES) {
            // SAFETY: the threads have ended or idle.
            let sample = unsafe { &*BUFFER.load(Relaxed).add(slot) };
            let frames: Vec<String> = sample.frames[..sample.count]
                .iter()
                .map(|address| format!("{address:x}"))
                .collect();
            println!("STACK {} {} {}", sample.at, sample.thread, frames.join(" "));
        }
    }
}

#[test]
#[ignore = "run by hand"]
fn long_reads() {
    let (clients, seconds) = (number("CLIENTS", 48), number("SECONDS", 15));
    let (rate, split) = (number("RATE", 0), number("SPLIT", 0) == 1);
    let log = std::env::var("LOG").expect("LOG");
    let file = std::sync::Mutex::new(std::fs::File::create(&log).expect("log"));
    tracing_subscriber::fmt()
        .with_env_filter("off,reddb_server::storage::unified::store=debug")
        .with_ansi(false)
        .with_writer(file)
        .init();
    let directory = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(directory.path().join("d.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
        .with_bounded_disk_residency(true)
        .with_memory_budget(2 << 30);
    let late_from = number("LATE_US", 0);
    stacks::install();
    let runtime = RedDBRuntime::with_options(options).expect("open");
    runtime
        .execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("cache");
    for table in 0..TABLES {
        runtime
            .execute_query(&format!(
                "CREATE TABLE t{table} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)"
            ))
            .expect("create");
        for part in 0..ROWS / 500 {
            let rows: Vec<String> = (part * 500..(part + 1) * 500)
                .map(|id| format!("({id}, {}, {id}, 'a note of some length for row {id}')", id % 100))
                .collect();
            runtime
                .execute_query(&format!(
                    "INSERT INTO t{table} (id, grp, amount, note) VALUES {}",
                    rows.join(", ")
                ))
                .expect("fill");
        }
    }
    runtime.checkpoint().expect("checkpoint");
    println!("PAGED {}", runtime.db().store().is_paged());
    let stop = AtomicBool::new(false);
    let warm = AtomicBool::new(true);
    let writes = AtomicU64::new(0);
    let new_id = AtomicU64::new(1_000_000);
    let begin = Instant::now();
    let mut kinds = [Vec::new(), Vec::new(), Vec::new()];
    let mut long = Vec::new();
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..clients)
            .map(|client| {
                let (runtime, stop, warm, writes, new_id) =
                    (&runtime, &stop, &warm, &writes, &new_id);
                scope.spawn(move || {
                    crate::runtime::mvcc::set_current_connection_id(1_000 + client);
                    // SAFETY: only asks for a number.
                    let own = unsafe { libc::syscall(libc::SYS_gettid) } as u64;
                    stacks::THREAD[client as usize].store(own, Relaxed);
                    let mut random = 0x9E37_79B9_7F4A_7C15 ^ (client + 1).wrapping_mul(0xBF58_476D);
                    let mut times = [Vec::new(), Vec::new(), Vec::new()];
                    let mut long = Vec::new();
                    let mut count = 0_u64;
                    while !stop.load(Relaxed) {
                        if rate > 0 {
                            let due = Duration::from_micros(
                                (count * clients + client) * 1_000_000 / rate,
                            );
                            if let Some(rest) = due.checked_sub(begin.elapsed()) {
                                std::thread::sleep(rest);
                            }
                        }
                        count += 1;
                        let table = next(&mut random) % TABLES;
                        let id = next(&mut random) % ROWS;
                        let (kind, sql, params) = match next(&mut random) % 100 {
                            0..=74 => (
                                0,
                                format!("SELECT amount, note FROM t{table} WHERE id = $1"),
                                vec![Value::Integer(id as i64)],
                            ),
                            75..=89 => {
                                let table = if split { table / 2 } else { table };
                                (
                                    1,
                                    format!("UPDATE t{table} SET amount = amount + 1 WHERE id = $1"),
                                    vec![Value::Integer(id as i64)],
                                )
                            }
                            _ => {
                                let table = if split { 8 + table / 2 } else { table };
                                let id = new_id.fetch_add(1, Relaxed) as i64;
                                (
                                    2,
                                    format!("INSERT INTO t{table} (id, grp, amount, note) VALUES ($1, $2, $3, $4)"),
                                    vec![
                                        Value::Integer(id),
                                        Value::Integer(id % 100),
                                        Value::Integer(id),
                                        Value::text("a note of some length for a new row"),
                                    ],
                                )
                            }
                        };
                        let before = processor();
                        let start = Instant::now();
                        if kind == 0 {
                            stacks::STARTED[client as usize].store(now_us(), Relaxed);
                        }
                        let answer = runtime.execute_query_with_params(&sql, &params);
                        let took = start.elapsed().as_micros() as u64;
                        stacks::STARTED[client as usize].store(0, Relaxed);
                        let answer = answer.unwrap_or_else(|error| panic!("{sql}: {error}"));
                        assert!(kind > 0 || answer.result.records.len() == 1, "{sql} {id}");
                        if warm.load(Relaxed) {
                            continue;
                        }
                        times[kind].push(took);
                        if kind > 0 {
                            writes.fetch_add(1, Relaxed);
                        } else if took >= 10_000 {
                            let after = processor();
                            long.push((
                                now_us(),
                                took,
                                (after.0 - before.0) / 1_000,
                                (after.1 - before.1) / 1_000,
                                table,
                            ));
                        }
                    }
                    (times, long)
                })
            })
            .collect();
        std::thread::sleep(Duration::from_secs(2));
        warm.store(false, Relaxed);
        let stop = &stop;
        scope.spawn(move || {
            // SAFETY: only asks for a number, then for a better place in the queue.
            let own = unsafe {
                libc::setpriority(libc::PRIO_PROCESS, 0, -15);
                libc::syscall(libc::SYS_gettid)
            } as u64;
            let mut last = Instant::now();
            let mut left = 60;
            while late_from > 0 && left > 0 && !stop.load(Relaxed) {
                std::thread::sleep(Duration::from_micros(500));
                if last.elapsed() < Duration::from_millis(150) {
                    continue;
                }
                let late = (0..clients as usize).find(|client| {
                    let start = stacks::STARTED[*client].load(Relaxed);
                    start > 0 && now_us().saturating_sub(start) > late_from
                });
                let Some(late) = late else { continue };
                let since = now_us() - stacks::STARTED[late].load(Relaxed);
                let at = now_us();
                let threads = stacks::all_threads(own);
                left -= 1;
                last = Instant::now();
                let threads: Vec<String> =
                    threads.iter().map(|(id, what)| format!("{id}={what}")).collect();
                println!(
                    "SNAP {at} {since} {} {}",
                    stacks::THREAD[late].load(Relaxed),
                    threads.join(" ")
                );
            }
        });
        println!("START {}", now_us());
        std::thread::sleep(Duration::from_secs(seconds));
        stop.store(true, Relaxed);
        println!("END {}", now_us());
        for thread in threads {
            let (times, more) = thread.join().expect("client");
            for (all, times) in kinds.iter_mut().zip(times) {
                all.extend(times);
            }
            long.extend(more);
        }
    });
    let all: usize = kinds.iter().map(Vec::len).sum();
    println!(
        "LOAD ops/s {} writes/s {}",
        all as u64 / seconds,
        writes.load(Relaxed) / seconds
    );
    for (name, times) in ["read", "update", "insert"].iter().zip(&mut kinds) {
        times.sort_unstable();
        println!(
            "TIMES {name} p50 {:.2} p99 {:.2} p99.9 {:.2} longest {:.2}",
            percentile(times, 0.5),
            percentile(times, 0.99),
            percentile(times, 0.999),
            percentile(times, 1.0)
        );
    }
    for (end, took, on, waiting, table) in long {
        println!("LONG {end} {took} {on} {waiting} {table}");
    }
    stacks::print();
}
