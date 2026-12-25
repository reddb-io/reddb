//! Test only, never for a release: counters and switches of the B-891 measurement.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

pub(crate) const NAMES: [&str; 25] = [
    "hits",
    "hit_ns",
    "off_reads",
    "off_writes",
    "start_ns",
    "exec_read_ns",
    "exec_write_ns",
    "back_ns",
    "waves",
    "wave_ns",
    "gaps",
    "gap_ns",
    "linger_ns",
    "wakes",
    "empty_wakes",
    // From the client's send to the frame in the server, for reads and writes.
    "arrive_read_ns",
    "arrive_write_ns",
    // From the frame to the end of the answer's write.
    "inside_read_ns",
    "inside_write_ns",
    "permit_ns",
    // A write: until its bytes wait for the disk, and that wait.
    "durable_ns",
    "durables",
    "worker_busy_ns",
    "worker_parks",
    "workers",
];
static C: [AtomicU64; 25] = [const { AtomicU64::new(0) }; 25];
static ENDED: AtomicU64 = AtomicU64::new(0);

pub(crate) struct Switches {
    pub wait_target: usize,
    pub wait_us: u64,
    pub sync_us: Option<u64>,
    /// Writers of the next wave are not woken when this one ends.
    pub herd: bool,
    /// 0 = the write goes to a blocking thread, 1 = block_in_place, 2 = on the worker.
    pub writes: u64,
}
fn number(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.parse().ok()
}
pub(crate) fn switches() -> &'static Switches {
    static S: OnceLock<Switches> = OnceLock::new();
    S.get_or_init(|| {
        std::thread::spawn(|| loop {
            std::thread::sleep(Duration::from_millis(100));
            if let Some(m) = RUNTIME.get().map(|h| h.metrics()) {
                let n = m.num_workers();
                let busy = |i| m.worker_total_busy_duration(i).as_nanos() as u64;
                C[22].store((0..n).map(busy).sum(), Relaxed);
                C[23].store((0..n).map(|i| m.worker_park_count(i)).sum(), Relaxed);
                C[24].store(n as u64, Relaxed);
            }
            let locks: Vec<String> = parking_lot::lock_api::waits::all()
                .into_iter()
                .map(|(at, n, ns)| format!("\"{at}\":[{n:?},{ns:?}]"))
                .collect();
            eprintln!("LOCKS {{{}}}", locks.join(","));
            let line: Vec<String> = NAMES
                .iter()
                .zip(&C)
                .map(|(n, c)| format!("\"{n}\":{}", c.load(Relaxed)))
                .collect();
            eprintln!("B891 {{{}}}", line.join(","));
        });
        Switches {
            wait_target: number("B891_WAIT_TARGET").unwrap_or(0) as usize,
            wait_us: number("B891_WAIT_US").unwrap_or(0),
            sync_us: number("B891_SYNC_US"),
            herd: number("B891_HERD") == Some(1),
            writes: number("B891_WRITES").unwrap_or(0),
        }
    })
}
pub(crate) fn add(name: &str, value: u64) {
    if let Some(i) = NAMES.iter().position(|n| *n == name) {
        C[i].fetch_add(value, Relaxed);
    }
}
pub(crate) static RUNTIME: OnceLock<tokio::runtime::Handle> = OnceLock::new();
/// The clock that the client's process shares.
pub(crate) fn clock() -> u64 {
    #[cfg(unix)]
    {
        let mut t = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: a valid pointer to a local value.
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) };
        t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
    }
    #[cfg(not(unix))]
    0
}
/// The client sends its clock as the number of the frame.
pub(crate) fn since(sent: u64, now: u64) -> u64 {
    let took = now.saturating_sub(sent);
    if took < 5_000_000_000 {
        took
    } else {
        0
    }
}
fn now() -> u64 {
    static T: OnceLock<Instant> = OnceLock::new();
    T.get_or_init(Instant::now).elapsed().as_nanos() as u64 + 1
}
pub(crate) fn wave_starts() {
    let ended = ENDED.swap(0, Relaxed);
    if ended != 0 {
        add("gaps", 1);
        add("gap_ns", now().saturating_sub(ended));
    }
}
pub(crate) fn wave_ended(took: Duration, more: bool) {
    add("waves", 1);
    add("wave_ns", took.as_nanos() as u64);
    ENDED.store(if more { now() } else { 0 }, Relaxed);
}
