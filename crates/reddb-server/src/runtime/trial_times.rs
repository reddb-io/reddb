//! Trial only: how often a place is passed and how long it takes.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

const NAMES: [&str; 8] = [
    "fence_wait",
    "fence_held",
    "publications",
    "lookup",
    "closed_since",
    "candidates",
    "found",
    "listed",
];
static COUNTS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];
static NANOS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];

pub(crate) struct Timer(usize, Instant);

pub(crate) fn time(place: usize) -> Timer {
    static PRINTER: std::sync::Once = std::sync::Once::new();
    PRINTER.call_once(|| {
        std::thread::spawn(|| loop {
            std::thread::sleep(std::time::Duration::from_millis(1000));
            let text: Vec<String> = (0..8)
                .map(|k| {
                    format!(
                        "{}={}/{}",
                        NAMES[k],
                        COUNTS[k].load(Relaxed),
                        NANOS[k].load(Relaxed) / 1000
                    )
                })
                .collect();
            eprintln!("TRIAL {}", text.join(" "));
        });
    });
    Timer(place, Instant::now())
}

pub(crate) fn add(place: usize, amount: usize) {
    COUNTS[place].fetch_add(1, Relaxed);
    NANOS[place].fetch_add(amount as u64 * 1000, Relaxed);
}

impl Drop for Timer {
    fn drop(&mut self) {
        COUNTS[self.0].fetch_add(1, Relaxed);
        NANOS[self.0].fetch_add(self.1.elapsed().as_nanos() as u64, Relaxed);
    }
}
