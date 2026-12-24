//! Throwaway counters for `.github/profile`.
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

const NAMES: [&str; 10] = [
    "rows_offered",
    "rebuild_reads",
    "rebuild_writes",
    "splits",
    "page_writes",
    "old_images",
    "descents",
    "grown_or_new_single",
    "log_checks",
    "log_window_reads",
];
static COUNTS: [[AtomicU64; 10]; 2] = [const { [const { AtomicU64::new(0) }; 10] }; 2];
thread_local!(static ROWS: Cell<bool> = const { Cell::new(false) });

pub struct RowPhase;
pub fn row_phase() -> RowPhase {
    ROWS.with(|on| on.set(true));
    RowPhase
}
impl Drop for RowPhase {
    fn drop(&mut self) {
        ROWS.with(|on| on.set(false));
    }
}
#[inline]
pub fn add(which: usize, n: usize) {
    let phase = usize::from(!ROWS.with(Cell::get));
    COUNTS[phase][which].fetch_add(n as u64, Ordering::Relaxed);
}
pub fn take() -> String {
    let mut text = String::new();
    for (phase, counts) in ["rows", "other"].iter().zip(&COUNTS) {
        for (name, count) in NAMES.iter().zip(counts) {
            text += &format!("{phase}.{name}={} ", count.swap(0, Ordering::Relaxed));
        }
    }
    text
}
