//! One turn at a time for the background work of a busy machine.
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// The removal of dead versions and of expired rows both hold statements back
/// for a moment. On a busy machine they share this slot: never two slices in a
/// row without a pause, whichever of the two did the last one.
#[derive(Default)]
pub(super) struct BusySlot {
    next: Mutex<Option<Instant>>,
}

impl BusySlot {
    /// The shortest pause after a slice.
    pub(super) const PAUSE: Duration = Duration::from_millis(50);
    /// A slice that took longer than planned pays with a longer pause: this
    /// work takes at most a part in 26 of the time.
    const PAUSE_PER_WORK: u32 = 25;

    /// Wait for the turn and do one slice. `slice` also tells whether it did
    /// anything that needs a pause.
    pub(super) fn run<T>(&self, slice: impl FnOnce() -> (T, bool)) -> T {
        let mut next = self.next.lock();
        if let Some(wait) = next.and_then(|at| at.checked_duration_since(Instant::now())) {
            std::thread::sleep(wait);
        }
        let started = Instant::now();
        let (result, worked) = slice();
        if worked {
            let pause = Self::PAUSE.max(started.elapsed() * Self::PAUSE_PER_WORK);
            *next = Some(Instant::now() + pause);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_workers_share_one_pause() {
        let slot = BusySlot::default();
        let slices = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for work in [Duration::ZERO, Duration::from_millis(4)] {
                let (slot, slices) = (&slot, &slices);
                scope.spawn(move || {
                    for _ in 0..3 {
                        slot.run(|| {
                            let started = Instant::now();
                            std::thread::sleep(work);
                            slices.lock().push((started, started.elapsed()));
                            ((), true)
                        });
                    }
                });
            }
        });
        let slices = slices.into_inner();
        assert_eq!(slices.len(), 6);
        for pair in slices.windows(2) {
            let ((started, took), (next, _)) = (pair[0], pair[1]);
            let pause = next - (started + took);
            assert!(
                pause >= BusySlot::PAUSE.max(took * 25),
                "{took:?}, {pause:?}"
            );
        }
    }

    #[test]
    fn a_slice_without_work_needs_no_pause() {
        let slot = BusySlot::default();
        let started = Instant::now();
        for turn in 0..1000 {
            assert_eq!(slot.run(|| (turn, false)), turn);
        }
        assert!(slot.next.lock().is_none());
        assert!(started.elapsed() < BusySlot::PAUSE * 1000);
    }
}
