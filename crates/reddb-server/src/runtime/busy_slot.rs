//! One turn at a time for the background work of a busy machine.
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// What a slice did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Did {
    /// Nothing that needs a pause.
    Nothing,
    Work,
    /// It did as much as a slice can, and more is waiting.
    AllItCould,
}

/// The removal of dead versions and of expired rows both hold statements back
/// for a moment. On a busy machine they share this slot: never two slices in a
/// row without a pause, whichever of the two did the last one.
#[derive(Default)]
pub(super) struct BusySlot {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    next: Option<Instant>,
    /// Work comes in faster than it gets done: each step halves the pause.
    hurry: u32,
}

impl BusySlot {
    /// The shortest pause after a slice, without a hurry.
    pub(super) const PAUSE: Duration = Duration::from_millis(50);
    /// A slice that took longer than planned pays with a longer pause: this
    /// work takes at most a part in 26 of the time.
    const PAUSE_PER_WORK: u32 = 25;
    /// The same at the greatest hurry: at most a fifth of the time.
    const HURRIED_PAUSE_PER_WORK: u32 = 4;
    const HURRY_MAX: u32 = 5;

    /// Wait for the turn and do one slice.
    pub(super) fn run<T>(&self, slice: impl FnOnce() -> (T, Did)) -> T {
        let mut state = self.state.lock();
        if let Some(wait) = state
            .next
            .and_then(|at| at.checked_duration_since(Instant::now()))
        {
            std::thread::sleep(wait);
        }
        let started = Instant::now();
        let (result, did) = slice();
        // One worker that is behind outweighs one that is not.
        state.hurry = match did {
            Did::AllItCould => (state.hurry + 2).min(Self::HURRY_MAX),
            Did::Work | Did::Nothing => state.hurry.saturating_sub(1),
        };
        if did != Did::Nothing {
            state.next = Some(Instant::now() + Self::pause(started.elapsed(), state.hurry));
        }
        result
    }

    fn pause(worked: Duration, hurry: u32) -> Duration {
        let calm = Self::PAUSE.max(worked * Self::PAUSE_PER_WORK);
        (calm / (1 << hurry)).max(worked * Self::HURRIED_PAUSE_PER_WORK)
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
                            ((), Did::Work)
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
        for turn in 0..1000 {
            assert_eq!(slot.run(|| (turn, Did::Nothing)), turn);
        }
        assert!(slot.state.lock().next.is_none());
    }

    #[test]
    fn the_pause_gets_shorter_while_more_work_waits() {
        let slot = BusySlot::default();
        let hurry = |did| {
            slot.run(|| ((), did));
            slot.state.lock().hurry
        };
        assert_eq!([Did::AllItCould; 4].map(hurry), [2, 4, 5, 5]);
        // The other worker has nothing left to do.
        assert_eq!([Did::Work, Did::AllItCould].map(hurry), [4, 5]);
        assert_eq!([Did::Work; 6].map(hurry), [4, 3, 2, 1, 0, 0]);
        let ms = Duration::from_millis;
        assert_eq!(BusySlot::pause(ms(1), 0), ms(50));
        assert_eq!(BusySlot::pause(ms(4), 0), ms(100));
        assert_eq!(BusySlot::pause(ms(1), 2), ms(50) / 4);
        assert_eq!(BusySlot::pause(ms(1), 5), ms(4));
        assert_eq!(BusySlot::pause(ms(12), 5), ms(48));
    }
}
