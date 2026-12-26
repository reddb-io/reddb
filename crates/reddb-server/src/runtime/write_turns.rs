//! Statements that may write and have not ended yet.
//!
//! A statement asks once whether this server may write. Without a trace of the
//! statement, a server that became a replica right afterwards could still store
//! its rows, and answer OK, although no other server gets them any more. So a
//! change of the primary first refuses new statements, and then waits here until
//! the running ones have ended.

use std::cell::Cell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::write_gate::WriteGate;

/// Threads share these counters. One for all would be one more place where all
/// writers meet.
const COUNTERS: usize = 16;
const PAUSE: Duration = Duration::from_millis(1);
const TELL_AFTER: Duration = Duration::from_secs(5);

static NEXT_COUNTER: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static COUNTER: usize = NEXT_COUNTER.fetch_add(1, Ordering::Relaxed) % COUNTERS;
    /// The server for which this thread has a turn, and how many of them.
    static HELD: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

/// Alone in its cache lines, so that two threads don't slow each other down.
#[derive(Debug, Default)]
#[repr(align(128))]
struct Counter(AtomicUsize);

#[derive(Debug, Default)]
pub struct RunningWrites {
    counters: [Counter; COUNTERS],
}

impl RunningWrites {
    fn name(&self) -> usize {
        std::ptr::from_ref(self) as usize
    }

    pub(super) fn begin(&self) -> WriteTurn<'_> {
        let counter = COUNTER.with(|counter| *counter);
        self.counters[counter].0.fetch_add(1, Ordering::SeqCst);
        let (server, turns) = HELD.with(Cell::get);
        // A statement can write into a second server of the same process. The
        // thread remembers only the first one.
        let remembered = turns == 0 || server == self.name();
        if remembered {
            HELD.with(|held| held.set((self.name(), turns + 1)));
        }
        WriteTurn {
            running: self,
            counter,
            remembered,
            part_of_another: remembered && turns > 0,
            _this_thread: PhantomData,
        }
    }

    /// How many statements run on other threads.
    pub(crate) fn count(&self) -> usize {
        let (server, turns) = HELD.with(Cell::get);
        let own = if server == self.name() { turns } else { 0 };
        let counters = self.counters.iter();
        let all: usize = counters
            .map(|counter| counter.0.load(Ordering::SeqCst))
            .sum();
        all.saturating_sub(own)
    }

    /// Waits until every statement that began before has ended. Whoever calls
    /// this has refused new ones already.
    pub(crate) fn wait_until_ended(&self) {
        let (started, mut told) = (Instant::now(), false);
        loop {
            let statements = self.count();
            if statements == 0 {
                return;
            }
            if !told && started.elapsed() >= TELL_AFTER {
                told = true;
                tracing::warn!(
                    statements,
                    "the change of the primary waits for statements that still write"
                );
            }
            std::thread::sleep(PAUSE);
        }
    }
}

/// The permission of a statement to write. It belongs to the thread that asked.
#[must_use = "a change of the primary waits only as long as this lives"]
#[derive(Debug)]
pub struct WriteTurn<'a> {
    running: &'a RunningWrites,
    counter: usize,
    remembered: bool,
    part_of_another: bool,
    _this_thread: PhantomData<*const ()>,
}

impl WriteTurn<'_> {
    /// The thread already had a turn: this is a part of the same statement.
    pub(super) fn is_part_of_another(&self) -> bool {
        self.part_of_another
    }
}

impl Drop for WriteTurn<'_> {
    fn drop(&mut self) {
        if self.remembered {
            HELD.with(|held| {
                let (server, turns) = held.get();
                held.set((server, turns - 1));
            });
        }
        self.running.counters[self.counter]
            .0
            .fetch_sub(1, Ordering::SeqCst);
    }
}

/// While this lives, a planned change of the primary refuses new writes.
pub(crate) struct PlannedChange {
    gate: Arc<WriteGate>,
}

impl PlannedChange {
    pub(super) fn begin(gate: &Arc<WriteGate>) -> Option<Self> {
        gate.try_begin_planned_change().then(|| Self {
            gate: Arc::clone(gate),
        })
    }
}

impl Drop for PlannedChange {
    fn drop(&mut self) {
        self.gate.end_planned_change();
    }
}

/// The same for a request, which can go from thread to thread.
#[derive(Debug)]
pub struct SharedWriteTurn {
    gate: Arc<WriteGate>,
    counter: usize,
}

impl SharedWriteTurn {
    pub(super) fn begin(gate: &Arc<WriteGate>) -> Self {
        let counter = COUNTER.with(|counter| *counter);
        gate.running().counters[counter]
            .0
            .fetch_add(1, Ordering::SeqCst);
        Self {
            gate: Arc::clone(gate),
            counter,
        }
    }
}

impl Drop for SharedWriteTurn {
    fn drop(&mut self) {
        self.gate.running().counters[self.counter]
            .0
            .fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_of_the_primary_waits_for_every_statement() {
        let running = Arc::new(RunningWrites::default());
        assert_eq!(running.count(), 0);
        let (began, wait_for_begin) = std::sync::mpsc::channel();
        let (end, wait_for_end) = std::sync::mpsc::channel::<()>();
        let writer = std::thread::spawn({
            let running = Arc::clone(&running);
            move || {
                let first = running.begin();
                let part = running.begin();
                assert!(!first.is_part_of_another() && part.is_part_of_another());
                // The first can end before its part.
                drop(first);
                began.send(()).expect("test");
                wait_for_end.recv().expect("test");
                drop(part);
                assert!(!running.begin().is_part_of_another());
            }
        });
        wait_for_begin.recv().expect("writer");
        assert_eq!(running.count(), 1);
        // Another server in the same process has its own statements.
        let other = RunningWrites::default();
        let turn = other.begin();
        assert!(!running.begin().is_part_of_another());
        assert_eq!(other.count(), 0, "it would wait for its own thread");
        drop(turn);
        end.send(()).expect("writer");
        running.wait_until_ended();
        writer.join().expect("writer");
    }
}
