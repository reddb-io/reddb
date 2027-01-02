use std::ops::Range;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::RedDBRuntime;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};

const ROWS_PER_WAVE: usize = 1_024;
const BETWEEN_TRIES: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(crate) struct SavesOfReplica {
    failed: Mutex<Option<Instant>>,
}

impl SavesOfReplica {
    pub(crate) fn before_changes(&self, runtime: &RedDBRuntime) {
        let mut failed = self.failed.lock();
        if failed.is_some_and(|failed| failed.elapsed() < BETWEEN_TRIES) {
            return;
        }
        *failed = None;
        if let Err(error) = runtime.checkpoint_before_statement() {
            tracing::warn!(%error, "a save by the number of changes failed on this replica");
            *failed = Some(Instant::now());
        }
    }
}

pub(crate) fn waves(changes: &[ChangeRecord]) -> Vec<Range<usize>> {
    let mut waves = Vec::new();
    let (mut start, mut rows) = (0, 0);
    for (at, change) in changes.iter().enumerate() {
        let more = rows_of(change);
        if at > start && rows + more > ROWS_PER_WAVE {
            waves.push(start..at);
            (start, rows) = (at, 0);
        }
        rows += more;
    }
    if start < changes.len() {
        waves.push(start..changes.len());
    }
    waves
}

fn rows_of(change: &ChangeRecord) -> usize {
    match (change.operation, &change.refresh_records) {
        (ChangeOperation::Transaction, Some(members)) => members.len(),
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_wave_ends_before_it_has_too_many_rows() {
        let change = |rows: usize| {
            let mut change = ChangeRecord::for_refresh(1, 1, "t", vec![Vec::new(); rows]);
            change.operation = ChangeOperation::Transaction;
            change
        };
        let of = |rows: &[usize]| {
            let changes: Vec<_> = rows.iter().map(|&rows| change(rows)).collect();
            let waves = waves(&changes).into_iter();
            waves.map(|wave| (wave.start, wave.end)).collect::<Vec<_>>()
        };
        assert_eq!(of(&[]), []);
        assert_eq!(of(&[1; 1_024]), [(0, 1_024)]);
        assert_eq!(of(&[1; 1_025]), [(0, 1_024), (1_024, 1_025)]);
        assert_eq!(of(&[1_000, 24, 1]), [(0, 2), (2, 3)]);
        assert_eq!(of(&[5_000, 5_000]), [(0, 1), (1, 2)]);
        assert_eq!(of(&[1, 5_000, 1]), [(0, 1), (1, 2), (2, 3)]);
    }
}
