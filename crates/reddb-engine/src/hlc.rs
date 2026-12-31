#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::fmt;

use parking_lot::Mutex;

pub const DEFAULT_MAX_CLOCK_OFFSET_MS: u64 = 500;

const _: () = assert!(DEFAULT_MAX_CLOCK_OFFSET_MS == 500);
const _: () = assert!(HlcTimestamp::BYTE_LEN == 12);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HlcTimestamp {
    pub physical_ms: u64,
    pub logical: u32,
}

impl HlcTimestamp {
    pub const BYTE_LEN: usize = 12;
    pub const MIN: Self = Self {
        physical_ms: 0,
        logical: 0,
    };
    pub const MAX: Self = Self {
        physical_ms: u64::MAX,
        logical: u32::MAX,
    };

    pub const fn new(physical_ms: u64, logical: u32) -> Self {
        Self {
            physical_ms,
            logical,
        }
    }

    pub const fn is_zero(self) -> bool {
        self.physical_ms == 0 && self.logical == 0
    }

    pub const fn next_logical(self) -> Option<Self> {
        match self.logical.checked_add(1) {
            Some(logical) => Some(Self {
                physical_ms: self.physical_ms,
                logical,
            }),
            None => None,
        }
    }

    pub const fn to_be_bytes(self) -> [u8; Self::BYTE_LEN] {
        let phys = self.physical_ms.to_be_bytes();
        let log = self.logical.to_be_bytes();
        [
            phys[0], phys[1], phys[2], phys[3], phys[4], phys[5], phys[6], phys[7], log[0], log[1],
            log[2], log[3],
        ]
    }

    pub const fn from_be_bytes(bytes: [u8; Self::BYTE_LEN]) -> Self {
        let physical_ms = u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let logical = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
        Self {
            physical_ms,
            logical,
        }
    }

    pub const fn within_uncertainty(self, read_ts: Self, max_offset_ms: u64) -> bool {
        let strictly_after = self.physical_ms > read_ts.physical_ms
            || (self.physical_ms == read_ts.physical_ms && self.logical > read_ts.logical);
        if !strictly_after {
            return false;
        }
        let upper_bound_ms = read_ts.physical_ms.saturating_add(max_offset_ms);
        self.physical_ms <= upper_bound_ms
    }
}

impl fmt::Display for HlcTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.physical_ms, self.logical)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlcError {
    ClockSkewExceeded {
        local_ms: u64,
        remote_ms: u64,
        max_offset_ms: u64,
    },
    LogicalCounterOverflow {
        physical_ms: u64,
    },
}

impl fmt::Display for HlcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClockSkewExceeded {
                local_ms,
                remote_ms,
                max_offset_ms,
            } => write!(
                f,
                "remote HLC physical time {remote_ms}ms exceeds local wall clock {local_ms}ms \
                 plus max offset {max_offset_ms}ms"
            ),
            Self::LogicalCounterOverflow { physical_ms } => write!(
                f,
                "HLC logical counter overflowed at physical time {physical_ms}ms"
            ),
        }
    }
}

impl std::error::Error for HlcError {}

fn system_wall_clock_ms() -> u64 {
    u64::try_from(crate::clock::current_unix_ms()).unwrap_or(0)
}

pub struct HybridLogicalClock {
    state: Mutex<HlcTimestamp>,
    max_offset_ms: u64,
    clock_source: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl fmt::Debug for HybridLogicalClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HybridLogicalClock")
            .field("current", &self.current())
            .field("max_offset_ms", &self.max_offset_ms)
            .finish()
    }
}

impl Default for HybridLogicalClock {
    fn default() -> Self {
        Self::new()
    }
}

impl HybridLogicalClock {
    pub fn new() -> Self {
        Self::with_max_offset_ms(DEFAULT_MAX_CLOCK_OFFSET_MS)
    }

    pub fn with_max_offset_ms(max_offset_ms: u64) -> Self {
        Self::with_clock_source(max_offset_ms, system_wall_clock_ms)
    }

    pub fn with_clock_source<F>(max_offset_ms: u64, clock_source: F) -> Self
    where
        F: Fn() -> u64 + Send + Sync + 'static,
    {
        Self {
            state: Mutex::new(HlcTimestamp::MIN),
            max_offset_ms,
            clock_source: Box::new(clock_source),
        }
    }

    pub fn current(&self) -> HlcTimestamp {
        *self.state.lock()
    }

    pub fn max_offset_ms(&self) -> u64 {
        self.max_offset_ms
    }

    pub fn now(&self) -> Result<HlcTimestamp, HlcError> {
        let mut state = self.state.lock();
        let wall_ms = (self.clock_source)();
        let prev = *state;
        let next = if wall_ms > prev.physical_ms {
            HlcTimestamp::new(wall_ms, 0)
        } else {
            prev.next_logical()
                .ok_or(HlcError::LogicalCounterOverflow {
                    physical_ms: prev.physical_ms,
                })?
        };
        assert!(
            next > prev,
            "invariant: HLC now() must be strictly monotonic"
        );
        assert!(
            next.physical_ms >= wall_ms,
            "invariant: HLC physical_ms must not lag local wall clock"
        );
        *state = next;
        Ok(next)
    }

    pub fn observe(&self, remote: HlcTimestamp) -> Result<HlcTimestamp, HlcError> {
        let mut state = self.state.lock();
        let wall_ms = (self.clock_source)();
        let max_allowed_ms = wall_ms.saturating_add(self.max_offset_ms);
        if remote.physical_ms > max_allowed_ms {
            return Err(HlcError::ClockSkewExceeded {
                local_ms: wall_ms,
                remote_ms: remote.physical_ms,
                max_offset_ms: self.max_offset_ms,
            });
        }
        let prev = *state;
        let next_physical_ms = wall_ms.max(prev.physical_ms).max(remote.physical_ms);
        let next_logical =
            if next_physical_ms == prev.physical_ms && next_physical_ms == remote.physical_ms {
                prev.logical.max(remote.logical).checked_add(1)
            } else if next_physical_ms == prev.physical_ms {
                prev.logical.checked_add(1)
            } else if next_physical_ms == remote.physical_ms {
                remote.logical.checked_add(1)
            } else {
                Some(0)
            };
        let logical = next_logical.ok_or(HlcError::LogicalCounterOverflow {
            physical_ms: next_physical_ms,
        })?;
        let next = HlcTimestamp::new(next_physical_ms, logical);
        assert!(
            next > prev,
            "invariant: HLC observe() must advance past previous local timestamp"
        );
        assert!(
            next > remote,
            "invariant: HLC observe() must advance past observed remote timestamp"
        );
        assert!(
            next.physical_ms >= wall_ms,
            "invariant: HLC observe() physical_ms must not lag local wall clock"
        );
        *state = next;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn controllable_clock(
        initial_ms: u64,
        max_offset_ms: u64,
    ) -> (HybridLogicalClock, Arc<Mutex<u64>>) {
        let wall = Arc::new(Mutex::new(initial_ms));
        let wall_ref = Arc::clone(&wall);
        let hlc = HybridLogicalClock::with_clock_source(max_offset_ms, move || *wall_ref.lock());
        (hlc, wall)
    }

    #[test]
    fn hlc_now_is_strictly_monotonic_under_stationary_and_backward_wall_clock() {
        let (hlc, wall) = controllable_clock(1_000, DEFAULT_MAX_CLOCK_OFFSET_MS);
        assert!(hlc.current().is_zero());
        assert_eq!(hlc.max_offset_ms(), DEFAULT_MAX_CLOCK_OFFSET_MS);

        let t1 = hlc.now().expect("first tick succeeds");
        assert_eq!(t1, HlcTimestamp::new(1_000, 0));

        let t2 = hlc.now().expect("stationary wall increments logical");
        assert_eq!(t2, HlcTimestamp::new(1_000, 1));
        assert!(t2 > t1);

        *wall.lock() = 850;
        let t3 = hlc
            .now()
            .expect("backward wall clock preserves monotonicity");
        assert_eq!(t3, HlcTimestamp::new(1_000, 2));
        assert!(t3 > t2);

        *wall.lock() = 1_001;
        let t4 = hlc.now().expect("forward wall clock resets logical");
        assert_eq!(t4, HlcTimestamp::new(1_001, 0));
        assert!(t4 > t3);
        assert_eq!(hlc.current(), t4);
    }

    #[test]
    fn hlc_observe_preserves_causality_across_nodes() {
        let (node_a, wall_a) = controllable_clock(10_000, 500);
        let (node_b, wall_b) = controllable_clock(10_200, 500);

        let a1 = node_a.now().expect("node A tick");
        assert_eq!(a1, HlcTimestamp::new(10_000, 0));

        let b1 = node_b.observe(a1).expect("node B observes older A");
        assert_eq!(b1, HlcTimestamp::new(10_200, 0));
        assert!(b1 > a1);

        let a2 = node_a
            .observe(b1)
            .expect("node A observes ahead B within skew");
        assert_eq!(a2, HlcTimestamp::new(10_200, 1));
        assert!(a2 > b1);
        assert!(a2 > a1);

        let b2 = node_b
            .observe(a2)
            .expect("node B observes equal physical ms");
        assert_eq!(b2, HlcTimestamp::new(10_200, 2));
        assert!(b2 > a2);
        assert!(b2 > b1);

        *wall_a.lock() = 10_200;
        let a3 = node_a
            .observe(HlcTimestamp::new(10_100, 99))
            .expect("local ahead of remote");
        assert_eq!(a3, HlcTimestamp::new(10_200, 2));
        assert!(a3 > a2);

        *wall_b.lock() = 10_500;
        let b3 = node_b
            .observe(a3)
            .expect("wall ahead of both local and remote");
        assert_eq!(b3, HlcTimestamp::new(10_500, 0));
        assert!(b3 > b2);
        assert!(b3 > a3);
    }

    #[test]
    fn hlc_observe_rejects_excessive_clock_skew_without_mutating_state() {
        let (hlc, _wall) = controllable_clock(5_000, 500);
        let baseline = hlc.now().expect("baseline tick");
        assert_eq!(baseline, HlcTimestamp::new(5_000, 0));

        let at_limit = hlc
            .observe(HlcTimestamp::new(5_500, 4))
            .expect("exact max_offset_ms boundary is allowed");
        assert_eq!(at_limit, HlcTimestamp::new(5_500, 5));

        let err = hlc
            .observe(HlcTimestamp::new(5_501, 0))
            .expect_err("skew past max_offset_ms must be rejected");
        assert_eq!(
            err,
            HlcError::ClockSkewExceeded {
                local_ms: 5_000,
                remote_ms: 5_501,
                max_offset_ms: 500,
            }
        );
        assert_eq!(hlc.current(), at_limit);
    }

    #[test]
    fn hlc_handles_logical_counter_overflow_in_now_and_observe() {
        let (hlc, wall) = controllable_clock(2_000, 500);

        assert_eq!(HlcTimestamp::new(2_000, u32::MAX).next_logical(), None);
        assert_eq!(
            HlcTimestamp::new(2_000, 41).next_logical(),
            Some(HlcTimestamp::new(2_000, 42))
        );

        let err_remote = hlc
            .observe(HlcTimestamp::new(2_000, u32::MAX))
            .expect_err("remote u32::MAX logical overflows observe");
        assert_eq!(
            err_remote,
            HlcError::LogicalCounterOverflow { physical_ms: 2_000 }
        );
        assert!(hlc.current().is_zero());

        let near_max = hlc
            .observe(HlcTimestamp::new(2_000, u32::MAX - 1))
            .expect("advances local logical to u32::MAX");
        assert_eq!(near_max, HlcTimestamp::new(2_000, u32::MAX));

        let err_now = hlc
            .now()
            .expect_err("now() at same wall ms must report logical overflow");
        assert_eq!(
            err_now,
            HlcError::LogicalCounterOverflow { physical_ms: 2_000 }
        );
        assert_eq!(hlc.current(), near_max);

        *wall.lock() = 2_001;
        let recovered = hlc
            .now()
            .expect("wall clock advance recovers from logical saturation");
        assert_eq!(recovered, HlcTimestamp::new(2_001, 0));
    }

    #[test]
    fn hlc_uncertainty_window_matches_bounded_offset_semantics() {
        let read_ts = HlcTimestamp::new(10_000, 5);
        let max_offset_ms = 500;

        assert!(!HlcTimestamp::new(9_999, 99).within_uncertainty(read_ts, max_offset_ms));
        assert!(!HlcTimestamp::new(10_000, 5).within_uncertainty(read_ts, max_offset_ms));
        assert!(HlcTimestamp::new(10_000, 6).within_uncertainty(read_ts, max_offset_ms));
        assert!(HlcTimestamp::new(10_250, 0).within_uncertainty(read_ts, max_offset_ms));
        assert!(HlcTimestamp::new(10_500, 0).within_uncertainty(read_ts, max_offset_ms));
        assert!(HlcTimestamp::new(10_500, u32::MAX).within_uncertainty(read_ts, max_offset_ms));
        assert!(!HlcTimestamp::new(10_501, 0).within_uncertainty(read_ts, max_offset_ms));

        assert!(!HlcTimestamp::new(10_001, 0).within_uncertainty(read_ts, 0));
        assert!(HlcTimestamp::new(10_000, 6).within_uncertainty(read_ts, 0));

        let near_max = HlcTimestamp::new(u64::MAX - 10, 0);
        assert!(HlcTimestamp::MAX.within_uncertainty(near_max, 500));
    }

    #[test]
    fn hlc_big_endian_bytes_round_trip_and_preserve_ord() {
        let ordered = [
            HlcTimestamp::MIN,
            HlcTimestamp::new(0, 1),
            HlcTimestamp::new(1, 0),
            HlcTimestamp::new(1, 1),
            HlcTimestamp::new(1_700_000_000_000, 0),
            HlcTimestamp::new(1_700_000_000_000, 7),
            HlcTimestamp::new(1_700_000_000_000, u32::MAX),
            HlcTimestamp::new(1_700_000_000_001, 0),
            HlcTimestamp::MAX,
        ];

        for pair in ordered.windows(2) {
            let left = pair[0];
            let right = pair[1];
            assert!(left < right);
            let left_bytes = left.to_be_bytes();
            let right_bytes = right.to_be_bytes();
            assert!(left_bytes < right_bytes);
            assert_eq!(HlcTimestamp::from_be_bytes(left_bytes), left);
            assert_eq!(HlcTimestamp::from_be_bytes(right_bytes), right);
        }

        assert_eq!(HlcTimestamp::new(42, 7).to_string(), "42.7");
    }

    #[test]
    fn hlc_default_system_clock_is_monotonic() {
        let hlc = HybridLogicalClock::default();
        let t1 = hlc.now().expect("system clock tick 1");
        let t2 = hlc.now().expect("system clock tick 2");
        assert!(t2 > t1);
        assert!(!t1.is_zero());
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn hlc_is_strictly_monotonic_across_concurrent_threads() {
        use std::collections::BTreeSet;
        use std::thread;

        let (hlc, _wall) = controllable_clock(50_000, DEFAULT_MAX_CLOCK_OFFSET_MS);
        let hlc = Arc::new(hlc);
        let mut handles = Vec::new();
        for _ in 0..4 {
            let clock = Arc::clone(&hlc);
            handles.push(thread::spawn(move || {
                let mut local = Vec::with_capacity(50);
                for _ in 0..50 {
                    local.push(clock.now().expect("concurrent tick succeeds"));
                }
                for window in local.windows(2) {
                    assert!(window[1] > window[0]);
                }
                local
            }));
        }

        let mut all = BTreeSet::new();
        for handle in handles {
            for ts in handle.join().expect("thread completes") {
                assert!(all.insert(ts), "duplicate HLC timestamp emitted: {ts}");
            }
        }
        assert_eq!(all.len(), 200);
    }
}
