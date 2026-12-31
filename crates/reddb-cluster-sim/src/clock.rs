#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use reddb_engine::hlc::{HlcError, HlcTimestamp, HybridLogicalClock};

/// Global virtual discrete-event millisecond clock shared across simulated nodes.
#[derive(Debug)]
pub struct SimClock {
    now_ms: Arc<AtomicU64>,
    max_skew_ms: i64,
    max_hlc_offset_ms: u64,
}

impl SimClock {
    pub fn new(start_ms: u64, max_skew_ms: i64, max_hlc_offset_ms: u64) -> Self {
        assert!(
            max_skew_ms >= 0,
            "invariant: SimClock max_skew_ms must be non-negative, got {max_skew_ms}"
        );
        Self {
            now_ms: Arc::new(AtomicU64::new(start_ms)),
            max_skew_ms,
            max_hlc_offset_ms,
        }
    }

    pub fn now_ms(&self) -> u64 {
        self.now_ms.load(Ordering::Relaxed)
    }

    pub const fn max_skew_ms(&self) -> i64 {
        self.max_skew_ms
    }

    pub const fn max_hlc_offset_ms(&self) -> u64 {
        self.max_hlc_offset_ms
    }

    pub fn advance_by(&self, delta_ms: u64) -> u64 {
        let prev = self.now_ms();
        let next = prev.saturating_add(delta_ms);
        assert!(
            next >= prev,
            "invariant: SimClock virtual time must be monotonic"
        );
        self.now_ms.store(next, Ordering::Relaxed);
        next
    }

    pub fn advance_to(&self, target_ms: u64) -> u64 {
        let prev = self.now_ms();
        assert!(
            target_ms >= prev,
            "invariant: SimClock::advance_to({target_ms}) cannot move backward from {prev}"
        );
        self.now_ms.store(target_ms, Ordering::Relaxed);
        target_ms
    }

    pub fn spawn_node_clock(&self, node_id: usize, initial_skew_ms: i64) -> NodeClock {
        let max_skew_ms = self.max_skew_ms;
        assert!(
            (-max_skew_ms..=max_skew_ms).contains(&initial_skew_ms),
            "invariant: initial skew {initial_skew_ms}ms exceeds [-{max_skew_ms}, +{max_skew_ms}]"
        );
        let sim_now_ms = Arc::clone(&self.now_ms);
        let skew_ms = Arc::new(AtomicI64::new(initial_skew_ms));
        let wall_base = Arc::clone(&sim_now_ms);
        let wall_skew = Arc::clone(&skew_ms);
        let hlc = HybridLogicalClock::with_clock_source(self.max_hlc_offset_ms, move || {
            let base = wall_base.load(Ordering::Relaxed);
            let delta = wall_skew.load(Ordering::Relaxed);
            base.saturating_add_signed(delta)
        });
        NodeClock {
            node_id,
            sim_now_ms,
            skew_ms,
            max_skew_ms: self.max_skew_ms,
            hlc,
        }
    }
}

/// Per-node virtual clock with bounded skew, drift-step injection, and RedDB's real HLC.
#[derive(Debug)]
pub struct NodeClock {
    node_id: usize,
    sim_now_ms: Arc<AtomicU64>,
    skew_ms: Arc<AtomicI64>,
    max_skew_ms: i64,
    hlc: HybridLogicalClock,
}

impl NodeClock {
    pub const fn node_id(&self) -> usize {
        self.node_id
    }

    pub fn skew_ms(&self) -> i64 {
        self.skew_ms.load(Ordering::Relaxed)
    }

    pub fn local_wall_ms(&self) -> u64 {
        let base = self.sim_now_ms.load(Ordering::Relaxed);
        let delta = self.skew_ms.load(Ordering::Relaxed);
        base.saturating_add_signed(delta)
    }

    pub fn set_skew_ms(&self, skew_ms: i64) {
        let node_id = self.node_id;
        let max_skew_ms = self.max_skew_ms;
        assert!(
            (-max_skew_ms..=max_skew_ms).contains(&skew_ms),
            "invariant: node {node_id} skew {skew_ms}ms exceeds [-{max_skew_ms}, +{max_skew_ms}]"
        );
        self.skew_ms.store(skew_ms, Ordering::Relaxed);
    }

    pub fn inject_drift_step(&self, delta_ms: i64) -> i64 {
        let current = self.skew_ms.load(Ordering::Relaxed);
        let clamped = current
            .saturating_add(delta_ms)
            .clamp(-self.max_skew_ms, self.max_skew_ms);
        self.skew_ms.store(clamped, Ordering::Relaxed);
        clamped
    }

    pub fn inject_unbounded_skew(&self, skew_ms: i64) {
        self.skew_ms.store(skew_ms, Ordering::Relaxed);
    }

    pub fn hlc(&self) -> &HybridLogicalClock {
        &self.hlc
    }

    pub fn hlc_current(&self) -> HlcTimestamp {
        self.hlc.current()
    }

    pub fn hlc_now(&self) -> Result<HlcTimestamp, HlcError> {
        self.hlc.now()
    }

    pub fn hlc_observe(&self, remote: HlcTimestamp) -> Result<HlcTimestamp, HlcError> {
        self.hlc.observe(remote)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_engine::hlc::DEFAULT_MAX_CLOCK_OFFSET_MS;

    #[test]
    fn node_clock_integrates_skew_and_real_hlc() {
        let sim = SimClock::new(100_000, 250, DEFAULT_MAX_CLOCK_OFFSET_MS);
        let node_a = sim.spawn_node_clock(0, -200);
        let node_b = sim.spawn_node_clock(1, 200);

        assert_eq!(node_a.local_wall_ms(), 99_800);
        assert_eq!(node_b.local_wall_ms(), 100_200);

        let ts_b = node_b.hlc_now().expect("node B tick succeeds");
        let ts_a = node_a
            .hlc_observe(ts_b)
            .expect("400ms pairwise skew is within 500ms bound");
        assert!(ts_a > ts_b);

        let drifted = node_a.inject_drift_step(-100);
        assert_eq!(drifted, -250);
        assert_eq!(node_a.skew_ms(), -250);

        sim.advance_by(50);
        assert_eq!(sim.now_ms(), 100_050);
        assert_eq!(node_a.local_wall_ms(), 99_800);
    }
}
