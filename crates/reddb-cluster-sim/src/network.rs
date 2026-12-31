#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

use crate::clock::SimClock;
use crate::rng::SimRng;

/// Hard cap on queued in-flight simulation envelopes to prevent runaway feedback loops.
pub const MAX_INFLIGHT_EVENTS: usize = 65_536;

const _: () = assert!(MAX_INFLIGHT_EVENTS == 65_536);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FaultProfile {
    pub delay_ms_min: u64,
    pub delay_ms_max: u64,
    pub drop_pct: u8,
    pub duplicate_pct: u8,
}

impl Default for FaultProfile {
    fn default() -> Self {
        Self {
            delay_ms_min: 1,
            delay_ms_max: 25,
            drop_pct: 0,
            duplicate_pct: 0,
        }
    }
}

impl FaultProfile {
    pub const fn ideal() -> Self {
        Self {
            delay_ms_min: 1,
            delay_ms_max: 1,
            drop_pct: 0,
            duplicate_pct: 0,
        }
    }

    pub const fn flaky() -> Self {
        Self {
            delay_ms_min: 1,
            delay_ms_max: 40,
            drop_pct: 10,
            duplicate_pct: 5,
        }
    }

    pub fn validate(self) {
        assert!(
            self.delay_ms_min <= self.delay_ms_max,
            "invariant: delay_ms_min ({}) must be <= delay_ms_max ({})",
            self.delay_ms_min,
            self.delay_ms_max
        );
        assert!(
            self.drop_pct <= 100,
            "invariant: drop_pct ({}) must be in 0..=100",
            self.drop_pct
        );
        assert!(
            self.duplicate_pct <= 100,
            "invariant: duplicate_pct ({}) must be in 0..=100",
            self.duplicate_pct
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope<Msg> {
    pub from: usize,
    pub to: usize,
    pub sent_at_ms: u64,
    pub deliver_at_ms: u64,
    pub seq: u64,
    pub payload: Msg,
}

#[derive(Debug, Clone)]
struct ScheduledEnvelope<Msg> {
    envelope: Envelope<Msg>,
}

impl<Msg> ScheduledEnvelope<Msg> {
    const fn order_key(&self) -> (u64, u64) {
        (self.envelope.deliver_at_ms, self.envelope.seq)
    }
}

impl<Msg> PartialEq for ScheduledEnvelope<Msg> {
    fn eq(&self, other: &Self) -> bool {
        self.order_key() == other.order_key()
    }
}

impl<Msg> Eq for ScheduledEnvelope<Msg> {}

impl<Msg> PartialOrd for ScheduledEnvelope<Msg> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<Msg> Ord for ScheduledEnvelope<Msg> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.order_key().cmp(&other.order_key())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NetworkStats {
    pub sent: u64,
    pub delivered: u64,
    pub dropped_by_fault: u64,
    pub dropped_by_partition: u64,
    pub duplicated: u64,
    pub deferred_by_pause: u64,
}

/// Single-threaded discrete-event priority-queue network with fault injection.
#[derive(Debug)]
pub struct SimNetwork<Msg> {
    node_count: usize,
    profile: FaultProfile,
    queue: BinaryHeap<Reverse<ScheduledEnvelope<Msg>>>,
    blocked_links: BTreeSet<(usize, usize)>,
    paused_until_ms: BTreeMap<usize, u64>,
    next_seq: u64,
    stats: NetworkStats,
}

impl<Msg> SimNetwork<Msg> {
    pub fn new(node_count: usize, profile: FaultProfile) -> Self {
        assert!(
            node_count >= 1,
            "invariant: SimNetwork requires at least 1 node"
        );
        profile.validate();
        Self {
            node_count,
            profile,
            queue: BinaryHeap::new(),
            blocked_links: BTreeSet::new(),
            paused_until_ms: BTreeMap::new(),
            next_seq: 0,
            stats: NetworkStats::default(),
        }
    }

    pub const fn node_count(&self) -> usize {
        self.node_count
    }

    pub const fn profile(&self) -> FaultProfile {
        self.profile
    }

    pub fn set_profile(&mut self, profile: FaultProfile) {
        profile.validate();
        self.profile = profile;
    }

    pub const fn stats(&self) -> NetworkStats {
        self.stats
    }

    pub fn inflight_len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn partition_link(&mut self, from: usize, to: usize) {
        self.assert_valid_node(from);
        self.assert_valid_node(to);
        self.blocked_links.insert((from, to));
    }

    pub fn heal_link(&mut self, from: usize, to: usize) {
        self.assert_valid_node(from);
        self.assert_valid_node(to);
        self.blocked_links.remove(&(from, to));
    }

    pub fn partition(&mut self, a: usize, b: usize) {
        self.partition_link(a, b);
        self.partition_link(b, a);
    }

    pub fn isolate(&mut self, node: usize) {
        self.assert_valid_node(node);
        for other in 0..self.node_count {
            if other != node {
                self.partition(node, other);
            }
        }
    }

    pub fn heal_node(&mut self, node: usize) {
        self.assert_valid_node(node);
        self.blocked_links
            .retain(|&(from, to)| from != node && to != node);
    }

    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
    }

    pub fn is_partitioned(&self, from: usize, to: usize) -> bool {
        self.blocked_links.contains(&(from, to))
    }

    pub fn pause_node(&mut self, node: usize, until_ms: u64) {
        self.assert_valid_node(node);
        self.paused_until_ms
            .entry(node)
            .and_modify(|existing| {
                if until_ms > *existing {
                    *existing = until_ms;
                }
            })
            .or_insert(until_ms);
    }

    pub fn resume_node(&mut self, node: usize) {
        self.assert_valid_node(node);
        self.paused_until_ms.remove(&node);
    }

    pub fn is_node_paused(&self, node: usize, now_ms: u64) -> bool {
        self.paused_until_ms
            .get(&node)
            .is_some_and(|&until_ms| now_ms < until_ms)
    }

    pub fn paused_until(&self, node: usize) -> Option<u64> {
        self.paused_until_ms.get(&node).copied()
    }

    pub fn next_deliver_ms(&self) -> Option<u64> {
        self.queue
            .peek()
            .map(|Reverse(scheduled)| scheduled.envelope.deliver_at_ms)
    }

    pub fn send_reliable(
        &mut self,
        from: usize,
        to: usize,
        now_ms: u64,
        delay_ms: u64,
        payload: Msg,
    ) {
        self.assert_valid_node(from);
        self.assert_valid_node(to);
        self.stats.sent += 1;
        let deliver_at_ms = now_ms.saturating_add(delay_ms);
        self.enqueue(from, to, now_ms, deliver_at_ms, payload);
    }

    pub fn pop_due(&mut self, now_ms: u64) -> Option<Envelope<Msg>> {
        while let Some(deliver_at_ms) = self.next_deliver_ms() {
            if deliver_at_ms > now_ms {
                return None;
            }
            let Reverse(scheduled) = self
                .queue
                .pop()
                .expect("invariant: peeked queue item must pop");
            let env = scheduled.envelope;
            if self.is_partitioned(env.from, env.to) {
                self.stats.dropped_by_partition += 1;
                continue;
            }
            if let Some(until_ms) = self.paused_until(env.to) {
                if now_ms < until_ms {
                    self.stats.deferred_by_pause += 1;
                    self.enqueue(env.from, env.to, env.sent_at_ms, until_ms, env.payload);
                    continue;
                }
                self.paused_until_ms.remove(&env.to);
            }
            self.stats.delivered += 1;
            return Some(env);
        }
        None
    }

    pub fn pop_next_deliverable(&mut self, clock: &SimClock) -> Option<Envelope<Msg>> {
        while let Some(Reverse(scheduled)) = self.queue.pop() {
            let env = scheduled.envelope;
            let now_ms = env.deliver_at_ms.max(clock.now_ms());
            clock.advance_to(now_ms);
            if self.is_partitioned(env.from, env.to) {
                self.stats.dropped_by_partition += 1;
                continue;
            }
            if let Some(until_ms) = self.paused_until(env.to) {
                if now_ms < until_ms {
                    self.stats.deferred_by_pause += 1;
                    self.enqueue(env.from, env.to, env.sent_at_ms, until_ms, env.payload);
                    continue;
                }
                self.paused_until_ms.remove(&env.to);
            }
            self.stats.delivered += 1;
            return Some(env);
        }
        None
    }

    fn assert_valid_node(&self, node: usize) {
        assert!(
            node < self.node_count,
            "invariant: node index {node} out of range 0..{}",
            self.node_count
        );
    }

    fn sample_delay(&self, rng: &mut SimRng) -> u64 {
        if self.profile.delay_ms_min == self.profile.delay_ms_max {
            return self.profile.delay_ms_min;
        }
        let upper = self.profile.delay_ms_max.saturating_add(1);
        if upper == self.profile.delay_ms_max {
            return rng.gen_range(self.profile.delay_ms_min..self.profile.delay_ms_max);
        }
        rng.gen_range(self.profile.delay_ms_min..upper)
    }

    fn enqueue(
        &mut self,
        from: usize,
        to: usize,
        sent_at_ms: u64,
        deliver_at_ms: u64,
        payload: Msg,
    ) {
        assert!(
            self.queue.len() < MAX_INFLIGHT_EVENTS,
            "invariant: SimNetwork exceeded MAX_INFLIGHT_EVENTS ({MAX_INFLIGHT_EVENTS})"
        );
        let seq = self.next_seq;
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .expect("invariant: SimNetwork sequence counter does not overflow u64");
        self.queue.push(Reverse(ScheduledEnvelope {
            envelope: Envelope {
                from,
                to,
                sent_at_ms,
                deliver_at_ms,
                seq,
                payload,
            },
        }));
    }
}

impl<Msg: Clone> SimNetwork<Msg> {
    pub fn send(
        &mut self,
        from: usize,
        to: usize,
        now_ms: u64,
        payload: Msg,
        rng: &mut SimRng,
    ) -> bool {
        self.assert_valid_node(from);
        self.assert_valid_node(to);
        self.stats.sent += 1;
        if self.is_partitioned(from, to) {
            self.stats.dropped_by_partition += 1;
            return false;
        }
        if rng.chance_pct(self.profile.drop_pct) {
            self.stats.dropped_by_fault += 1;
            return false;
        }
        let delay_ms = self.sample_delay(rng);
        let deliver_at_ms = now_ms.saturating_add(delay_ms);
        if rng.chance_pct(self.profile.duplicate_pct) && self.queue.len() + 1 < MAX_INFLIGHT_EVENTS
        {
            let dup_delay = self.sample_delay(rng).saturating_add(rng.gen_range(1..6));
            self.enqueue(
                from,
                to,
                now_ms,
                now_ms.saturating_add(dup_delay),
                payload.clone(),
            );
            self.stats.duplicated += 1;
        }
        self.enqueue(from, to, now_ms, deliver_at_ms, payload);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_orders_by_delivery_time_and_handles_pause_and_partition() {
        let clock = SimClock::new(1_000, 0, 500);
        let mut rng = SimRng::from_seed(7);
        let mut net = SimNetwork::new(3, FaultProfile::ideal());

        net.partition_link(0, 1);
        assert!(!net.send(0, 1, clock.now_ms(), "blocked", &mut rng));
        assert!(net.send(1, 0, clock.now_ms(), "asymmetric-ok", &mut rng));
        net.heal_all();

        net.pause_node(2, 1_500);
        assert!(net.send(0, 2, clock.now_ms(), "deferred", &mut rng));

        let first = net
            .pop_next_deliverable(&clock)
            .expect("asymmetric packet arrives first");
        assert_eq!(first.payload, "asymmetric-ok");
        assert_eq!(clock.now_ms(), 1_001);

        let second = net
            .pop_next_deliverable(&clock)
            .expect("paused node receives packet on resume");
        assert_eq!(second.payload, "deferred");
        assert_eq!(clock.now_ms(), 1_500);
        assert_eq!(net.stats().deferred_by_pause, 1);
        assert_eq!(net.stats().dropped_by_partition, 1);
    }
}
