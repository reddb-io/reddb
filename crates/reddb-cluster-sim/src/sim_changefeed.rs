#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Deterministic simulation testing (DST) suite for cluster-wide HLC changefeeds.
//!
//! Drives the real [`ClusterChangefeedManager`] across 150 deterministic seeds with:
//! - 3–5 data nodes owning 2–6 ranges across 1–3 watched collections,
//! - bounded per-node clock skew via [`SimClock`] and [`NodeClock`],
//! - concurrent `Insert`, `Update`, and `Delete` mutations recorded in a ground-truth oracle log,
//! - asymmetric network partitions and lagging range closed-timestamp caps,
//! - online mid-stream range splits with key migration and [`ClusterChangefeedManager::handle_range_split`],
//! - abrupt control-leader crashes and full [`ChangefeedCatalogEvent`] log rehydration,
//! - pause/resume/cancel interleaving and multi-collection fan-in, and
//! - strict wire codec roundtrip verification on every range scan RPC.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard};

use reddb_engine::hlc::DEFAULT_MAX_CLOCK_OFFSET_MS;
use reddb_server::cluster::changefeed::{
    changefeed_to_hlc, decode_changefeed_scan_reply, decode_changefeed_scan_request,
    encode_changefeed_scan_reply, encode_changefeed_scan_request, hlc_to_changefeed,
    ChangefeedCatalogEvent, ChangefeedControlError, ChangefeedEnvelope, ChangefeedEventKind,
    ChangefeedHlc, ChangefeedJob, ChangefeedJobStatus, ChangefeedScanRangeReply,
    ChangefeedScanRangeRequest, ChangefeedScannedChange, ChangefeedSinkKind, ChangefeedSpec,
    ChangefeedStepOutcome, ClusterChangefeedHost, ClusterChangefeedManager,
    MIN_CHANGEFEED_RESOLVED_INTERVAL_MS,
};

use crate::clock::{NodeClock, SimClock};
use crate::network::{FaultProfile, SimNetwork};
use crate::rng::SimRng;
use crate::scenarios::DigestHasher;

const BASE_SIM_TIME_MS: u64 = 1_700_000_000_000;
const INITIAL_CLOCK_OFFSET_MS: u64 = 120;
const TICK_STEP_MS: u64 = 45;
const MAX_CLOCK_SKEW_MS: i64 = 25;
const KEY_SPACE_MAX: u32 = 10_000;
const CHAOS_TICKS: usize = 64;
const MAX_SETTLE_TICKS: usize = 160;
const MAX_RANGES_PER_COLLECTION: usize = 6;
const POLL_LIMIT: usize = 512;
const ALL_COLLECTIONS: [&str; 3] = ["events", "orders", "users"];

const _: () = assert!(INITIAL_CLOCK_OFFSET_MS > 50);
const _: () = assert!(TICK_STEP_MS >= 20);
const _: () = assert!(MIN_CHANGEFEED_RESOLVED_INTERVAL_MS == 100);

/// Deterministic summary and digest for one cluster HLC changefeed DST seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimChangefeedReport {
    pub seed: u64,
    pub node_count: usize,
    pub collection_count: usize,
    pub initial_range_count: usize,
    pub final_range_count: usize,
    pub mutations_committed: u64,
    pub data_events_delivered: u64,
    pub resolved_events_delivered: u64,
    pub partitions_injected: u64,
    pub splits_executed: u64,
    pub leader_crashes_recovered: u64,
    pub pause_resume_cycles: u64,
    pub scan_errors_observed: u64,
    pub wire_codec_checks: u64,
    pub final_resolved_hlc: ChangefeedHlc,
    pub digest: u64,
}

/// Executes one deterministic cluster HLC changefeed DST seed and verifies all 4 safety oracles.
pub fn run_changefeed_seed(seed: u64) -> SimChangefeedReport {
    ChangefeedClusterSim::new(seed).run()
}

#[derive(Debug, Clone)]
struct SeedConfig {
    node_count: usize,
    collections: Vec<String>,
    initial_ranges_per_collection: usize,
    max_batch_rows: usize,
    partition_start_tick: usize,
    partition_duration_ticks: usize,
    lag_start_tick: Option<usize>,
    lag_duration_ticks: usize,
    split_ticks: Vec<usize>,
    crash_ticks: Vec<usize>,
    pause_windows: Vec<(usize, usize)>,
    spawn_secondary_cancelled_job: bool,
}

impl SeedConfig {
    fn from_seed(seed: u64, rng: &mut SimRng) -> Self {
        let multi_collection_mode = seed > 100;
        let node_count = rng.gen_usize(3..6);
        let collection_count = if multi_collection_mode {
            rng.gen_usize(2..4)
        } else if rng.chance_pct(40) {
            2
        } else {
            1
        };
        let collections: Vec<String> = ALL_COLLECTIONS
            .iter()
            .take(collection_count)
            .map(|name| (*name).to_owned())
            .collect();
        let initial_ranges_per_collection = if collection_count == 1 {
            rng.gen_usize(2..5)
        } else {
            2
        };
        let max_batch_rows = rng.gen_usize(2..9);
        let partition_start_tick = rng.gen_usize(8..16);
        let partition_duration_ticks = rng.gen_usize(6..12);
        let lag_start_tick = rng.chance_pct(65).then(|| rng.gen_usize(28..38));
        let lag_duration_ticks = rng.gen_usize(5..10);

        let first_split = rng.gen_usize(18..26);
        let mut split_ticks = vec![first_split];
        if rng.chance_pct(65) {
            split_ticks.push(rng.gen_usize(40..50));
        }

        let first_crash = rng.gen_usize(22..34);
        let mut crash_ticks = vec![first_crash];
        if rng.chance_pct(55) {
            crash_ticks.push(rng.gen_usize(46..56));
        }

        let mut pause_windows = Vec::new();
        if multi_collection_mode {
            let p1_start = rng.gen_usize(10..18);
            let p1_end = p1_start + rng.gen_usize(4..9);
            pause_windows.push((p1_start, p1_end));
            if rng.chance_pct(75) {
                let p2_start = rng.gen_usize(34..44);
                let p2_end = p2_start + rng.gen_usize(4..8);
                pause_windows.push((p2_start, p2_end));
            }
        } else if rng.chance_pct(50) {
            let p_start = rng.gen_usize(32..42);
            let p_end = p_start + rng.gen_usize(4..8);
            pause_windows.push((p_start, p_end));
        }

        Self {
            node_count,
            collections,
            initial_ranges_per_collection,
            max_batch_rows,
            partition_start_tick,
            partition_duration_ticks,
            lag_start_tick,
            lag_duration_ticks,
            split_ticks,
            crash_ticks,
            pause_windows,
            spawn_secondary_cancelled_job: multi_collection_mode && rng.chance_pct(70),
        }
    }
}

#[derive(Debug, Clone)]
struct OracleMutation {
    collection: String,
    range_id: u64,
    hlc: ChangefeedHlc,
    entity_id: u64,
    kind: ChangefeedEventKind,
    key: String,
    value: String,
}

impl OracleMutation {
    fn encoded_key(&self) -> String {
        format!("{}={}", self.key, self.value)
    }

    fn delivery_tuple(&self) -> (String, ChangefeedHlc, u64, &'static str, String) {
        (
            self.collection.clone(),
            self.hlc,
            self.entity_id,
            self.kind.as_str(),
            self.encoded_key(),
        )
    }
}

#[derive(Debug, Clone)]
struct SimRangeRecord {
    key_num: u32,
    change: ChangefeedScannedChange,
}

#[derive(Debug, Clone)]
struct SimLiveRow {
    entity_id: u64,
    key_num: u32,
    key: String,
}

#[derive(Debug, Clone)]
struct SimRangeState {
    collection: String,
    range_id: u64,
    lower_key: u32,
    upper_key: u32,
    owner_idx: usize,
    owner_epoch: u64,
    live_rows: BTreeMap<u64, SimLiveRow>,
    changes: Vec<SimRangeRecord>,
    lag_cap: Option<ChangefeedHlc>,
    last_reported_closed_hlc: ChangefeedHlc,
}

struct SimNode {
    node_id: String,
    clock: NodeClock,
}

struct SimChangefeedState {
    seed: u64,
    clock: SimClock,
    rng: SimRng,
    network: SimNetwork<()>,
    nodes: Vec<SimNode>,
    leader_idx: usize,
    is_leader: bool,
    has_lease: bool,
    watched_collections: Vec<String>,
    ranges: BTreeMap<(String, u64), SimRangeState>,
    next_range_id: BTreeMap<String, u64>,
    next_entity_id: u64,
    next_val_seq: u64,
    event_log: Vec<ChangefeedCatalogEvent>,
    oracle_mutations: Vec<OracleMutation>,
    wire_codec_checks: u64,
    digest: DigestHasher,
}

impl SimChangefeedState {
    fn new(seed: u64, cfg: &SeedConfig, start_hlc: ChangefeedHlc) -> Self {
        let mut rng = SimRng::from_seed(seed ^ 0xcf00_5eed_0001);
        let clock = SimClock::new(
            BASE_SIM_TIME_MS + INITIAL_CLOCK_OFFSET_MS,
            MAX_CLOCK_SKEW_MS,
            DEFAULT_MAX_CLOCK_OFFSET_MS,
        );
        let mut nodes = Vec::with_capacity(cfg.node_count);
        for idx in 0..cfg.node_count {
            let skew = rng.gen_i64_inclusive(-MAX_CLOCK_SKEW_MS, MAX_CLOCK_SKEW_MS);
            nodes.push(SimNode {
                node_id: format!("cf-node-{idx}"),
                clock: clock.spawn_node_clock(idx, skew),
            });
        }

        let mut ranges = BTreeMap::new();
        let mut next_range_id = BTreeMap::new();
        let per_coll = u32::try_from(cfg.initial_ranges_per_collection)
            .expect("invariant: initial range count fits u32");
        let stride = KEY_SPACE_MAX / per_coll;
        for (coll_idx, coll) in cfg.collections.iter().enumerate() {
            for r_idx in 0..cfg.initial_ranges_per_collection {
                let rid = u64::try_from(r_idx + 1).expect("invariant: range id fits u64");
                let r_u32 = u32::try_from(r_idx).expect("invariant: range index fits u32");
                let lower = r_u32 * stride;
                let upper = if r_idx + 1 == cfg.initial_ranges_per_collection {
                    KEY_SPACE_MAX
                } else {
                    (r_u32 + 1) * stride
                };
                // Distribute initial owners across non-leader and leader nodes deterministically.
                let owner_idx = (coll_idx + r_idx + 1) % cfg.node_count;
                ranges.insert(
                    (coll.clone(), rid),
                    SimRangeState {
                        collection: coll.clone(),
                        range_id: rid,
                        lower_key: lower,
                        upper_key: upper,
                        owner_idx,
                        owner_epoch: 1,
                        live_rows: BTreeMap::new(),
                        changes: Vec::new(),
                        lag_cap: None,
                        last_reported_closed_hlc: start_hlc,
                    },
                );
            }
            let next_id = u64::try_from(cfg.initial_ranges_per_collection + 1)
                .expect("invariant: next range id fits u64");
            next_range_id.insert(coll.clone(), next_id);
        }

        Self {
            seed,
            clock,
            rng,
            network: SimNetwork::new(cfg.node_count, FaultProfile::ideal()),
            nodes,
            leader_idx: 0,
            is_leader: true,
            has_lease: true,
            watched_collections: cfg.collections.clone(),
            ranges,
            next_range_id,
            next_entity_id: 1,
            next_val_seq: 1,
            event_log: Vec::new(),
            oracle_mutations: Vec::new(),
            wire_codec_checks: 0,
            digest: DigestHasher::new(seed),
        }
    }

    fn node_index(&self, node_id: &str) -> Option<usize> {
        self.nodes.iter().position(|n| n.node_id == node_id)
    }

    fn is_owner_partitioned(&self, owner_idx: usize) -> bool {
        self.network.is_partitioned(self.leader_idx, owner_idx)
            || self.network.is_partitioned(owner_idx, self.leader_idx)
    }

    fn inject_random_mutations(&mut self, count: usize) {
        let range_keys: Vec<(String, u64)> = self.ranges.keys().cloned().collect();
        if range_keys.is_empty() {
            return;
        }
        for _ in 0..count {
            let pick = self.rng.gen_usize(0..range_keys.len());
            let (coll, rid) = &range_keys[pick];
            self.apply_single_mutation(coll, *rid);
        }
    }

    fn choose_mutation_op(
        &mut self,
        coll: &str,
        rid: u64,
        lower_key: u32,
        upper_key: u32,
        live_ids: &[u64],
    ) -> (ChangefeedEventKind, u64, u32, String, String) {
        let val_seq = self.next_val_seq;
        self.next_val_seq = self.next_val_seq.saturating_add(1);
        let op_roll = self.rng.gen_range(0..100);

        if live_ids.is_empty() || op_roll < 50 {
            let eid = self.next_entity_id;
            self.next_entity_id = self.next_entity_id.saturating_add(1);
            let k_u64 = self
                .rng
                .gen_range(u64::from(lower_key)..u64::from(upper_key));
            let k_num = u32::try_from(k_u64).expect("invariant: key_num fits u32");
            let key = format!("k{k_num:04}");
            let value = format!("ins-{val_seq}");
            if let Some(range) = self.ranges.get_mut(&(coll.to_owned(), rid)) {
                range.live_rows.insert(
                    eid,
                    SimLiveRow {
                        entity_id: eid,
                        key_num: k_num,
                        key: key.clone(),
                    },
                );
            }
            (ChangefeedEventKind::Insert, eid, k_num, key, value)
        } else if op_roll < 82 {
            let eid = live_ids[self.rng.gen_usize(0..live_ids.len())];
            let row = self
                .ranges
                .get(&(coll.to_owned(), rid))
                .and_then(|r| r.live_rows.get(&eid))
                .cloned()
                .expect("invariant: chosen live row exists");
            (
                ChangefeedEventKind::Update,
                row.entity_id,
                row.key_num,
                row.key,
                format!("upd-{val_seq}"),
            )
        } else {
            let eid = live_ids[self.rng.gen_usize(0..live_ids.len())];
            let row = self
                .ranges
                .get_mut(&(coll.to_owned(), rid))
                .and_then(|r| r.live_rows.remove(&eid))
                .expect("invariant: chosen live row removed");
            (
                ChangefeedEventKind::Delete,
                row.entity_id,
                row.key_num,
                row.key,
                format!("del-{val_seq}"),
            )
        }
    }

    fn apply_single_mutation(&mut self, coll: &str, rid: u64) {
        let Some((owner_idx, lower_key, upper_key, live_ids)) =
            self.ranges.get(&(coll.to_owned(), rid)).map(|range| {
                let ids: Vec<u64> = range.live_rows.keys().copied().collect();
                (range.owner_idx, range.lower_key, range.upper_key, ids)
            })
        else {
            return;
        };

        let hlc = hlc_to_changefeed(
            self.nodes[owner_idx]
                .clock
                .hlc_now()
                .expect("invariant: local HLC mutation tick succeeds"),
        );
        let (kind, entity_id, key_num, key, value) =
            self.choose_mutation_op(coll, rid, lower_key, upper_key, &live_ids);

        let encoded_key = format!("{key}={value}");
        let scanned = ChangefeedScannedChange {
            hlc,
            entity_id,
            logical_id: Some(encoded_key.clone()),
            kind,
            key: Some(encoded_key),
            before: None,
            after: None,
        };
        if let Some(range) = self.ranges.get_mut(&(coll.to_owned(), rid)) {
            range.changes.push(SimRangeRecord {
                key_num,
                change: scanned,
            });
            range.changes.sort_by(|a, b| {
                a.change
                    .hlc
                    .cmp(&b.change.hlc)
                    .then_with(|| a.change.entity_id.cmp(&b.change.entity_id))
            });
        }
        self.oracle_mutations.push(OracleMutation {
            collection: coll.to_owned(),
            range_id: rid,
            hlc,
            entity_id,
            kind,
            key,
            value,
        });
    }

    fn partition_parent_state_for_split(
        parent: &mut SimRangeState,
        split_key: u32,
        new_epoch: u64,
    ) -> (BTreeMap<u64, SimLiveRow>, Vec<SimRangeRecord>) {
        parent.upper_key = split_key;
        parent.owner_epoch = new_epoch;
        let mut kept_live = BTreeMap::new();
        let mut right_live = BTreeMap::new();
        for (eid, row) in std::mem::take(&mut parent.live_rows) {
            if row.key_num >= split_key {
                right_live.insert(eid, row);
            } else {
                kept_live.insert(eid, row);
            }
        }
        parent.live_rows = kept_live;

        let mut kept_changes = Vec::new();
        let mut right_changes = Vec::new();
        for rec in std::mem::take(&mut parent.changes) {
            if rec.key_num >= split_key {
                right_changes.push(rec);
            } else {
                kept_changes.push(rec);
            }
        }
        parent.changes = kept_changes;
        right_changes.sort_by(|a, b| {
            a.change
                .hlc
                .cmp(&b.change.hlc)
                .then_with(|| a.change.entity_id.cmp(&b.change.entity_id))
        });
        (right_live, right_changes)
    }

    fn execute_storage_split(&mut self, coll: &str, parent_rid: u64) -> Option<(u64, u64, u64)> {
        let parent_key = (coll.to_owned(), parent_rid);
        let (lower, upper, parent_owner_idx, old_epoch, last_closed) = {
            let parent = self.ranges.get(&parent_key)?;
            if parent.upper_key <= parent.lower_key + 4 {
                return None;
            }
            if self.is_owner_partitioned(parent.owner_idx) || parent.lag_cap.is_some() {
                return None;
            }
            (
                parent.lower_key,
                parent.upper_key,
                parent.owner_idx,
                parent.owner_epoch,
                parent.last_reported_closed_hlc,
            )
        };

        let split_key = lower + (upper - lower) / 2;
        let right_rid = *self
            .next_range_id
            .get(coll)
            .expect("invariant: next_range_id tracked for collection");
        self.next_range_id
            .insert(coll.to_owned(), right_rid.saturating_add(1));

        let mut right_owner_idx = parent_owner_idx;
        for offset in 1..self.nodes.len() {
            let candidate = (parent_owner_idx + offset) % self.nodes.len();
            if !self.is_owner_partitioned(candidate) {
                right_owner_idx = candidate;
                break;
            }
        }

        let parent_hlc = hlc_to_changefeed(
            self.nodes[parent_owner_idx]
                .clock
                .hlc_now()
                .expect("invariant: parent HLC tick succeeds"),
        );
        let _ = self.nodes[right_owner_idx]
            .clock
            .hlc_observe(changefeed_to_hlc(parent_hlc));

        let new_epoch = old_epoch.saturating_add(1);
        let parent = self
            .ranges
            .get_mut(&parent_key)
            .expect("invariant: validated split parent exists");
        let (right_live, right_changes) =
            Self::partition_parent_state_for_split(parent, split_key, new_epoch);

        self.ranges.insert(
            (coll.to_owned(), right_rid),
            SimRangeState {
                collection: coll.to_owned(),
                range_id: right_rid,
                lower_key: split_key,
                upper_key: upper,
                owner_idx: right_owner_idx,
                owner_epoch: new_epoch,
                live_rows: right_live,
                changes: right_changes,
                lag_cap: None,
                last_reported_closed_hlc: last_closed,
            },
        );
        self.digest.mix_u64(parent_rid);
        self.digest.mix_u64(right_rid);
        self.digest.mix_u64(new_epoch);
        Some((parent_rid, right_rid, new_epoch))
    }

    fn verify_scan_request_codec(
        &mut self,
        req: &ChangefeedScanRangeRequest,
    ) -> Result<(), String> {
        let encoded_req = encode_changefeed_scan_request(req)?;
        let decoded_req = decode_changefeed_scan_request(&encoded_req)?
            .ok_or_else(|| "decoded scan request missing prefix".to_owned())?;
        assert_eq!(
            &decoded_req, req,
            "reproduce with SEED={}: scan request wire codec mismatch",
            self.seed
        );
        self.wire_codec_checks = self.wire_codec_checks.saturating_add(1);
        Ok(())
    }

    fn verify_scan_reply_codec(&mut self, reply: &ChangefeedScanRangeReply) -> Result<(), String> {
        let encoded_reply = encode_changefeed_scan_reply(reply)?;
        let decoded_reply = decode_changefeed_scan_reply(&encoded_reply)?;
        assert_eq!(
            &decoded_reply, reply,
            "reproduce with SEED={}: scan reply wire codec mismatch",
            self.seed
        );
        self.wire_codec_checks = self.wire_codec_checks.saturating_add(1);
        Ok(())
    }

    fn scan_range_changes_inner(
        &mut self,
        owner_id: &str,
        req: &ChangefeedScanRangeRequest,
    ) -> Result<ChangefeedScanRangeReply, String> {
        self.verify_scan_request_codec(req)?;

        let owner_idx = self
            .node_index(owner_id)
            .ok_or_else(|| format!("unknown owner node '{owner_id}'"))?;
        if self.is_owner_partitioned(owner_idx) {
            return Err(format!("owner '{owner_id}' is partitioned from leader"));
        }

        let range_key = (req.collection.clone(), req.range_id);
        let (expected_owner, range_epoch, lag_cap) = {
            let range = self
                .ranges
                .get(&range_key)
                .ok_or_else(|| format!("range {}/{} not found", req.collection, req.range_id))?;
            (range.owner_idx, range.owner_epoch, range.lag_cap)
        };
        if expected_owner != owner_idx {
            return Err(format!(
                "owner mismatch for {}/{}",
                req.collection, req.range_id
            ));
        }

        let _ = self.nodes[owner_idx]
            .clock
            .hlc_observe(changefeed_to_hlc(req.after_hlc));
        let owner_hlc = hlc_to_changefeed(
            self.nodes[owner_idx]
                .clock
                .hlc_now()
                .expect("invariant: range owner HLC scan tick succeeds"),
        );

        let mut effective_up_to = req.up_to_hlc.min(owner_hlc);
        if let Some(cap) = lag_cap {
            effective_up_to = effective_up_to.min(cap);
        }

        let range = self
            .ranges
            .get_mut(&range_key)
            .expect("invariant: validated range exists");
        if effective_up_to > req.after_hlc
            && range
                .changes
                .iter()
                .any(|rec| rec.change.hlc == effective_up_to)
        {
            let stepped_back = prev_hlc(effective_up_to);
            if stepped_back >= req.after_hlc {
                effective_up_to = stepped_back;
            }
        }

        let eligible: Vec<ChangefeedScannedChange> = range
            .changes
            .iter()
            .filter(|rec| {
                let c = &rec.change;
                let after_cursor = c.hlc > req.after_hlc
                    || (c.hlc == req.after_hlc && c.entity_id > req.after_entity_id);
                after_cursor && c.hlc <= effective_up_to
            })
            .map(|rec| rec.change.clone())
            .collect();

        let has_more = eligible.len() > req.max_rows;
        let batch: Vec<ChangefeedScannedChange> = eligible.into_iter().take(req.max_rows).collect();
        let max_emitted_hlc = batch.last().map_or(ChangefeedHlc::ZERO, |c| c.hlc);
        let last_entity_id = batch
            .last()
            .map_or(req.after_entity_id, |change| change.entity_id);
        let range_closed_hlc = if has_more {
            req.after_hlc
        } else {
            effective_up_to
        };
        range.last_reported_closed_hlc = range
            .last_reported_closed_hlc
            .max(range_closed_hlc)
            .max(max_emitted_hlc);

        let reply = ChangefeedScanRangeReply {
            range_id: req.range_id,
            owner_epoch: range_epoch,
            changes: batch,
            range_closed_hlc,
            last_entity_id,
            has_more,
        };
        self.verify_scan_reply_codec(&reply)?;
        Ok(reply)
    }

    fn max_catalog_hlc(&self) -> ChangefeedHlc {
        let mut best = ChangefeedHlc::ZERO;
        for event in &self.event_log {
            match event {
                ChangefeedCatalogEvent::UpsertJob { job } => {
                    best = best.max(job.resolved_hlc).max(job.spec.start_hlc);
                    for cursor in job.cursors.values() {
                        best = best.max(cursor.high_water_hlc);
                    }
                }
                ChangefeedCatalogEvent::AdvanceCursor { cursor, .. } => {
                    best = best.max(cursor.high_water_hlc);
                }
                ChangefeedCatalogEvent::AdvanceResolvedHlc { resolved_hlc, .. } => {
                    best = best.max(*resolved_hlc);
                }
                ChangefeedCatalogEvent::UpdateStatus { .. } => {}
            }
        }
        best
    }
}

const fn prev_hlc(ts: ChangefeedHlc) -> ChangefeedHlc {
    if ts.logical > 0 {
        ChangefeedHlc::from_parts(ts.physical_ms, ts.logical - 1)
    } else if ts.physical_ms > 0 {
        ChangefeedHlc::from_parts(ts.physical_ms - 1, u32::MAX)
    } else {
        ChangefeedHlc::ZERO
    }
}

struct SimChangefeedHost {
    inner: Mutex<SimChangefeedState>,
}

impl SimChangefeedHost {
    fn new(state: SimChangefeedState) -> Self {
        Self {
            inner: Mutex::new(state),
        }
    }

    fn lock(&self) -> MutexGuard<'_, SimChangefeedState> {
        self.inner
            .lock()
            .expect("invariant: sim changefeed host mutex not poisoned")
    }
}

impl ClusterChangefeedHost for SimChangefeedHost {
    fn is_control_leader(&self) -> bool {
        self.lock().is_leader
    }

    fn has_valid_cluster_lease(&self) -> bool {
        self.lock().has_lease
    }

    fn now_ms(&self) -> u64 {
        let state = self.lock();
        state.nodes[state.leader_idx].clock.local_wall_ms()
    }

    fn current_cluster_hlc(&self) -> ChangefeedHlc {
        let state = self.lock();
        hlc_to_changefeed(
            state.nodes[state.leader_idx]
                .clock
                .hlc_now()
                .expect("invariant: leader HLC tick succeeds"),
        )
    }

    fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)> {
        let state = self.lock();
        state
            .ranges
            .values()
            .filter(|r| r.collection == collection)
            .map(|r| {
                (
                    r.range_id,
                    state.nodes[r.owner_idx].node_id.clone(),
                    r.owner_epoch,
                )
            })
            .collect()
    }

    fn persist_event(&self, event: ChangefeedCatalogEvent) -> Result<(), String> {
        let mut state = self.lock();
        match &event {
            ChangefeedCatalogEvent::AdvanceResolvedHlc { resolved_hlc, .. } => {
                state.digest.mix_u64(resolved_hlc.physical_ms);
                state.digest.mix_u64(u64::from(resolved_hlc.logical));
            }
            ChangefeedCatalogEvent::AdvanceCursor {
                cursor,
                events_delta,
                ..
            } => {
                state.digest.mix_u64(cursor.range_id);
                state.digest.mix_u64(*events_delta);
            }
            ChangefeedCatalogEvent::UpdateStatus { status, .. } => {
                state.digest.mix_bytes(status.as_str().as_bytes());
            }
            ChangefeedCatalogEvent::UpsertJob { job } => {
                state.digest.mix_bytes(job.job_id.as_bytes());
            }
        }
        state.event_log.push(event);
        Ok(())
    }

    fn scan_range_changes(
        &self,
        owner_id: &str,
        req: &ChangefeedScanRangeRequest,
    ) -> Result<ChangefeedScanRangeReply, String> {
        self.lock().scan_range_changes_inner(owner_id, req)
    }
}

#[derive(Debug)]
struct JobOracleConsumer {
    job_id: String,
    watched_collections: BTreeSet<String>,
    start_hlc: ChangefeedHlc,
    last_polled_seq: u64,
    last_emitted_resolved_hlc: ChangefeedHlc,
    data_events_delivered: u64,
    resolved_events_delivered: u64,
    delivered_mutations: BTreeSet<(String, ChangefeedHlc, u64, &'static str, String)>,
}

impl JobOracleConsumer {
    fn new(job_id: String, collections: &[String], start_hlc: ChangefeedHlc) -> Self {
        Self {
            job_id,
            watched_collections: collections.iter().cloned().collect(),
            start_hlc,
            last_polled_seq: 0,
            last_emitted_resolved_hlc: ChangefeedHlc::ZERO,
            data_events_delivered: 0,
            resolved_events_delivered: 0,
            delivered_mutations: BTreeSet::new(),
        }
    }

    fn consume(
        &mut self,
        envelopes: Vec<ChangefeedEnvelope>,
        is_paused: bool,
        seed: u64,
        digest: &mut DigestHasher,
    ) {
        if is_paused {
            assert!(
                envelopes.is_empty(),
                "reproduce with SEED={seed}: paused job {} emitted {} envelopes",
                self.job_id,
                envelopes.len()
            );
            return;
        }
        for env in envelopes {
            assert!(
                env.seq > self.last_polled_seq,
                "reproduce with SEED={seed}: non-monotonic seq on {}: {} <= {}",
                self.job_id,
                env.seq,
                self.last_polled_seq
            );
            self.last_polled_seq = env.seq;
            digest.mix_u64(env.seq);
            digest.mix_u64(env.hlc.physical_ms);
            digest.mix_u64(u64::from(env.hlc.logical));

            match env.kind {
                ChangefeedEventKind::Resolved => {
                    // Oracle 2: Monotonic Resolved Watermark Oracle.
                    assert!(
                        env.hlc > self.last_emitted_resolved_hlc,
                        "reproduce with SEED={seed}: Resolved watermark regressed or duplicated \
                         on {}: prev={} curr={}",
                        self.job_id,
                        self.last_emitted_resolved_hlc,
                        env.hlc
                    );
                    self.last_emitted_resolved_hlc = env.hlc;
                    self.resolved_events_delivered =
                        self.resolved_events_delivered.saturating_add(1);
                }
                ChangefeedEventKind::Insert
                | ChangefeedEventKind::Update
                | ChangefeedEventKind::Delete => {
                    // Oracle 1: Resolved Timestamp Safety Oracle.
                    assert!(
                        env.hlc > self.last_emitted_resolved_hlc,
                        "reproduce with SEED={seed}: Resolved Timestamp Safety violated on {}: \
                         data event ({}) hlc={} <= last_emitted_resolved_hlc={}",
                        self.job_id,
                        env.kind,
                        env.hlc,
                        self.last_emitted_resolved_hlc
                    );
                    let coll = env
                        .collection
                        .expect("invariant: data envelope carries collection");
                    let entity_id = env
                        .entity_id
                        .expect("invariant: data envelope carries entity_id");
                    let key = env.key.expect("invariant: data envelope carries key");
                    assert!(
                        self.watched_collections.contains(&coll),
                        "reproduce with SEED={seed}: job {} emitted unwatched collection {coll}",
                        self.job_id
                    );
                    digest.mix_bytes(coll.as_bytes());
                    digest.mix_u64(entity_id);
                    self.delivered_mutations.insert((
                        coll,
                        env.hlc,
                        entity_id,
                        env.kind.as_str(),
                        key,
                    ));
                    self.data_events_delivered = self.data_events_delivered.saturating_add(1);
                }
            }
        }
    }
}

struct ActivePartition {
    victim_node: usize,
    heal_tick: usize,
    watermark_cap: ChangefeedHlc,
}

struct ActiveLagCap {
    range_key: (String, u64),
    clear_tick: usize,
    watermark_cap: ChangefeedHlc,
}

struct ChangefeedClusterSim {
    seed: u64,
    cfg: SeedConfig,
    host: SimChangefeedHost,
    manager: ClusterChangefeedManager,
    primary_consumer: JobOracleConsumer,
    secondary_job_id: Option<String>,
    initial_range_count: usize,
    active_partition: Option<ActivePartition>,
    active_lag: Option<ActiveLagCap>,
    partitions_injected: u64,
    splits_executed: u64,
    leader_crashes_recovered: u64,
    pause_resume_cycles: u64,
    scan_errors_observed: u64,
}

impl ChangefeedClusterSim {
    fn new(seed: u64) -> Self {
        let mut plan_rng = SimRng::from_seed(seed);
        let cfg = SeedConfig::from_seed(seed, &mut plan_rng);
        let start_hlc = ChangefeedHlc::from_parts(BASE_SIM_TIME_MS, 0);
        let state = SimChangefeedState::new(seed, &cfg, start_hlc);
        let initial_range_count = state.ranges.len();
        let host = SimChangefeedHost::new(state);
        let manager = ClusterChangefeedManager::new();

        let mut spec = ChangefeedSpec::new(cfg.collections.clone(), ChangefeedSinkKind::PollBuffer);
        spec.start_hlc = start_hlc;
        spec.resolved_interval_ms = MIN_CHANGEFEED_RESOLVED_INTERVAL_MS;
        spec.max_batch_rows = cfg.max_batch_rows;
        let primary_job = manager
            .create_job(&host, spec)
            .expect("invariant: create primary changefeed job succeeds");
        let primary_consumer =
            JobOracleConsumer::new(primary_job.job_id, &cfg.collections, start_hlc);

        let secondary_job_id = if cfg.spawn_secondary_cancelled_job {
            let mut sec_spec = ChangefeedSpec::new(
                vec![cfg.collections[0].clone()],
                ChangefeedSinkKind::PollBuffer,
            );
            sec_spec.start_hlc = start_hlc;
            sec_spec.resolved_interval_ms = MIN_CHANGEFEED_RESOLVED_INTERVAL_MS;
            sec_spec.max_batch_rows = cfg.max_batch_rows;
            let sec_job = manager
                .create_job(&host, sec_spec)
                .expect("invariant: create secondary changefeed job succeeds");
            Some(sec_job.job_id)
        } else {
            None
        };

        Self {
            seed,
            cfg,
            host,
            manager,
            primary_consumer,
            secondary_job_id,
            initial_range_count,
            active_partition: None,
            active_lag: None,
            partitions_injected: 0,
            splits_executed: 0,
            leader_crashes_recovered: 0,
            pause_resume_cycles: 0,
            scan_errors_observed: 0,
        }
    }

    fn run(mut self) -> SimChangefeedReport {
        for tick in 0..CHAOS_TICKS {
            self.step_chaos_tick(tick);
        }
        self.heal_all_faults_and_resume();
        self.drain_to_quiescence();
        self.verify_zero_loss_completeness_oracle();
        self.verify_cancel_and_terminal_non_resurrection_oracle();
        self.finish()
    }

    fn step_chaos_tick(&mut self, tick: usize) {
        {
            let mut state = self.host.lock();
            state.clock.advance_by(TICK_STEP_MS);
            if tick.is_multiple_of(5) {
                let node_count = state.nodes.len();
                let target = state.rng.gen_usize(0..node_count);
                let drift = state.rng.gen_i64_inclusive(-4, 4);
                state.nodes[target].clock.inject_drift_step(drift);
            }
            let writes_this_tick = state.rng.gen_usize(1..5);
            state.inject_random_mutations(writes_this_tick);
        }

        self.manage_partition_fault(tick);
        self.manage_lag_fault(tick);
        self.manage_pause_resume(tick);

        if self.cfg.split_ticks.contains(&tick) {
            self.try_execute_online_split();
        }
        if tick == 24 {
            self.maybe_cancel_secondary_job();
        }

        self.step_manager_and_poll();
        self.assert_stall_bounds();

        if self.cfg.crash_ticks.contains(&tick) {
            self.crash_and_rehydrate_leader();
        }
    }

    fn manage_partition_fault(&mut self, tick: usize) {
        if let Some(ref active) = self.active_partition {
            if tick >= active.heal_tick {
                self.host.lock().network.heal_all();
                self.active_partition = None;
            }
            return;
        }
        if tick != self.cfg.partition_start_tick {
            return;
        }
        let mut state = self.host.lock();
        let leader = state.leader_idx;
        // Choose a non-leader node that owns at least one watched range.
        let candidates: Vec<usize> = (0..state.nodes.len())
            .filter(|&idx| {
                idx != leader
                    && state.ranges.values().any(|r| {
                        r.owner_idx == idx && state.watched_collections.contains(&r.collection)
                    })
            })
            .collect();
        let Some(&victim) = state.rng.pick(&candidates) else {
            return;
        };
        let cap = state
            .ranges
            .values()
            .filter(|r| r.owner_idx == victim && state.watched_collections.contains(&r.collection))
            .map(|r| r.last_reported_closed_hlc)
            .min()
            .expect("invariant: chosen victim owns at least one watched range");
        // Asymmetric partition: drop leader -> victim scan RPCs.
        state.network.partition_link(leader, victim);
        state
            .digest
            .mix_u64(u64::try_from(victim).expect("fits u64") ^ 0x5050);
        drop(state);

        self.active_partition = Some(ActivePartition {
            victim_node: victim,
            heal_tick: tick + self.cfg.partition_duration_ticks,
            watermark_cap: cap,
        });
        self.partitions_injected = self.partitions_injected.saturating_add(1);
    }

    fn manage_lag_fault(&mut self, tick: usize) {
        if let Some(ref active) = self.active_lag {
            if tick >= active.clear_tick {
                if let Some(range) = self.host.lock().ranges.get_mut(&active.range_key) {
                    range.lag_cap = None;
                }
                self.active_lag = None;
            }
            return;
        }
        if self.cfg.lag_start_tick != Some(tick) || self.active_partition.is_some() {
            return;
        }
        let mut state = self.host.lock();
        let keys: Vec<(String, u64)> = state.ranges.keys().cloned().collect();
        let Some(chosen) = state.rng.pick(&keys).cloned() else {
            return;
        };
        let cap = {
            let range = state
                .ranges
                .get_mut(&chosen)
                .expect("invariant: picked range exists");
            let frozen = range.last_reported_closed_hlc;
            range.lag_cap = Some(frozen);
            frozen
        };
        drop(state);
        self.active_lag = Some(ActiveLagCap {
            range_key: chosen,
            clear_tick: tick + self.cfg.lag_duration_ticks,
            watermark_cap: cap,
        });
    }

    fn manage_pause_resume(&mut self, tick: usize) {
        let jid = self.primary_consumer.job_id.clone();
        for &(start, end) in &self.cfg.pause_windows {
            if tick == start {
                let paused = self
                    .manager
                    .pause_job(&self.host, &jid)
                    .expect("invariant: pause active job succeeds");
                assert_eq!(paused.status, ChangefeedJobStatus::Paused);
            } else if tick == end {
                let resumed = self
                    .manager
                    .resume_job(&self.host, &jid)
                    .expect("invariant: resume paused job succeeds");
                assert_eq!(resumed.status, ChangefeedJobStatus::Running);
                self.pause_resume_cycles = self.pause_resume_cycles.saturating_add(1);
            }
        }
    }

    fn try_execute_online_split(&mut self) {
        let primary_job = self
            .manager
            .get_job(&self.primary_consumer.job_id)
            .expect("invariant: primary job exists");
        let candidate = {
            let mut state = self.host.lock();
            let mut eligible: Vec<(String, u64)> = Vec::new();
            for ((coll, rid), range) in &state.ranges {
                let coll_range_count = state.ranges.keys().filter(|(c, _)| c == coll).count();
                let cursor_present = primary_job.cursors.contains_key(&(coll.clone(), *rid));
                let reachable =
                    !state.is_owner_partitioned(range.owner_idx) && range.lag_cap.is_none();
                if coll_range_count < MAX_RANGES_PER_COLLECTION
                    && cursor_present
                    && reachable
                    && range.upper_key > range.lower_key + 4
                {
                    eligible.push((coll.clone(), *rid));
                }
            }
            state.rng.pick(&eligible).cloned()
        };
        let Some((coll, parent_rid)) = candidate else {
            return;
        };
        let parent_cursor_hlc = primary_job
            .cursors
            .get(&(coll.clone(), parent_rid))
            .map(|c| c.high_water_hlc)
            .expect("invariant: selected split range has cursor");

        let split_res = self.host.lock().execute_storage_split(&coll, parent_rid);
        let Some((parent_id, right_id, new_epoch)) = split_res else {
            return;
        };

        let updated_jobs = self
            .manager
            .handle_range_split(&self.host, &coll, parent_id, right_id, new_epoch)
            .expect("invariant: handle_range_split succeeds");
        assert!(
            updated_jobs >= 1,
            "reproduce with SEED={}: handle_range_split must update primary job",
            self.seed
        );
        let after_job = self
            .manager
            .get_job(&self.primary_consumer.job_id)
            .expect("invariant: primary job present after split");
        let right_cursor = after_job
            .cursors
            .get(&(coll, right_id))
            .expect("invariant: right child cursor inherited on split");
        assert_eq!(
            right_cursor.high_water_hlc, parent_cursor_hlc,
            "reproduce with SEED={}: right child cursor must inherit parent high_water_hlc",
            self.seed
        );
        self.splits_executed = self.splits_executed.saturating_add(1);
    }

    fn maybe_cancel_secondary_job(&mut self) {
        let Some(sec_id) = self.secondary_job_id.clone() else {
            return;
        };
        let before = self
            .manager
            .get_job(&sec_id)
            .expect("invariant: secondary job exists");
        let cancelled = self
            .manager
            .cancel_job(&self.host, &sec_id)
            .expect("invariant: secondary cancel succeeds");
        assert_eq!(cancelled.status, ChangefeedJobStatus::Cancelled);
        self.assert_stale_events_cannot_resurrect(&sec_id, before.resolved_hlc, before);
        assert_eq!(
            self.manager.metrics_snapshot().active_jobs,
            1,
            "reproduce with SEED={}: active_jobs must drop to 1 after cancelling secondary job",
            self.seed
        );
    }

    fn step_manager_and_poll(&mut self) {
        let jid = self.primary_consumer.job_id.clone();
        let is_paused = self
            .manager
            .get_job(&jid)
            .expect("invariant: primary job exists")
            .status
            == ChangefeedJobStatus::Paused;
        let outcome = self.manager.step_once(&self.host);
        if let ChangefeedStepOutcome::Stepped {
            scan_errors,
            sink_errors,
            ..
        } = outcome
        {
            assert_eq!(
                sink_errors, 0,
                "reproduce with SEED={}: PollBuffer sink must never fail",
                self.seed
            );
            self.scan_errors_observed = self.scan_errors_observed.saturating_add(scan_errors);
        }
        let polled = self
            .manager
            .poll_events(&jid, self.primary_consumer.last_polled_seq, POLL_LIMIT)
            .expect("invariant: primary job poll buffer tracked");
        let mut state = self.host.lock();
        self.primary_consumer
            .consume(polled, is_paused, self.seed, &mut state.digest);
    }

    fn assert_stall_bounds(&self) {
        let job = self
            .manager
            .get_job(&self.primary_consumer.job_id)
            .expect("invariant: primary job exists");
        if let Some(ref part) = self.active_partition {
            assert!(
                job.resolved_hlc <= part.watermark_cap,
                "reproduce with SEED={}: global resolved_hlc {} advanced past partitioned node {} \
                 last watermark {}",
                self.seed,
                job.resolved_hlc,
                part.victim_node,
                part.watermark_cap
            );
        }
        if let Some(ref lag) = self.active_lag {
            assert!(
                job.resolved_hlc <= lag.watermark_cap,
                "reproduce with SEED={}: global resolved_hlc {} advanced past lagging range {:?} \
                 watermark cap {}",
                self.seed,
                job.resolved_hlc,
                lag.range_key,
                lag.watermark_cap
            );
        }
    }

    fn crash_and_rehydrate_leader(&mut self) {
        let jid = self.primary_consumer.job_id.clone();
        let pre_crash_job = self
            .manager
            .get_job(&jid)
            .expect("invariant: primary job exists before crash");
        let pre_crash_resolved = pre_crash_job.resolved_hlc;

        let event_log = {
            let mut state = self.host.lock();
            let victim_node = self.active_partition.as_ref().map(|p| p.victim_node);
            let old_leader = state.leader_idx;
            let mut new_leader = (old_leader + 1) % state.nodes.len();
            if Some(new_leader) == victim_node {
                new_leader = (new_leader + 1) % state.nodes.len();
            }
            state.leader_idx = new_leader;
            // Re-apply active asymmetric partition from the new leader to the partitioned victim.
            if let Some(victim) = victim_node {
                state.network.heal_all();
                state.network.partition_link(new_leader, victim);
            }
            let max_hlc = state.max_catalog_hlc();
            if !max_hlc.is_zero() {
                let _ = state.nodes[new_leader]
                    .clock
                    .hlc_observe(changefeed_to_hlc(max_hlc));
            }
            state
                .digest
                .mix_u64(u64::try_from(new_leader).expect("fits u64") ^ 0xdead);
            state.event_log.clone()
        };

        let recovered = ClusterChangefeedManager::new();
        for event in &event_log {
            recovered.apply_catalog_event(event);
        }
        let rehydrated_job = recovered
            .get_job(&jid)
            .expect("invariant: primary job restored from catalog log");
        assert_eq!(
            rehydrated_job.status, pre_crash_job.status,
            "reproduce with SEED={}: leader rehydration altered job status",
            self.seed
        );
        assert_eq!(
            rehydrated_job.resolved_hlc, pre_crash_resolved,
            "reproduce with SEED={}: leader rehydration regressed resolved_hlc",
            self.seed
        );
        self.manager = recovered;
        self.leader_crashes_recovered = self.leader_crashes_recovered.saturating_add(1);
    }

    fn heal_all_faults_and_resume(&mut self) {
        {
            let mut state = self.host.lock();
            state.network.heal_all();
            for range in state.ranges.values_mut() {
                range.lag_cap = None;
            }
        }
        self.active_partition = None;
        self.active_lag = None;

        let jid = self.primary_consumer.job_id.clone();
        if self
            .manager
            .get_job(&jid)
            .expect("invariant: primary job exists")
            .status
            == ChangefeedJobStatus::Paused
        {
            let resumed = self
                .manager
                .resume_job(&self.host, &jid)
                .expect("invariant: final resume succeeds");
            assert_eq!(resumed.status, ChangefeedJobStatus::Running);
            self.pause_resume_cycles = self.pause_resume_cycles.saturating_add(1);
        }
    }

    fn drain_to_quiescence(&mut self) {
        let max_mutation_hlc = self
            .host
            .lock()
            .oracle_mutations
            .iter()
            .map(|m| m.hlc)
            .max()
            .unwrap_or(ChangefeedHlc::ZERO);

        for _ in 0..MAX_SETTLE_TICKS {
            self.host.lock().clock.advance_by(TICK_STEP_MS);
            self.step_manager_and_poll();
            if self.primary_consumer.last_emitted_resolved_hlc > max_mutation_hlc {
                // One extra tick to confirm stability with zero backdated events.
                self.host.lock().clock.advance_by(TICK_STEP_MS);
                self.step_manager_and_poll();
                break;
            }
        }

        assert!(
            self.primary_consumer.last_emitted_resolved_hlc > max_mutation_hlc,
            "reproduce with SEED={}: changefeed failed to drain resolved_hlc ({}) past max \
             committed mutation hlc ({max_mutation_hlc})",
            self.seed,
            self.primary_consumer.last_emitted_resolved_hlc
        );
    }

    fn verify_zero_loss_completeness_oracle(&self) {
        // Oracle 3: Zero-Loss Completeness Oracle.
        let final_resolved = self.primary_consumer.last_emitted_resolved_hlc;
        let start_hlc = self.primary_consumer.start_hlc;
        let state = self.host.lock();
        let mut checked = 0u64;
        for mutation in &state.oracle_mutations {
            if !self
                .primary_consumer
                .watched_collections
                .contains(&mutation.collection)
            {
                continue;
            }
            if mutation.hlc > start_hlc && mutation.hlc <= final_resolved {
                let expected = mutation.delivery_tuple();
                assert!(
                    self.primary_consumer
                        .delivered_mutations
                        .contains(&expected),
                    "reproduce with SEED={}: Zero-Loss Completeness violated — missing committed \
                     mutation on {}/{} at hlc={} eid={} kind={} key={} val={}",
                    self.seed,
                    mutation.collection,
                    mutation.range_id,
                    mutation.hlc,
                    mutation.entity_id,
                    mutation.kind,
                    mutation.key,
                    mutation.value
                );
                checked = checked.saturating_add(1);
            }
        }
        assert!(
            checked > 0,
            "reproduce with SEED={}: expected non-zero oracle mutations verified",
            self.seed
        );
    }

    fn verify_cancel_and_terminal_non_resurrection_oracle(&mut self) {
        // Oracle 4: Terminal Non-Resurrection Oracle.
        let jid = self.primary_consumer.job_id.clone();
        let before = self
            .manager
            .get_job(&jid)
            .expect("invariant: primary job exists before cancel");
        let resolved_before_cancel = before.resolved_hlc;
        let cancelled = self
            .manager
            .cancel_job(&self.host, &jid)
            .expect("invariant: cancel primary job succeeds");
        assert_eq!(cancelled.status, ChangefeedJobStatus::Cancelled);
        assert_eq!(
            self.manager.resume_job(&self.host, &jid),
            Err(ChangefeedControlError::AlreadyTerminal {
                job_id: jid.clone(),
                status: ChangefeedJobStatus::Cancelled,
            })
        );
        assert_eq!(
            self.manager.pause_job(&self.host, &jid),
            Err(ChangefeedControlError::AlreadyTerminal {
                job_id: jid.clone(),
                status: ChangefeedJobStatus::Cancelled,
            })
        );
        self.assert_stale_events_cannot_resurrect(&jid, resolved_before_cancel, before);
        assert_eq!(
            self.manager.metrics_snapshot().active_jobs,
            0,
            "reproduce with SEED={}: active_jobs must be 0 after cancelling all jobs",
            self.seed
        );
        assert_eq!(
            self.manager.step_once(&self.host),
            ChangefeedStepOutcome::Idle,
            "reproduce with SEED={}: step_once must be Idle when all jobs are cancelled",
            self.seed
        );
    }

    fn assert_stale_events_cannot_resurrect(
        &self,
        job_id: &str,
        expected_resolved: ChangefeedHlc,
        stale_running_job: ChangefeedJob,
    ) {
        let future_ms = self.host.now_ms().saturating_add(50_000);
        self.manager
            .apply_catalog_event(&ChangefeedCatalogEvent::UpdateStatus {
                job_id: job_id.to_owned(),
                status: ChangefeedJobStatus::Running,
                updated_at_ms: future_ms,
                error: None,
            });
        self.manager
            .apply_catalog_event(&ChangefeedCatalogEvent::UpsertJob {
                job: stale_running_job,
            });
        self.manager
            .apply_catalog_event(&ChangefeedCatalogEvent::AdvanceResolvedHlc {
                job_id: job_id.to_owned(),
                resolved_hlc: ChangefeedHlc::from_parts(future_ms, 99),
                updated_at_ms: future_ms,
            });
        let after = self
            .manager
            .get_job(job_id)
            .expect("invariant: cancelled job remains inspectable");
        assert_eq!(
            after.status,
            ChangefeedJobStatus::Cancelled,
            "reproduce with SEED={}: stale catalog event resurrected cancelled job {job_id}",
            self.seed
        );
        assert_eq!(
            after.resolved_hlc, expected_resolved,
            "reproduce with SEED={}: stale catalog event mutated resolved_hlc of cancelled job \
             {job_id}",
            self.seed
        );
    }

    fn finish(self) -> SimChangefeedReport {
        let state = self.host.lock();
        let mutations_committed = u64::try_from(state.oracle_mutations.len())
            .expect("invariant: mutation count fits u64");
        let mut digest = state.digest;
        digest.mix_u64(mutations_committed);
        digest.mix_u64(self.primary_consumer.data_events_delivered);
        digest.mix_u64(self.primary_consumer.resolved_events_delivered);
        digest.mix_u64(self.splits_executed);
        digest.mix_u64(self.leader_crashes_recovered);
        digest.mix_u64(self.pause_resume_cycles);

        SimChangefeedReport {
            seed: self.seed,
            node_count: state.nodes.len(),
            collection_count: self.cfg.collections.len(),
            initial_range_count: self.initial_range_count,
            final_range_count: state.ranges.len(),
            mutations_committed,
            data_events_delivered: self.primary_consumer.data_events_delivered,
            resolved_events_delivered: self.primary_consumer.resolved_events_delivered,
            partitions_injected: self.partitions_injected,
            splits_executed: self.splits_executed,
            leader_crashes_recovered: self.leader_crashes_recovered,
            pause_resume_cycles: self.pause_resume_cycles,
            scan_errors_observed: self.scan_errors_observed,
            wire_codec_checks: state.wire_codec_checks,
            final_resolved_hlc: self.primary_consumer.last_emitted_resolved_hlc,
            digest: digest.finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changefeed_100_seeds_partitions_splits_and_crash_recovery() {
        let mut total_mutations = 0u64;
        let mut total_data_events = 0u64;
        let mut total_resolved = 0u64;
        let mut total_partitions = 0u64;
        let mut total_splits = 0u64;
        let mut total_crashes = 0u64;
        let mut total_scan_errors = 0u64;
        let mut total_wire_checks = 0u64;

        for seed in 1..=100 {
            let report = run_changefeed_seed(seed);
            assert!(
                report.mutations_committed > 0,
                "reproduce with SEED={seed}: expected committed mutations"
            );
            assert!(
                report.data_events_delivered >= report.mutations_committed,
                "reproduce with SEED={seed}: delivered {} < committed {}",
                report.data_events_delivered,
                report.mutations_committed
            );
            assert!(
                report.resolved_events_delivered > 0,
                "reproduce with SEED={seed}: expected at least one resolved watermark"
            );
            assert!(
                report.partitions_injected > 0,
                "reproduce with SEED={seed}: expected asymmetric partition injection"
            );
            assert!(
                report.splits_executed > 0,
                "reproduce with SEED={seed}: expected mid-stream range split"
            );
            assert!(
                report.leader_crashes_recovered > 0,
                "reproduce with SEED={seed}: expected leader crash and rehydration"
            );
            total_mutations += report.mutations_committed;
            total_data_events += report.data_events_delivered;
            total_resolved += report.resolved_events_delivered;
            total_partitions += report.partitions_injected;
            total_splits += report.splits_executed;
            total_crashes += report.leader_crashes_recovered;
            total_scan_errors += report.scan_errors_observed;
            total_wire_checks += report.wire_codec_checks;
        }

        assert!(total_mutations >= 1_000);
        assert!(total_data_events >= total_mutations);
        assert!(total_resolved >= 100);
        assert!(total_partitions >= 100);
        assert!(total_splits >= 100);
        assert!(total_crashes >= 100);
        assert!(total_scan_errors > 0);
        assert!(total_wire_checks > 0);
    }

    #[test]
    fn changefeed_50_seeds_pause_resume_cancel_and_multi_collection() {
        let mut total_pause_resumes = 0u64;
        let mut total_splits = 0u64;
        let mut total_crashes = 0u64;
        let mut total_data_events = 0u64;
        let mut total_resolved = 0u64;

        for seed in 101..=150 {
            let report = run_changefeed_seed(seed);
            assert!(
                report.collection_count >= 2,
                "reproduce with SEED={seed}: expected multi-collection changefeed"
            );
            assert!(
                report.pause_resume_cycles >= 1,
                "reproduce with SEED={seed}: expected at least one pause/resume cycle"
            );
            assert!(
                report.data_events_delivered >= report.mutations_committed,
                "reproduce with SEED={seed}: delivered {} < committed {}",
                report.data_events_delivered,
                report.mutations_committed
            );
            assert!(report.resolved_events_delivered > 0);
            total_pause_resumes += report.pause_resume_cycles;
            total_splits += report.splits_executed;
            total_crashes += report.leader_crashes_recovered;
            total_data_events += report.data_events_delivered;
            total_resolved += report.resolved_events_delivered;
        }

        assert!(total_pause_resumes >= 50);
        assert!(total_splits >= 40);
        assert!(total_crashes >= 50);
        assert!(total_data_events > 0);
        assert!(total_resolved >= 50);
    }

    #[test]
    fn changefeed_single_seed_determinism_check() {
        for seed in [1u64, 42, 77, 101, 137] {
            assert_eq!(
                run_changefeed_seed(seed),
                run_changefeed_seed(seed),
                "reproduce with SEED={seed}: changefeed DST must be bit-for-bit deterministic"
            );
        }
    }
}
