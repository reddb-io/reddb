use std::cmp::Ordering;
use std::collections::BinaryHeap;

pub const TS_BLOCK_ROWS: usize = 256;

const AUTO_DISABLE_MIN_CLOSED_BLOCKS: usize = 8;

const AUTO_DISABLE_STREAK_THRESHOLD: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedBlockSummary {
    pub min_ts: i64,
    pub max_ts: i64,
    pub prefix_max_ts: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TieBreakOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsTopKEntry<V> {
    pub ts: i64,
    pub tie_key: u64,
    pub value: V,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TsBlockTopKStats {
    pub closed_blocks_total: usize,
    pub closed_blocks_built: usize,
    pub closed_blocks_reused: usize,
    pub blocks_skipped: usize,
    pub prefix_early_stops: usize,
    pub rows_inspected: usize,
    pub tail_rows_inspected: usize,
    pub overlay_rows_inspected: usize,
    pub auto_disabled: bool,
}

struct MinHeapItem<V> {
    entry: TsTopKEntry<V>,
    tie_order: TieBreakOrder,
}

impl<V> MinHeapItem<V> {
    #[inline]
    fn ranks_better(
        lhs_ts: i64,
        lhs_tie: u64,
        rhs_ts: i64,
        rhs_tie: u64,
        tie_order: TieBreakOrder,
    ) -> bool {
        match lhs_ts.cmp(&rhs_ts) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => match tie_order {
                TieBreakOrder::Asc => lhs_tie < rhs_tie,
                TieBreakOrder::Desc => lhs_tie > rhs_tie,
            },
        }
    }
}

impl<V> PartialEq for MinHeapItem<V> {
    fn eq(&self, other: &Self) -> bool {
        self.entry.ts == other.entry.ts && self.entry.tie_key == other.entry.tie_key
    }
}

impl<V> Eq for MinHeapItem<V> {}

impl<V> PartialOrd for MinHeapItem<V> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<V> Ord for MinHeapItem<V> {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.entry.ts == other.entry.ts && self.entry.tie_key == other.entry.tie_key {
            Ordering::Equal
        } else if Self::ranks_better(
            self.entry.ts,
            self.entry.tie_key,
            other.entry.ts,
            other.entry.tie_key,
            self.tie_order,
        ) {
            Ordering::Less
        } else {
            Ordering::Greater
        }
    }
}

#[inline]
fn push_bounded<V>(
    heap: &mut BinaryHeap<MinHeapItem<V>>,
    k: usize,
    tie_order: TieBreakOrder,
    entry: TsTopKEntry<V>,
) {
    if heap.len() < k {
        heap.push(MinHeapItem { entry, tie_order });
        return;
    }
    if let Some(mut worst) = heap.peek_mut() {
        if MinHeapItem::<V>::ranks_better(
            entry.ts,
            entry.tie_key,
            worst.entry.ts,
            worst.entry.tie_key,
            tie_order,
        ) {
            *worst = MinHeapItem { entry, tie_order };
        }
    }
}

#[derive(Debug, Default)]
pub struct LazyTsBlockSummary {
    generation: Option<u64>,
    closed_blocks: Vec<ClosedBlockSummary>,
    consecutive_no_prune_queries: u32,
    auto_disabled: bool,
}

impl LazyTsBlockSummary {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn invalidate(&mut self) {
        self.generation = None;
        self.closed_blocks.clear();
        self.consecutive_no_prune_queries = 0;
        self.auto_disabled = false;
    }

    #[inline]
    pub fn closed_block_count(&self) -> usize {
        self.closed_blocks.len()
    }

    #[inline]
    pub fn memory_bytes(&self) -> usize {
        self.closed_blocks.len() * std::mem::size_of::<ClosedBlockSummary>()
    }

    #[inline]
    pub fn is_auto_disabled(&self) -> bool {
        self.auto_disabled
    }

    #[inline]
    pub fn closed_blocks(&self) -> &[ClosedBlockSummary] {
        &self.closed_blocks
    }

    pub fn sync_closed_blocks<F>(
        &mut self,
        generation: u64,
        total_rows: usize,
        mut ts_at: F,
    ) -> (usize, usize)
    where
        F: FnMut(usize) -> Option<i64>,
    {
        let target_closed = total_rows / TS_BLOCK_ROWS;
        if self.generation != Some(generation) || target_closed < self.closed_blocks.len() {
            self.closed_blocks.clear();
            self.generation = Some(generation);
            self.consecutive_no_prune_queries = 0;
            self.auto_disabled = false;
        }
        if self.auto_disabled {
            return (0, 0);
        }
        let reused = self.closed_blocks.len();
        if reused >= target_closed {
            return (0, reused);
        }
        self.closed_blocks.reserve(target_closed - reused);
        let mut running_prefix_max = self
            .closed_blocks
            .last()
            .map_or(i64::MIN, |prev| prev.max_ts.max(prev.prefix_max_ts));
        for block_idx in reused..target_closed {
            let start = block_idx * TS_BLOCK_ROWS;
            let end = start + TS_BLOCK_ROWS;
            let mut min_ts = i64::MAX;
            let mut max_ts = i64::MIN;
            for row_idx in start..end {
                if let Some(ts) = ts_at(row_idx) {
                    if ts < min_ts {
                        min_ts = ts;
                    }
                    if ts > max_ts {
                        max_ts = ts;
                    }
                }
            }
            self.closed_blocks.push(ClosedBlockSummary {
                min_ts,
                max_ts,
                prefix_max_ts: running_prefix_max,
            });
            if max_ts > running_prefix_max {
                running_prefix_max = max_ts;
            }
        }
        (target_closed - reused, reused)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn top_k_latest_desc<V, FTs, FRow, FOverlay>(
        &mut self,
        generation: u64,
        total_rows: usize,
        overlay_count: usize,
        k: usize,
        tie_order: TieBreakOrder,
        mut ts_at: FTs,
        mut eval_row: FRow,
        mut eval_overlay: FOverlay,
    ) -> (Vec<TsTopKEntry<V>>, TsBlockTopKStats)
    where
        FTs: FnMut(usize) -> Option<i64>,
        FRow: FnMut(usize) -> Option<TsTopKEntry<V>>,
        FOverlay: FnMut(usize) -> Option<TsTopKEntry<V>>,
    {
        let mut stats = TsBlockTopKStats::default();
        if k == 0 {
            return (Vec::new(), stats);
        }

        let mut heap: BinaryHeap<MinHeapItem<V>> = BinaryHeap::with_capacity(k);

        for ov_idx in 0..overlay_count {
            stats.overlay_rows_inspected += 1;
            if let Some(entry) = eval_overlay(ov_idx) {
                push_bounded(&mut heap, k, tie_order, entry);
            }
        }

        let closed_count = total_rows / TS_BLOCK_ROWS;
        let closed_rows = closed_count * TS_BLOCK_ROWS;
        for row_idx in (closed_rows..total_rows).rev() {
            stats.tail_rows_inspected += 1;
            stats.rows_inspected += 1;
            if let Some(entry) = eval_row(row_idx) {
                push_bounded(&mut heap, k, tie_order, entry);
            }
        }

        let (built, reused) = self.sync_closed_blocks(generation, total_rows, &mut ts_at);
        stats.closed_blocks_total = closed_count;
        stats.closed_blocks_built = built;
        stats.closed_blocks_reused = reused;

        if self.auto_disabled {
            stats.auto_disabled = true;
            for row_idx in (0..closed_rows).rev() {
                stats.rows_inspected += 1;
                if let Some(entry) = eval_row(row_idx) {
                    push_bounded(&mut heap, k, tie_order, entry);
                }
            }
        } else {
            for block_idx in (0..closed_count).rev() {
                let summary = self.closed_blocks[block_idx];
                if heap.len() == k {
                    let kth_ts = heap.peek().expect("non-empty heap").entry.ts;
                    if summary.max_ts < kth_ts {
                        stats.blocks_skipped += 1;
                        if summary.prefix_max_ts < kth_ts {
                            stats.blocks_skipped += block_idx;
                            stats.prefix_early_stops += 1;
                            break;
                        }
                        continue;
                    }
                }

                let start = block_idx * TS_BLOCK_ROWS;
                let end = start + TS_BLOCK_ROWS;
                for row_idx in (start..end).rev() {
                    stats.rows_inspected += 1;
                    if let Some(entry) = eval_row(row_idx) {
                        push_bounded(&mut heap, k, tie_order, entry);
                    }
                }

                if heap.len() == k {
                    let kth_ts = heap.peek().expect("non-empty heap").entry.ts;
                    if summary.prefix_max_ts < kth_ts {
                        stats.blocks_skipped += block_idx;
                        stats.prefix_early_stops += 1;
                        break;
                    }
                }
            }

            if closed_count >= AUTO_DISABLE_MIN_CLOSED_BLOCKS && heap.len() == k {
                if stats.blocks_skipped.saturating_mul(4) < closed_count {
                    self.consecutive_no_prune_queries =
                        self.consecutive_no_prune_queries.saturating_add(1);
                    if self.consecutive_no_prune_queries >= AUTO_DISABLE_STREAK_THRESHOLD {
                        self.auto_disabled = true;
                        self.closed_blocks.clear();
                        stats.auto_disabled = true;
                    }
                } else {
                    self.consecutive_no_prune_queries = 0;
                }
            }
        }

        let mut results: Vec<TsTopKEntry<V>> = heap.into_iter().map(|item| item.entry).collect();
        results.sort_by(|a, b| {
            if a.ts == b.ts && a.tie_key == b.tie_key {
                Ordering::Equal
            } else if MinHeapItem::<V>::ranks_better(a.ts, a.tie_key, b.ts, b.tie_key, tie_order) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        });
        (results, stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct SampleRow {
        ts: i64,
        device: u32,
        metric: i64,
        row_id: u64,
    }

    fn oracle_top_k(
        base: &[SampleRow],
        overlay: &[SampleRow],
        shadowed_ids: &std::collections::HashSet<u64>,
        device: u32,
        k: usize,
        tie_order: TieBreakOrder,
    ) -> Vec<(i64, i64, u64)> {
        let mut all: Vec<(i64, i64, u64)> = base
            .iter()
            .filter(|r| !shadowed_ids.contains(&r.row_id) && r.device == device)
            .chain(overlay.iter().filter(|r| r.device == device))
            .map(|r| (r.ts, r.metric, r.row_id))
            .collect();
        all.sort_by(|a, b| {
            b.0.cmp(&a.0).then_with(|| match tie_order {
                TieBreakOrder::Asc => a.2.cmp(&b.2),
                TieBreakOrder::Desc => b.2.cmp(&a.2),
            })
        });
        all.truncate(k);
        all
    }

    fn run_summary_top_k(
        summary: &mut LazyTsBlockSummary,
        gen: u64,
        base: &[SampleRow],
        overlay: &[SampleRow],
        shadowed_ids: &std::collections::HashSet<u64>,
        device: u32,
        k: usize,
        tie_order: TieBreakOrder,
    ) -> (Vec<(i64, i64, u64)>, TsBlockTopKStats) {
        let (entries, stats) = summary.top_k_latest_desc(
            gen,
            base.len(),
            overlay.len(),
            k,
            tie_order,
            |idx| Some(base[idx].ts),
            |idx| {
                let r = base[idx];
                if shadowed_ids.contains(&r.row_id) || r.device != device {
                    return None;
                }
                Some(TsTopKEntry {
                    ts: r.ts,
                    tie_key: r.row_id,
                    value: r.metric,
                })
            },
            |ov_idx| {
                let r = overlay[ov_idx];
                if r.device != device {
                    return None;
                }
                Some(TsTopKEntry {
                    ts: r.ts,
                    tie_key: r.row_id,
                    value: r.metric,
                })
            },
        );
        let out = entries
            .into_iter()
            .map(|e| (e.ts, e.value, e.tie_key))
            .collect();
        (out, stats)
    }

    fn build_dataset(total_rows: usize, disorder_mode: u8) -> Vec<SampleRow> {
        let mut rows = Vec::with_capacity(total_rows);
        for i in 0..total_rows {
            rows.push(SampleRow {
                ts: (i as i64) * 1_000 + 10_000,
                device: (i % 16) as u32,
                metric: ((i * 37) % 10_000) as i64,
                row_id: i as u64,
            });
        }
        match disorder_mode {
            0 => {}
            1 => {
                let mut state = 0x9E37_79B9_7F4A_7C15u64;
                for i in 20..total_rows {
                    if i % 20 == 0 {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1);
                        let back = 1 + (state as usize % i.min(2_000));
                        rows.swap(i, i - back);
                    }
                }
            }
            2 => {
                let mut state = 0xD1B5_4A32_D192_ED03u64;
                for i in (1..total_rows).rev() {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let j = (state as usize) % (i + 1);
                    rows.swap(i, j);
                }
            }
            _ => unreachable!(),
        }
        rows
    }

    #[test]
    fn b79a_chronological_100500_rows_prunes_to_under_500_rows_and_matches_oracle() {
        let rows = build_dataset(100_500, 0);
        let empty = std::collections::HashSet::new();
        let mut summary = LazyTsBlockSummary::new();

        for dev in 0..16u32 {
            let expected = oracle_top_k(&rows, &[], &empty, dev, 10, TieBreakOrder::Desc);
            let (got, stats) = run_summary_top_k(
                &mut summary,
                1,
                &rows,
                &[],
                &empty,
                dev,
                10,
                TieBreakOrder::Desc,
            );
            assert_eq!(got, expected, "device {dev} mismatch");
            assert_eq!(got.len(), 10);
            assert!(
                stats.rows_inspected <= 500,
                "chronological 100.5k rows should inspect <= 500 rows, got {}",
                stats.rows_inspected
            );
            assert!(stats.prefix_early_stops == 1);
            assert!(!stats.auto_disabled);
            if dev == 0 {
                assert_eq!(stats.closed_blocks_built, 100_500 / TS_BLOCK_ROWS);
                assert_eq!(stats.closed_blocks_reused, 0);
            } else {
                assert_eq!(stats.closed_blocks_built, 0);
                assert_eq!(stats.closed_blocks_reused, 100_500 / TS_BLOCK_ROWS);
            }
        }
        assert!(
            summary.memory_bytes() <= 10_000,
            "bytes={}",
            summary.memory_bytes()
        );
    }

    #[test]
    fn b79a_late_5pct_disorder_matches_all_16_devices_and_incremental_appends() {
        let mut rows = build_dataset(100_500, 1);
        let empty = std::collections::HashSet::new();
        let mut summary = LazyTsBlockSummary::new();

        for dev in 0..16u32 {
            let expected = oracle_top_k(&rows, &[], &empty, dev, 10, TieBreakOrder::Desc);
            let (got, stats) = run_summary_top_k(
                &mut summary,
                1,
                &rows,
                &[],
                &empty,
                dev,
                10,
                TieBreakOrder::Desc,
            );
            assert_eq!(got, expected, "late-5% device {dev} mismatch");
            assert!(!stats.auto_disabled);
            assert!(
                stats.rows_inspected < 10_000,
                "late-5% should still prune >90% of rows, inspected={}",
                stats.rows_inspected
            );
        }

        let before_blocks = summary.closed_block_count();
        for j in 0..269usize {
            let ts = if j % 10 == 0 {
                50_000_000
            } else {
                200_000_000 + (j as i64) * 1_000
            };
            rows.push(SampleRow {
                ts,
                device: (j % 16) as u32,
                metric: 77_000 + j as i64,
                row_id: (100_500 + j) as u64,
            });
        }
        let expected = oracle_top_k(&rows, &[], &empty, 3, 10, TieBreakOrder::Desc);
        let (got, stats) = run_summary_top_k(
            &mut summary,
            1,
            &rows,
            &[],
            &empty,
            3,
            10,
            TieBreakOrder::Desc,
        );
        assert_eq!(got, expected);
        assert_eq!(stats.closed_blocks_reused, before_blocks);
        assert_eq!(
            stats.closed_blocks_built,
            (rows.len() / TS_BLOCK_ROWS) - before_blocks
        );
    }

    #[test]
    fn b79a_uniform_shuffle_auto_disables_and_preserves_exact_parity() {
        let rows = build_dataset(20_000, 2);
        let empty = std::collections::HashSet::new();
        let mut summary = LazyTsBlockSummary::new();

        for round in 0..4u32 {
            let dev = round % 16;
            let expected = oracle_top_k(&rows, &[], &empty, dev, 10, TieBreakOrder::Desc);
            let (got, stats) = run_summary_top_k(
                &mut summary,
                1,
                &rows,
                &[],
                &empty,
                dev,
                10,
                TieBreakOrder::Desc,
            );
            assert_eq!(got, expected, "shuffle round {round} mismatch");
            if round >= 2 {
                assert!(
                    stats.auto_disabled,
                    "shuffle must auto-disable by round {round}"
                );
                assert_eq!(summary.memory_bytes(), 0);
            }
        }
        assert!(summary.is_auto_disabled());

        let ordered = build_dataset(10_000, 0);
        let expected = oracle_top_k(&ordered, &[], &empty, 5, 10, TieBreakOrder::Desc);
        let (got, stats) = run_summary_top_k(
            &mut summary,
            2,
            &ordered,
            &[],
            &empty,
            5,
            10,
            TieBreakOrder::Desc,
        );
        assert_eq!(got, expected);
        assert!(!summary.is_auto_disabled());
        assert!(!stats.auto_disabled);
        assert!(stats.blocks_skipped > 30);
    }

    #[test]
    fn b79a_ties_sparse_windows_overlay_and_generation_invalidation() {
        let mut rows = Vec::new();
        for i in 0..(TS_BLOCK_ROWS * 4 + 17) {
            rows.push(SampleRow {
                ts: 1_000_000,
                device: 0,
                metric: (i as i64) * 10,
                row_id: i as u64,
            });
        }
        let empty = std::collections::HashSet::new();
        let mut summary = LazyTsBlockSummary::new();
        for tie_order in [TieBreakOrder::Asc, TieBreakOrder::Desc] {
            summary.invalidate();
            let expected = oracle_top_k(&rows, &[], &empty, 0, 10, tie_order);
            let (got, _) = run_summary_top_k(&mut summary, 1, &rows, &[], &empty, 0, 10, tie_order);
            assert_eq!(got, expected, "exact tie order {tie_order:?} mismatch");
        }

        let sparse_expected = oracle_top_k(&rows, &[], &empty, 99, 10, TieBreakOrder::Desc);
        assert!(sparse_expected.is_empty());
        let (sparse_got, _) = run_summary_top_k(
            &mut summary,
            1,
            &rows,
            &[],
            &empty,
            99,
            10,
            TieBreakOrder::Desc,
        );
        assert!(sparse_got.is_empty());

        let mut base = build_dataset(2_000, 0);
        let mut shadowed = std::collections::HashSet::new();
        for r in base.iter().rev().filter(|r| r.device == 0).take(5) {
            shadowed.insert(r.row_id);
        }
        let overlay = vec![
            SampleRow {
                ts: 999_999_999,
                device: 0,
                metric: 4242,
                row_id: 90_001,
            },
            SampleRow {
                ts: 999_999_500,
                device: 0,
                metric: 4243,
                row_id: 90_002,
            },
        ];
        summary.invalidate();
        let expected_ov = oracle_top_k(&base, &overlay, &shadowed, 0, 10, TieBreakOrder::Desc);
        let (got_ov, stats_ov) = run_summary_top_k(
            &mut summary,
            10,
            &base,
            &overlay,
            &shadowed,
            0,
            10,
            TieBreakOrder::Desc,
        );
        assert_eq!(got_ov, expected_ov);
        assert_eq!(stats_ov.overlay_rows_inspected, 2);

        base[1] = SampleRow {
            ts: 2_000_000_000,
            device: 0,
            metric: 88_888,
            row_id: base[1].row_id,
        };
        let expected_mut = oracle_top_k(&base, &overlay, &shadowed, 0, 10, TieBreakOrder::Desc);
        let (got_mut, _) = run_summary_top_k(
            &mut summary,
            11,
            &base,
            &overlay,
            &shadowed,
            0,
            10,
            TieBreakOrder::Desc,
        );
        assert_eq!(got_mut, expected_mut);
        assert_eq!(got_mut[0].0, 2_000_000_000);
        assert_eq!(got_mut[0].1, 88_888);
    }
}
