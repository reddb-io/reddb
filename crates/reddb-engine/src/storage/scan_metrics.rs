//! Storage work on the calling thread of a synchronous EXPLAIN ANALYZE.
use std::cell::Cell;

#[derive(Default, Clone, Copy)]
pub struct ScanMetrics {
    /// Calls to a native pager read entry point, including repeated page IDs.
    pub logical_page_reads: u64,
    pub page_cache_hits: u64,
    /// Page I/O requested on cache misses, including retried reads. OS cache hits still count.
    pub file_page_reads: u64,
    /// Packed value selectors skipped from their stored time bounds.
    pub sealed_rows_pruned: u64,
    /// Expansions of packed block codec streams on this thread.
    pub sealed_block_decompressions: u64,
    /// Encoded primary rows visited by the SQL projection builder.
    pub projection_rows_scanned: u64,
    /// Primary rows decoded to verify a sealed SQL projection.
    pub projection_rows_checked: u64,
    /// Totals for observed, ungrouped count scans on this statement thread.
    pub count_scan: Option<CountScan>,
    pub document_scan: Option<DocumentScan>,
}

#[derive(Default, Clone, Copy)]
pub struct DocumentScan {
    pub borrowed: bool,
    pub scanned: u64,
    pub materialized: u64,
    pub fully_decoded: Option<u64>,
    pub rejected_before_materialization: u64,
}

#[derive(Default, Clone, Copy)]
pub struct CountScan {
    pub resident: u64,
    pub decoded: u64,
    pub matched: u64,
}

thread_local! {
    static CURRENT: Cell<Option<ScanMetrics>> = const { Cell::new(None) };
}

pub fn active() -> bool {
    CURRENT.with(|state| state.get().is_some())
}

pub fn capture<T>(execute: impl FnOnce() -> T) -> (T, ScanMetrics) {
    struct Restore(Option<ScanMetrics>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT.with(|state| state.set(self.0));
        }
    }

    let _restore = Restore(CURRENT.with(|state| state.replace(Some(ScanMetrics::default()))));
    let value = execute();
    let metrics = CURRENT.with(|state| state.get().expect("capture owns the measurement scope"));
    (value, metrics)
}

#[inline]
pub(crate) fn record(update: impl FnOnce(&mut ScanMetrics)) {
    CURRENT.with(|state| {
        if let Some(mut metrics) = state.get() {
            update(&mut metrics);
            state.set(Some(metrics));
        }
    });
}

pub fn record_projection_scan(rows: u64) {
    record(|metrics| metrics.projection_rows_scanned += rows);
}

pub fn record_projection_rows(rows: u64) {
    record(|metrics| metrics.projection_rows_checked += rows);
}

pub fn record_count(scan: CountScan) {
    record(|metrics| {
        let total = metrics.count_scan.get_or_insert_with(CountScan::default);
        total.resident += scan.resident;
        total.decoded += scan.decoded;
        total.matched += scan.matched;
    });
}

pub fn record_document_scan(scan: DocumentScan) {
    record(|metrics| {
        let Some(total) = metrics.document_scan.as_mut() else {
            metrics.document_scan = Some(scan);
            return;
        };
        total.borrowed |= scan.borrowed;
        total.scanned += scan.scanned;
        total.materialized += scan.materialized;
        total.fully_decoded = total
            .fully_decoded
            .zip(scan.fully_decoded)
            .map(|(a, b)| a + b);
        total.rejected_before_materialization += scan.rejected_before_materialization;
    });
}
