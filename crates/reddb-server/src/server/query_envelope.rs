#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryEnvelopeMetadata {
    pub range_trace: Option<crate::cluster::range_trace::QueryRangeTrace>,
    pub freshness: Option<crate::cluster::scatter_partial::PartialReadReport>,
}

impl QueryEnvelopeMetadata {
    pub fn is_empty(&self) -> bool {
        self.range_trace.is_none() && self.freshness.is_none()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryRequestOptions {
    pub operation_id: Option<String>,
    pub operation_created_at_ms: Option<u64>,
    pub allow_partial_regions: bool,
    pub range_trace: bool,
    pub min_bookmark: Option<String>,
    pub bookmark_wait_timeout_ms: Option<u64>,
    pub causal_fallback: Option<String>,
}

thread_local! {
    static CURRENT_QUERY_REQUEST_OPTIONS: std::cell::RefCell<Option<QueryRequestOptions>> =
        const { std::cell::RefCell::new(None) };
    static CURRENT_QUERY_ENVELOPE_METADATA: std::cell::RefCell<Option<QueryEnvelopeMetadata>> =
        const { std::cell::RefCell::new(None) };
}

pub fn current_query_request_options() -> Option<QueryRequestOptions> {
    CURRENT_QUERY_REQUEST_OPTIONS.with(|cell| cell.borrow().clone())
}

pub fn record_query_range_trace(trace: crate::cluster::range_trace::QueryRangeTrace) {
    CURRENT_QUERY_ENVELOPE_METADATA.with(|cell| {
        if let Some(metadata) = cell.borrow_mut().as_mut() {
            match &mut metadata.range_trace {
                Some(existing) => existing.merge(&trace),
                None => metadata.range_trace = Some(trace),
            }
        }
    });
}

pub fn record_query_freshness(freshness: crate::cluster::scatter_partial::PartialReadReport) {
    CURRENT_QUERY_ENVELOPE_METADATA.with(|cell| {
        if let Some(metadata) = cell.borrow_mut().as_mut() {
            metadata.freshness = Some(freshness);
        }
    });
}

pub struct QueryExecutionMetadataScope {
    previous_options: Option<QueryRequestOptions>,
    previous_metadata: Option<QueryEnvelopeMetadata>,
    finished: bool,
}

impl QueryExecutionMetadataScope {
    pub fn enter(options: QueryRequestOptions) -> Self {
        let previous_options =
            CURRENT_QUERY_REQUEST_OPTIONS.with(|cell| cell.borrow_mut().replace(options));
        let previous_metadata = CURRENT_QUERY_ENVELOPE_METADATA
            .with(|cell| cell.borrow_mut().replace(QueryEnvelopeMetadata::default()));
        Self {
            previous_options,
            previous_metadata,
            finished: false,
        }
    }
    pub fn finish(mut self) -> QueryEnvelopeMetadata {
        self.finished = true;
        CURRENT_QUERY_REQUEST_OPTIONS
            .with(|cell| *cell.borrow_mut() = self.previous_options.take());
        let collected = CURRENT_QUERY_ENVELOPE_METADATA
            .with(|cell| std::mem::replace(&mut *cell.borrow_mut(), self.previous_metadata.take()));
        collected.unwrap_or_default()
    }
}

impl Drop for QueryExecutionMetadataScope {
    fn drop(&mut self) {
        if !self.finished {
            CURRENT_QUERY_REQUEST_OPTIONS
                .with(|cell| *cell.borrow_mut() = self.previous_options.take());
            CURRENT_QUERY_ENVELOPE_METADATA
                .with(|cell| *cell.borrow_mut() = self.previous_metadata.take());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::range_trace::{QueryRangeTrace, RangeTouch, RangeTouchKind};
    use crate::cluster::scatter_partial::{build_scatter_report, RegionFreshnessStatus};
    use std::collections::BTreeMap;
    fn sample_touch(range_id: u64, owner: &str) -> RangeTouch {
        RangeTouch {
            collection: "orders".into(),
            logical_partition_id: Some("eu:0".into()),
            range_id,
            owner_id: owner.to_string(),
            ownership_epoch: 3,
            kind: RangeTouchKind::PrunedScan,
        }
    }
    #[test]
    fn scope_propagates_options_merges_traces_and_restores_nested_and_unwind_state() {
        assert!(current_query_request_options().is_none());
        let mut stray = QueryRangeTrace::new();
        stray.record(sample_touch(99, "eu-9"));
        record_query_range_trace(stray);
        let outer_opts = QueryRequestOptions {
            operation_id: Some("op-outer".into()),
            operation_created_at_ms: Some(1_700_000_000_000),
            allow_partial_regions: true,
            range_trace: true,
            min_bookmark: Some("rbm2:outer".into()),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("wait_then_forward".into()),
        };
        let outer_scope = QueryExecutionMetadataScope::enter(outer_opts.clone());
        assert_eq!(current_query_request_options(), Some(outer_opts.clone()));
        let mut trace_a = QueryRangeTrace::new();
        trace_a.record(sample_touch(10, "eu-1"));
        record_query_range_trace(trace_a);
        let inner_opts = QueryRequestOptions {
            operation_id: Some("op-inner".into()),
            ..QueryRequestOptions::default()
        };
        let inner_scope = QueryExecutionMetadataScope::enter(inner_opts.clone());
        assert_eq!(current_query_request_options(), Some(inner_opts));
        let mut inner_trace = QueryRangeTrace::new();
        inner_trace.record(sample_touch(20, "us-1"));
        record_query_range_trace(inner_trace);
        let inner_meta = inner_scope.finish();
        assert_eq!(
            inner_meta
                .range_trace
                .as_ref()
                .map(QueryRangeTrace::touched_range_ids),
            Some(vec![20])
        );
        assert_eq!(current_query_request_options(), Some(outer_opts.clone()));
        let unwind_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _panic_scope = QueryExecutionMetadataScope::enter(QueryRequestOptions {
                operation_id: Some("op-panic".into()),
                ..QueryRequestOptions::default()
            });
            assert_eq!(
                current_query_request_options().and_then(|o| o.operation_id),
                Some("op-panic".to_string())
            );
            panic!();
        }));
        assert!(unwind_result.is_err());
        assert_eq!(current_query_request_options(), Some(outer_opts));
        let mut trace_b = QueryRangeTrace::new();
        trace_b.record(sample_touch(12, "eu-2"));
        record_query_range_trace(trace_b);
        let mut regions = BTreeMap::new();
        regions.insert(
            "eu-west".to_string(),
            RegionFreshnessStatus::Present {
                applied_lsn: 42,
                lag_ms: 3,
                max_event_ts_ns: Some(1_700_000_000_000_000_000),
            },
        );
        let report = build_scatter_report(false, 7, regions, Vec::new()).expect("");
        record_query_freshness(report.clone());
        let outer_meta = outer_scope.finish();
        assert!(current_query_request_options().is_none());
        assert!(!outer_meta.is_empty());
        assert_eq!(
            outer_meta
                .range_trace
                .as_ref()
                .map(QueryRangeTrace::touched_range_ids),
            Some(vec![10, 12])
        );
        assert_eq!(outer_meta.freshness, Some(report));
    }
}
