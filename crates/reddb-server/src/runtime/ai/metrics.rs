use parking_lot::Mutex;
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::OnceLock;

const DURATION_BOUNDS_MS: &[u64] = &[50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000];
const BATCH_SIZE_BOUNDS: &[u64] = &[1, 4, 16, 64, 256, 512, 1_024, 2_048];

struct Hist {
    counts: Vec<u64>,
    sum: u64,
    count: u64,
}

impl Hist {
    fn new(n: usize) -> Self {
        Self {
            counts: vec![0; n + 1],
            sum: 0,
            count: 0,
        }
    }

    fn observe(&mut self, value: u64, bounds: &[u64]) {
        for (i, &bound) in bounds.iter().enumerate() {
            if value <= bound {
                self.counts[i] += 1;
            }
        }
        *self.counts.last_mut().unwrap() += 1;
        self.sum = self.sum.saturating_add(value);
        self.count += 1;
    }
}

macro_rules! metric_map {
    ($name:ident, $k:ty, $v:ty) => {
        fn $name() -> &'static Mutex<HashMap<$k, $v>> {
            static S: OnceLock<Mutex<HashMap<$k, $v>>> = OnceLock::new();
            S.get_or_init(|| Mutex::new(HashMap::new()))
        }
    };
}

metric_map!(provider_requests, (String, String, String), u64);
metric_map!(provider_duration, (String, String), Hist);
metric_map!(provider_retries, (String, String), u64);
metric_map!(batch_size_hist, String, Hist);
metric_map!(tokens_total, (String, String), u64);

pub fn record_provider_request(provider: &str, model: &str, status: &str, duration_ms: u64) {
    *provider_requests()
        .lock()
        .entry((provider.into(), model.into(), status.into()))
        .or_insert(0) += 1;
    provider_duration()
        .lock()
        .entry((provider.into(), model.into()))
        .or_insert_with(|| Hist::new(DURATION_BOUNDS_MS.len()))
        .observe(duration_ms, DURATION_BOUNDS_MS);
}

pub fn record_provider_retry(provider: &str, reason: &str) {
    *provider_retries()
        .lock()
        .entry((provider.into(), reason.into()))
        .or_insert(0) += 1;
}

pub fn record_batch_size(provider: &str, size: usize) {
    batch_size_hist()
        .lock()
        .entry(provider.into())
        .or_insert_with(|| Hist::new(BATCH_SIZE_BOUNDS.len()))
        .observe(size as u64, BATCH_SIZE_BOUNDS);
}

pub fn record_tokens(provider: &str, model: &str, count: u64) {
    if count != 0 {
        *tokens_total()
            .lock()
            .entry((provider.into(), model.into()))
            .or_insert(0) += count;
    }
}

fn write_header(body: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(body, "# HELP {name} {help}");
    let _ = writeln!(body, "# TYPE {name} {kind}");
}

fn write_counter_map<K: Clone + Ord>(
    body: &mut String,
    name: &str,
    help: &str,
    map: &HashMap<K, u64>,
    labels: impl Fn(&K) -> String,
) {
    if map.is_empty() {
        return;
    }
    write_header(body, name, "counter", help);
    let mut rows: Vec<_> = map.iter().collect();
    rows.sort_by_key(|(key, _)| (*key).clone());
    for (k, count) in rows {
        let _ = writeln!(body, "{name}{{{}}} {count}", labels(k));
    }
}

fn write_hist_map<K: Clone + Ord + Eq + std::hash::Hash>(
    body: &mut String,
    name: &str,
    help: &str,
    bounds: &[u64],
    map: &HashMap<K, Hist>,
    labels: impl Fn(&K) -> String,
) {
    if map.is_empty() {
        return;
    }
    write_header(body, name, "histogram", help);
    let mut keys: Vec<_> = map.keys().cloned().collect();
    keys.sort();
    for key in keys {
        let hist = &map[&key];
        let lbl = labels(&key);
        for (i, bound) in bounds.iter().enumerate() {
            let _ = writeln!(
                body,
                "{name}_bucket{{{lbl},le=\"{bound}\"}} {}",
                hist.counts[i]
            );
        }
        let _ = writeln!(
            body,
            "{name}_bucket{{{lbl},le=\"+Inf\"}} {}",
            hist.counts[bounds.len()]
        );
        let _ = writeln!(body, "{name}_sum{{{lbl}}} {}", hist.sum);
        let _ = writeln!(body, "{name}_count{{{lbl}}} {}", hist.count);
    }
}

pub fn render_ai_metrics(body: &mut String) {
    use crate::runtime::ai::dedup_cache::{DEDUP_HITS_TOTAL, DEDUP_MISSES_TOTAL};
    use crate::runtime::ai::text_chunker::chunked_total;
    use std::sync::atomic::Ordering;

    for (name, help, val) in [
        (
            "reddb_ai_embedding_dedup_hits_total",
            "Embedding dedup cache hits.",
            DEDUP_HITS_TOTAL.load(Ordering::Relaxed),
        ),
        (
            "reddb_ai_embedding_dedup_misses_total",
            "Embedding dedup cache misses.",
            DEDUP_MISSES_TOTAL.load(Ordering::Relaxed),
        ),
        (
            "reddb_ai_embedding_chunked_total",
            "Texts chunked before embedding.",
            chunked_total(),
        ),
    ] {
        write_header(body, name, "counter", help);
        let _ = writeln!(body, "{name} {val}");
    }
    write_counter_map(
        body,
        "reddb_ai_provider_requests_total",
        "Total AI provider embedding requests by outcome.",
        &provider_requests().lock(),
        |(p, m, s)| {
            format!(
                "provider=\"{}\",model=\"{}\",status=\"{}\"",
                escape_label(p),
                escape_label(m),
                escape_label(s)
            )
        },
    );
    write_hist_map(
        body,
        "reddb_ai_provider_request_duration_ms",
        "AI provider request latency histogram (ms).",
        DURATION_BOUNDS_MS,
        &provider_duration().lock(),
        |(p, m)| {
            format!(
                "provider=\"{}\",model=\"{}\"",
                escape_label(p),
                escape_label(m)
            )
        },
    );
    write_counter_map(
        body,
        "reddb_ai_provider_retries_total",
        "Total AI provider request retries.",
        &provider_retries().lock(),
        |(p, r)| {
            format!(
                "provider=\"{}\",reason=\"{}\"",
                escape_label(p),
                escape_label(r)
            )
        },
    );
    write_hist_map(
        body,
        "reddb_ai_embedding_batch_size",
        "Distribution of embedding sub-batch sizes.",
        BATCH_SIZE_BOUNDS,
        &batch_size_hist().lock(),
        |p| format!("provider=\"{}\"", escape_label(p)),
    );
    write_counter_map(
        body,
        "reddb_ai_text_tokens_total",
        "Total AI provider tokens consumed (best-effort from usage field).",
        &tokens_total().lock(),
        |(p, m)| {
            format!(
                "provider=\"{}\",model=\"{}\"",
                escape_label(p),
                escape_label(m)
            )
        },
    );
}

fn escape_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hist_observe_correct_buckets() {
        let bounds = &[100u64, 500, 1000];
        let mut h = Hist::new(bounds.len());
        h.observe(50, bounds);
        h.observe(200, bounds);
        h.observe(2000, bounds);
        assert_eq!(h.counts, vec![1, 2, 2, 3]);
        assert_eq!(h.sum, 2250);
        assert_eq!(h.count, 3);
    }

    #[test]
    fn record_and_render_roundtrip() {
        record_provider_request("test_prov_rnd", "model-x", "ok", 120);
        record_provider_retry("test_prov_rnd", "rate_limited");
        record_batch_size("test_prov_rnd", 32);
        record_tokens("test_prov_rnd", "model-x", 500);

        let mut body = String::new();
        render_ai_metrics(&mut body);

        assert!(body.contains("reddb_ai_provider_requests_total{provider=\"test_prov_rnd\""));
        assert!(body.contains("reddb_ai_provider_retries_total{provider=\"test_prov_rnd\""));
        assert!(body.contains("reddb_ai_embedding_batch_size_count{provider=\"test_prov_rnd\"}"));
        assert!(body.contains("reddb_ai_text_tokens_total{provider=\"test_prov_rnd\""));
        assert!(
            body.contains("reddb_ai_provider_request_duration_ms_count{provider=\"test_prov_rnd\"")
        );
    }

    #[test]
    fn zero_tokens_not_recorded() {
        record_tokens("test_zero_tok", "m", 0);
        let mut body = String::new();
        render_ai_metrics(&mut body);
        assert!(!body.contains("test_zero_tok"));
    }
}
