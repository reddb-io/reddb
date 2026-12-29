use crate::utils::json::{parse_json, JsonValue};

pub const DEFAULT_BUCKETS: usize = 256;

#[derive(Debug, Clone, PartialEq)]
pub struct ScoreSketch {
    min: f64,
    max: f64,
    counts: Vec<u64>,
    total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ApproxRank {
    pub rank: u64,
    pub percentile: f64,
}

impl ScoreSketch {
    pub fn from_scores(scores: &[f64]) -> Self {
        Self::from_scores_with_buckets(scores, DEFAULT_BUCKETS)
    }

    pub fn from_scores_with_buckets(scores: &[f64], buckets: usize) -> Self {
        let buckets = buckets.max(1);
        let clean: Vec<f64> = scores.iter().copied().filter(|s| s.is_finite()).collect();
        if clean.is_empty() {
            return Self {
                min: 0.0,
                max: 0.0,
                counts: vec![0; buckets],
                total: 0,
            };
        }
        let mut min = clean[0];
        let mut max = clean[0];
        for &s in &clean[1..] {
            if s < min {
                min = s;
            }
            if s > max {
                max = s;
            }
        }
        let mut counts = vec![0u64; buckets];
        for &s in &clean {
            counts[Self::bucket_index(min, max, buckets, s)] += 1;
        }
        Self {
            min,
            max,
            counts,
            total: clean.len() as u64,
        }
    }

    fn bucket_index(min: f64, max: f64, buckets: usize, score: f64) -> usize {
        if max <= min {
            return 0;
        }
        let width = (max - min) / buckets as f64;
        let raw = ((score - min) / width).floor();
        if raw < 0.0 {
            0
        } else if raw as usize >= buckets {
            buckets - 1
        } else {
            raw as usize
        }
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    pub fn max_bucket_count(&self) -> u64 {
        self.counts.iter().copied().max().unwrap_or(0)
    }

    fn estimate_better(&self, score: f64, descending: bool) -> f64 {
        if self.total == 0 {
            return 0.0;
        }
        let buckets = self.counts.len();
        if self.max <= self.min {
            return 0.0;
        }
        let idx = Self::bucket_index(self.min, self.max, buckets, score);
        let width = (self.max - self.min) / buckets as f64;
        let bucket_low = self.min + idx as f64 * width;
        let bucket_high = bucket_low + width;

        let mut better = 0.0;
        if descending {
            for &c in &self.counts[idx + 1..] {
                better += c as f64;
            }
            let frac_above = ((bucket_high - score) / width).clamp(0.0, 1.0);
            better += self.counts[idx] as f64 * frac_above;
        } else {
            for &c in &self.counts[..idx] {
                better += c as f64;
            }
            let frac_below = ((score - bucket_low) / width).clamp(0.0, 1.0);
            better += self.counts[idx] as f64 * frac_below;
        }
        better
    }

    pub fn approx_rank(&self, score: f64, descending: bool) -> Option<ApproxRank> {
        if self.total == 0 {
            return None;
        }
        let better = self.estimate_better(score, descending).round();
        let better = better.clamp(0.0, (self.total - 1) as f64) as u64;
        let rank = better + 1;
        let at_or_ahead = self.total - better;
        let percentile = (at_or_ahead as f64 / self.total as f64) * 100.0;
        Some(ApproxRank { rank, percentile })
    }

    pub fn to_json(&self) -> crate::serde_json::Value {
        let mut obj = crate::serde_json::Map::new();
        obj.insert(
            "min".to_string(),
            crate::serde_json::Value::Number(self.min),
        );
        obj.insert(
            "max".to_string(),
            crate::serde_json::Value::Number(self.max),
        );
        obj.insert(
            "total".to_string(),
            crate::serde_json::Value::Number(self.total as f64),
        );
        obj.insert(
            "counts".to_string(),
            crate::serde_json::Value::Array(
                self.counts
                    .iter()
                    .map(|c| crate::serde_json::Value::Number(*c as f64))
                    .collect(),
            ),
        );
        crate::serde_json::Value::Object(obj)
    }

    pub fn from_json_str(raw: &str) -> Option<Self> {
        let parsed = parse_json(raw).ok()?;
        let obj = parsed.as_object()?;
        let lookup = |k: &str| obj.iter().find(|(key, _)| key == k).map(|(_, v)| v);
        let min = lookup("min").and_then(JsonValue::as_f64)?;
        let max = lookup("max").and_then(JsonValue::as_f64)?;
        let total = lookup("total").and_then(JsonValue::as_f64)? as u64;
        let counts: Vec<u64> = lookup("counts")
            .and_then(JsonValue::as_array)?
            .iter()
            .filter_map(|v| v.as_f64().map(|n| n as u64))
            .collect();
        if counts.is_empty() {
            return None;
        }
        Some(Self {
            min,
            max,
            counts,
            total,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_sketch_has_no_rank() {
        let sketch = ScoreSketch::from_scores(&[]);
        assert_eq!(sketch.total(), 0);
        assert!(sketch.approx_rank(10.0, true).is_none());
    }

    #[test]
    fn degenerate_all_equal_ranks_first() {
        let sketch = ScoreSketch::from_scores(&[50.0; 20]);
        let r = sketch.approx_rank(50.0, true).expect("rank");
        assert_eq!(r.rank, 1, "nobody is strictly better in a flat field");
        assert!((r.percentile - 100.0).abs() < 1e-9);
    }

    #[test]
    fn descending_best_is_rank_one_worst_is_last() {
        let scores: Vec<f64> = (1..=100).map(|n| n as f64).collect();
        let sketch = ScoreSketch::from_scores(&scores);

        let best = sketch.approx_rank(100.0, true).expect("rank");
        assert_eq!(best.rank, 1);
        assert!(best.percentile > 99.0, "top score sits near 100%");

        let worst = sketch.approx_rank(1.0, true).expect("rank");
        assert_eq!(worst.rank, 100, "lowest score ranks last of 100");
    }

    #[test]
    fn ascending_lower_is_better() {
        let scores: Vec<f64> = (1..=100).map(|n| n as f64).collect();
        let sketch = ScoreSketch::from_scores(&scores);
        let fastest = sketch.approx_rank(1.0, false).expect("rank");
        assert_eq!(fastest.rank, 1, "lowest score ranks first when ascending");
        let slowest = sketch.approx_rank(100.0, false).expect("rank");
        assert_eq!(slowest.rank, 100);
    }

    #[test]
    fn uniform_distribution_within_documented_error_band() {
        let n = 1000u64;
        let scores: Vec<f64> = (1..=n).map(|v| v as f64).collect();
        let sketch = ScoreSketch::from_scores(&scores);

        let band = sketch.max_bucket_count();
        assert!(
            band <= (n / DEFAULT_BUCKETS as u64) + 2,
            "spread distribution should keep the largest bucket near total/B; got {band}"
        );

        for v in 1..=n {
            let exact = n - v + 1;
            let approx = sketch.approx_rank(v as f64, true).expect("rank").rank;
            let delta = exact.abs_diff(approx);
            assert!(
                delta <= band,
                "score {v}: approx {approx} vs exact {exact} exceeds band {band}"
            );
        }
    }

    #[test]
    fn json_round_trips() {
        let scores: Vec<f64> = (1..=50).map(|n| n as f64 * 2.0).collect();
        let sketch = ScoreSketch::from_scores(&scores);
        let encoded = sketch.to_json().to_string();
        let decoded = ScoreSketch::from_json_str(&encoded).expect("round-trip");
        assert_eq!(decoded, sketch);
    }

    #[test]
    fn corrupt_json_degrades_to_none() {
        assert!(ScoreSketch::from_json_str("not json").is_none());
        assert!(ScoreSketch::from_json_str("{\"min\":0}").is_none());
    }
}
