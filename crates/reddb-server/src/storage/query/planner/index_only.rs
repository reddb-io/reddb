use std::collections::HashSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOnlyDecision {
    FullCover,
    PartialCover,
    NotCovering,
}

#[derive(Debug, Clone)]
pub struct CoveringIndex {
    pub name: String,
    pub covered_columns: Vec<String>,
}

impl CoveringIndex {
    pub fn covers(&self, required: &[String]) -> bool {
        let set: HashSet<&str> = self.covered_columns.iter().map(String::as_str).collect();
        required.iter().all(|c| set.contains(c.as_str()))
    }
}

pub fn decide(
    projected: &[String],
    filter_cols: &[String],
    index: &CoveringIndex,
    all_visible_fraction: f64,
) -> IndexOnlyDecision {
    let mut required: Vec<String> = Vec::with_capacity(projected.len() + filter_cols.len());
    required.extend(projected.iter().cloned());
    required.extend(filter_cols.iter().cloned());

    if !index.covers(&required) {
        return IndexOnlyDecision::NotCovering;
    }
    if all_visible_fraction >= 0.999 {
        IndexOnlyDecision::FullCover
    } else {
        IndexOnlyDecision::PartialCover
    }
}

pub fn speedup_factor(decision: IndexOnlyDecision, all_visible_fraction: f64) -> f64 {
    match decision {
        IndexOnlyDecision::NotCovering => 1.0,
        IndexOnlyDecision::FullCover => 5.0,
        IndexOnlyDecision::PartialCover => 1.0 + 4.0 * all_visible_fraction.clamp(0.0, 1.0),
    }
}
