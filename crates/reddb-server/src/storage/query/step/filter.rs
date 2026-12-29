use super::{Step, StepResult, Traverser, TraverserRequirement, TraverserValue};
use crate::serde_json::Value;
use std::any::Any;

pub trait FilterStep: Step {
    fn test(&self, traverser: &Traverser) -> bool;
}

#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    Eq(Value),
    Neq(Value),
    Lt(Value),
    Lte(Value),
    Gt(Value),
    Gte(Value),
    Within(Vec<Value>),
    Without(Vec<Value>),
    Between(Value, Value),
    Inside(Value, Value),
    Outside(Value, Value),
    StartingWith(String),
    EndingWith(String),
    Containing(String),
    Regex(String),
    Not(Box<Predicate>),
}

impl Predicate {
    pub fn test(&self, value: &Value) -> bool {
        match self {
            Predicate::Eq(expected) => value == expected,
            Predicate::Neq(expected) => value != expected,
            Predicate::Lt(expected) => {
                compare_json(value, expected) == Some(std::cmp::Ordering::Less)
            }
            Predicate::Lte(expected) => {
                matches!(
                    compare_json(value, expected),
                    Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                )
            }
            Predicate::Gt(expected) => {
                compare_json(value, expected) == Some(std::cmp::Ordering::Greater)
            }
            Predicate::Gte(expected) => {
                matches!(
                    compare_json(value, expected),
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                )
            }
            Predicate::Within(set) => set.contains(value),
            Predicate::Without(set) => !set.contains(value),
            Predicate::Between(low, high) => {
                matches!(
                    compare_json(value, low),
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                ) && matches!(
                    compare_json(value, high),
                    Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                )
            }
            Predicate::Inside(low, high) => {
                compare_json(value, low) == Some(std::cmp::Ordering::Greater)
                    && compare_json(value, high) == Some(std::cmp::Ordering::Less)
            }
            Predicate::Outside(low, high) => {
                compare_json(value, low) == Some(std::cmp::Ordering::Less)
                    || compare_json(value, high) == Some(std::cmp::Ordering::Greater)
            }
            Predicate::StartingWith(prefix) => {
                if let Value::String(s) = value {
                    s.starts_with(prefix)
                } else {
                    false
                }
            }
            Predicate::EndingWith(suffix) => {
                if let Value::String(s) = value {
                    s.ends_with(suffix)
                } else {
                    false
                }
            }
            Predicate::Containing(substr) => {
                if let Value::String(s) = value {
                    s.contains(substr)
                } else {
                    false
                }
            }
            Predicate::Regex(pattern) => {
                if let Value::String(s) = value {
                    simple_regex_match(s, pattern)
                } else {
                    false
                }
            }
            Predicate::Not(inner) => !inner.test(value),
        }
    }

    pub fn ranking(&self) -> u32 {
        match self {
            Predicate::Eq(_) => 1,
            Predicate::Within(v) if v.len() == 1 => 1,
            Predicate::Neq(_) => 8,
            Predicate::Within(v) => 2 + (v.len() as u32).min(5),
            Predicate::Without(_) => 7,
            Predicate::Between(_, _) | Predicate::Inside(_, _) => 3,
            Predicate::Lt(_) | Predicate::Lte(_) | Predicate::Gt(_) | Predicate::Gte(_) => 4,
            Predicate::StartingWith(_) => 2,
            Predicate::EndingWith(_) | Predicate::Containing(_) => 5,
            Predicate::Regex(_) => 6,
            Predicate::Outside(_, _) => 7,
            Predicate::Not(inner) => 10 - inner.ranking().min(9),
        }
    }
}

fn compare_json(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::Number(na), Value::Number(nb)) => na.partial_cmp(nb),
        (Value::String(sa), Value::String(sb)) => Some(sa.cmp(sb)),
        _ => None,
    }
}

fn simple_regex_match(s: &str, pattern: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if pattern.starts_with('^') && pattern.ends_with('$') {
        return s == &pattern[1..pattern.len() - 1];
    }
    if let Some(stripped) = pattern.strip_prefix('^') {
        return s.starts_with(stripped);
    }
    if let Some(stripped) = pattern.strip_suffix('$') {
        return s.ends_with(stripped);
    }
    s.contains(pattern)
}

#[derive(Debug, Clone)]
pub struct HasStep {
    id: String,
    labels: Vec<String>,
    key: String,
    predicate: Option<Predicate>,
}

impl HasStep {
    pub fn new(key: String) -> Self {
        Self {
            id: format!("has_{}", key),
            labels: Vec::new(),
            key,
            predicate: None,
        }
    }

    pub fn eq(key: String, value: Value) -> Self {
        Self {
            id: format!("has_{}_{}", key, value),
            labels: Vec::new(),
            key,
            predicate: Some(Predicate::Eq(value)),
        }
    }

    pub fn with_predicate(key: String, predicate: Predicate) -> Self {
        Self {
            id: format!("has_{}_{:?}", key, predicate),
            labels: Vec::new(),
            key,
            predicate: Some(predicate),
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn predicate(&self) -> Option<&Predicate> {
        self.predicate.as_ref()
    }

    pub fn with_id(mut self, id: String) -> Self {
        self.id = id;
        self
    }
}

impl Step for HasStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "HasStep"
    }

    fn labels(&self) -> &[String] {
        &self.labels
    }

    fn add_label(&mut self, label: String) {
        if !self.labels.contains(&label) {
            self.labels.push(label);
        }
    }

    fn requirements(&self) -> &[TraverserRequirement] {
        &[]
    }

    fn process_traverser(&self, traverser: Traverser) -> StepResult {
        if self.test(&traverser) {
            StepResult::emit_one(traverser)
        } else {
            StepResult::Filter
        }
    }

    fn reset(&mut self) {}

    fn clone_step(&self) -> Box<dyn Step> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl FilterStep for HasStep {
    fn test(&self, traverser: &Traverser) -> bool {
        let value = match traverser.value() {
            TraverserValue::Map(map) => map.get(&self.key).cloned(),
            TraverserValue::Vertex(id) => {
                if self.key == "id" || self.key == "@id" {
                    Some(Value::String(id.clone()))
                } else {
                    None
                }
            }
            _ => None,
        };

        match (&value, &self.predicate) {
            (Some(v), Some(pred)) => pred.test(v),
            (Some(_), None) => true,
            (None, _) => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WhereStep {
    id: String,
    labels: Vec<String>,
    compare_label: Option<String>,
    predicate: Option<Predicate>,
}

impl WhereStep {
    pub fn compare(label: String) -> Self {
        Self {
            id: format!("where_{}", label),
            labels: Vec::new(),
            compare_label: Some(label),
            predicate: None,
        }
    }

    pub fn with_predicate(label: String, predicate: Predicate) -> Self {
        Self {
            id: format!("where_{}_{:?}", label, predicate),
            labels: Vec::new(),
            compare_label: Some(label),
            predicate: Some(predicate),
        }
    }
}

impl Step for WhereStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "WhereStep"
    }

    fn labels(&self) -> &[String] {
        &self.labels
    }

    fn add_label(&mut self, label: String) {
        if !self.labels.contains(&label) {
            self.labels.push(label);
        }
    }

    fn requirements(&self) -> &[TraverserRequirement] {
        static REQS: &[TraverserRequirement] =
            &[TraverserRequirement::Path, TraverserRequirement::Labels];
        REQS
    }

    fn process_traverser(&self, traverser: Traverser) -> StepResult {
        if self.test(&traverser) {
            StepResult::emit_one(traverser)
        } else {
            StepResult::Filter
        }
    }

    fn reset(&mut self) {}

    fn clone_step(&self) -> Box<dyn Step> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl FilterStep for WhereStep {
    fn test(&self, traverser: &Traverser) -> bool {
        if let Some(label) = &self.compare_label {
            if let Some(path) = traverser.path() {
                if let Some(labeled_value) = path.get(label) {
                    let json_value = labeled_value.to_json();
                    if let Some(pred) = &self.predicate {
                        return pred.test(&json_value);
                    }
                    return true;
                }
            }
        }
        false
    }
}

#[derive(Debug, Clone)]
pub struct DedupStep {
    id: String,
    labels: Vec<String>,
    by_labels: Vec<String>,
}

impl DedupStep {
    pub fn new() -> Self {
        Self {
            id: "dedup_0".to_string(),
            labels: Vec::new(),
            by_labels: Vec::new(),
        }
    }

    pub fn by_labels(by_labels: Vec<String>) -> Self {
        Self {
            id: format!("dedup_{}", by_labels.join("_")),
            labels: Vec::new(),
            by_labels,
        }
    }
}

impl Default for DedupStep {
    fn default() -> Self {
        Self::new()
    }
}

impl Step for DedupStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "DedupStep"
    }

    fn labels(&self) -> &[String] {
        &self.labels
    }

    fn add_label(&mut self, label: String) {
        if !self.labels.contains(&label) {
            self.labels.push(label);
        }
    }

    fn requirements(&self) -> &[TraverserRequirement] {
        if self.by_labels.is_empty() {
            &[]
        } else {
            static REQS: &[TraverserRequirement] =
                &[TraverserRequirement::Path, TraverserRequirement::Labels];
            REQS
        }
    }

    fn process_traverser(&self, traverser: Traverser) -> StepResult {
        StepResult::emit_one(traverser)
    }

    fn reset(&mut self) {}

    fn clone_step(&self) -> Box<dyn Step> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl FilterStep for DedupStep {
    fn test(&self, _traverser: &Traverser) -> bool {
        true
    }
}

#[derive(Debug, Clone)]
pub struct RangeStep {
    id: String,
    labels: Vec<String>,
    low: u64,
    high: u64,
    count: u64,
}

impl RangeStep {
    pub fn new(low: u64, high: u64) -> Self {
        Self {
            id: format!("range_{}_{}", low, high),
            labels: Vec::new(),
            low,
            high,
            count: 0,
        }
    }

    pub fn low(&self) -> u64 {
        self.low
    }

    pub fn high(&self) -> u64 {
        self.high
    }
}

impl Step for RangeStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "RangeStep"
    }

    fn labels(&self) -> &[String] {
        &self.labels
    }

    fn add_label(&mut self, label: String) {
        if !self.labels.contains(&label) {
            self.labels.push(label);
        }
    }

    fn requirements(&self) -> &[TraverserRequirement] {
        &[]
    }

    fn process_traverser(&self, traverser: Traverser) -> StepResult {
        StepResult::emit_one(traverser)
    }

    fn reset(&mut self) {
        self.count = 0;
    }

    fn clone_step(&self) -> Box<dyn Step> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl FilterStep for RangeStep {
    fn test(&self, _traverser: &Traverser) -> bool {
        true
    }
}

#[derive(Debug, Clone)]
pub struct LimitStep {
    id: String,
    labels: Vec<String>,
    limit: u64,
    count: u64,
}

impl LimitStep {
    pub fn new(limit: u64) -> Self {
        Self {
            id: format!("limit_{}", limit),
            labels: Vec::new(),
            limit,
            count: 0,
        }
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }
}

impl Step for LimitStep {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "LimitStep"
    }

    fn labels(&self) -> &[String] {
        &self.labels
    }

    fn add_label(&mut self, label: String) {
        if !self.labels.contains(&label) {
            self.labels.push(label);
        }
    }

    fn requirements(&self) -> &[TraverserRequirement] {
        &[]
    }

    fn process_traverser(&self, traverser: Traverser) -> StepResult {
        StepResult::emit_one(traverser)
    }

    fn reset(&mut self) {
        self.count = 0;
    }

    fn clone_step(&self) -> Box<dyn Step> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl FilterStep for LimitStep {
    fn test(&self, _traverser: &Traverser) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;

    #[test]
    fn test_predicate_eq() {
        let pred = Predicate::Eq(json!("foo"));
        assert!(pred.test(&json!("foo")));
        assert!(!pred.test(&json!("bar")));
    }

    #[test]
    fn test_predicate_within() {
        let pred = Predicate::Within(vec![json!(1), json!(2), json!(3)]);
        assert!(pred.test(&json!(2)));
        assert!(!pred.test(&json!(4)));
    }

    #[test]
    fn test_predicate_between() {
        let pred = Predicate::Between(json!(10), json!(20));
        assert!(pred.test(&json!(15)));
        assert!(pred.test(&json!(10)));
        assert!(pred.test(&json!(20)));
        assert!(!pred.test(&json!(9)));
        assert!(!pred.test(&json!(21)));
    }

    #[test]
    fn test_predicate_starting_with() {
        let pred = Predicate::StartingWith("192.168".to_string());
        assert!(pred.test(&json!("192.168.1.1")));
        assert!(!pred.test(&json!("10.0.0.1")));
    }

    #[test]
    fn test_predicate_ranking() {
        let eq = Predicate::Eq(json!(1));
        let neq = Predicate::Neq(json!(1));
        assert!(eq.ranking() < neq.ranking());
    }

    #[test]
    fn test_has_step() {
        let step = HasStep::eq("status".to_string(), json!("active"));
        assert_eq!(step.key(), "status");
        assert!(step.predicate().is_some());
    }

    #[test]
    fn test_dedup_step() {
        let step = DedupStep::new();
        assert_eq!(step.name(), "DedupStep");
    }

    #[test]
    fn test_range_step() {
        let step = RangeStep::new(10, 20);
        assert_eq!(step.low(), 10);
        assert_eq!(step.high(), 20);
    }

    #[test]
    fn test_limit_step() {
        let step = LimitStep::new(100);
        assert_eq!(step.limit(), 100);
    }
}
