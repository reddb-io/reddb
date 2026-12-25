//! Vector-metadata AST leaves (ADR 0053, RQL Phase 2 S4b).
//!
//! [`MetadataFilter`] is referenced by the canonical SQL AST
//! (`VectorQuery.filter`). It and its data dependencies — [`MetadataValue`] and
//! [`MetadataEntry`] — are re-homed here so the AST resolves entirely against
//! `reddb-io-types`. Their inherent comparison methods depend only on [`Value`],
//! the [`canonical_key`](crate::canonical_key) ordering, and
//! [`partial_compare_values`](crate::value_compare) — all already neutral — so
//! the move is byte-faithful and does **not** drag the vector engine across.
//!
//! The server-side inverted index (`KeyIndex` / `MetadataStore`) stays in
//! `storage::engine::vector_metadata`, which keeps a re-export shim and
//! consumes [`metadata_value_to_canonical_key`] from here.

use crate::canonical_key::{value_to_canonical_key, CanonicalKey};
use crate::types::Value;
use crate::value_compare::partial_compare_values;

/// A metadata value that can be one of several types
#[derive(Debug, Clone, PartialEq)]
pub enum MetadataValue {
    /// String value
    String(String),
    /// Integer value
    Integer(i64),
    /// Floating point value
    Float(f64),
    /// Boolean value
    Bool(bool),
    /// Null value
    Null,
}

impl MetadataValue {
    /// Check if this value matches another for equality
    pub fn matches_eq(&self, other: &MetadataValue) -> bool {
        compare_metadata_values(self, other)
            .map(|ord| ord == std::cmp::Ordering::Equal)
            .unwrap_or(false)
    }

    /// Compare for ordering (returns None for incompatible types)
    pub fn compare(&self, other: &MetadataValue) -> Option<std::cmp::Ordering> {
        compare_metadata_values(self, other)
    }

    /// Check if this string value contains a substring
    pub fn contains_str(&self, needle: &str) -> bool {
        match self {
            MetadataValue::String(s) => s.contains(needle),
            _ => false,
        }
    }

    /// Check if this string value starts with a prefix
    pub fn starts_with(&self, prefix: &str) -> bool {
        match self {
            MetadataValue::String(s) => s.starts_with(prefix),
            _ => false,
        }
    }

    /// Check if this string value ends with a suffix
    pub fn ends_with(&self, suffix: &str) -> bool {
        match self {
            MetadataValue::String(s) => s.ends_with(suffix),
            _ => false,
        }
    }
}

/// A [`MetadataValue`] that is not null, borrowed from where it is stored.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MetadataValueRef<'a> {
    String(&'a str),
    Integer(i64),
    Float(f64),
    Bool(bool),
}

impl MetadataValue {
    /// Borrow the value. Null is `None`.
    pub fn borrowed(&self) -> Option<MetadataValueRef<'_>> {
        match self {
            MetadataValue::String(s) => Some(MetadataValueRef::String(s)),
            MetadataValue::Integer(i) => Some(MetadataValueRef::Integer(*i)),
            MetadataValue::Float(f) => Some(MetadataValueRef::Float(*f)),
            MetadataValue::Bool(b) => Some(MetadataValueRef::Bool(*b)),
            MetadataValue::Null => None,
        }
    }
}

impl<'a> MetadataValueRef<'a> {
    /// Same order as [`MetadataValue::compare`].
    pub fn compare(self, other: &MetadataValue) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::String(a), MetadataValue::String(b)) => Some(a.cmp(b.as_str())),
            (Self::Integer(a), MetadataValue::Integer(b)) => Some(a.cmp(b)),
            (a, b) => compare_metadata_values(&a.into(), b),
        }
    }

    fn text(self) -> Option<&'a str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }
}

impl From<MetadataValueRef<'_>> for MetadataValue {
    fn from(value: MetadataValueRef<'_>) -> Self {
        match value {
            MetadataValueRef::String(s) => MetadataValue::String(s.to_string()),
            MetadataValueRef::Integer(i) => MetadataValue::Integer(i),
            MetadataValueRef::Float(f) => MetadataValue::Float(f),
            MetadataValueRef::Bool(b) => MetadataValue::Bool(b),
        }
    }
}

impl From<String> for MetadataValue {
    fn from(s: String) -> Self {
        MetadataValue::String(s)
    }
}

impl From<&str> for MetadataValue {
    fn from(s: &str) -> Self {
        MetadataValue::String(s.to_string())
    }
}

impl From<i64> for MetadataValue {
    fn from(i: i64) -> Self {
        MetadataValue::Integer(i)
    }
}

impl From<i32> for MetadataValue {
    fn from(i: i32) -> Self {
        MetadataValue::Integer(i as i64)
    }
}

impl From<f64> for MetadataValue {
    fn from(f: f64) -> Self {
        MetadataValue::Float(f)
    }
}

impl From<f32> for MetadataValue {
    fn from(f: f32) -> Self {
        MetadataValue::Float(f as f64)
    }
}

impl From<bool> for MetadataValue {
    fn from(b: bool) -> Self {
        MetadataValue::Bool(b)
    }
}

fn metadata_value_to_storage_value(value: &MetadataValue) -> Value {
    match value {
        MetadataValue::String(s) => Value::text(s.clone()),
        MetadataValue::Integer(i) => Value::Integer(*i),
        MetadataValue::Float(f) => Value::Float(*f),
        MetadataValue::Bool(b) => Value::Boolean(*b),
        MetadataValue::Null => Value::Null,
    }
}

/// Map a [`MetadataValue`] to its canonical secondary-index key, when the
/// value participates in the ordered index. Consumed by the server-side
/// inverted index (`KeyIndex`).
pub fn metadata_value_to_canonical_key(value: &MetadataValue) -> Option<CanonicalKey> {
    let storage_value = metadata_value_to_storage_value(value);
    value_to_canonical_key(&storage_value)
}

fn compare_metadata_values(
    left: &MetadataValue,
    right: &MetadataValue,
) -> Option<std::cmp::Ordering> {
    let left_value = metadata_value_to_storage_value(left);
    let right_value = metadata_value_to_storage_value(right);
    partial_compare_values(&left_value, &right_value).or_else(|| {
        let left_key = value_to_canonical_key(&left_value)?;
        let right_key = value_to_canonical_key(&right_value)?;
        (left_key.family() == right_key.family()).then(|| left_key.cmp(&right_key))
    })
}

/// A metadata entry containing key-value pairs organized by type
#[derive(Debug, Clone, Default)]
pub struct MetadataEntry {
    /// String metadata values
    pub strings: std::collections::HashMap<String, String>,
    /// Integer metadata values
    pub integers: std::collections::HashMap<String, i64>,
    /// Float metadata values
    pub floats: std::collections::HashMap<String, f64>,
    /// Boolean metadata values
    pub bools: std::collections::HashMap<String, bool>,
}

impl MetadataEntry {
    /// Create a new empty metadata entry
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a metadata value
    pub fn insert(&mut self, key: impl Into<String>, value: MetadataValue) {
        let key = key.into();
        match value {
            MetadataValue::String(s) => {
                self.strings.insert(key, s);
            }
            MetadataValue::Integer(i) => {
                self.integers.insert(key, i);
            }
            MetadataValue::Float(f) => {
                self.floats.insert(key, f);
            }
            MetadataValue::Bool(b) => {
                self.bools.insert(key, b);
            }
            MetadataValue::Null => {
                // Remove from all maps
                self.strings.remove(&key);
                self.integers.remove(&key);
                self.floats.remove(&key);
                self.bools.remove(&key);
            }
        }
    }

    /// Get a metadata value by key
    pub fn get(&self, key: &str) -> Option<MetadataValue> {
        self.get_ref(key).map(MetadataValue::from)
    }

    /// Borrow a metadata value by key
    pub fn get_ref(&self, key: &str) -> Option<MetadataValueRef<'_>> {
        if let Some(s) = self.strings.get(key) {
            return Some(MetadataValueRef::String(s));
        }
        if let Some(i) = self.integers.get(key) {
            return Some(MetadataValueRef::Integer(*i));
        }
        if let Some(f) = self.floats.get(key) {
            return Some(MetadataValueRef::Float(*f));
        }
        self.bools.get(key).map(|b| MetadataValueRef::Bool(*b))
    }

    /// Check if a key exists
    pub fn contains_key(&self, key: &str) -> bool {
        self.strings.contains_key(key)
            || self.integers.contains_key(key)
            || self.floats.contains_key(key)
            || self.bools.contains_key(key)
    }

    /// Get all keys
    pub fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = Vec::new();
        keys.extend(self.strings.keys().cloned());
        keys.extend(self.integers.keys().cloned());
        keys.extend(self.floats.keys().cloned());
        keys.extend(self.bools.keys().cloned());
        keys
    }

    /// Check if empty
    pub fn is_empty(&self) -> bool {
        self.strings.is_empty()
            && self.integers.is_empty()
            && self.floats.is_empty()
            && self.bools.is_empty()
    }
}

/// Metadata filter operators
#[derive(Debug, Clone)]
pub enum MetadataFilter {
    /// Equal: key == value
    Eq(String, MetadataValue),
    /// Not equal: key != value
    Ne(String, MetadataValue),
    /// Greater than: key > value
    Gt(String, MetadataValue),
    /// Greater than or equal: key >= value
    Gte(String, MetadataValue),
    /// Less than: key < value
    Lt(String, MetadataValue),
    /// Less than or equal: key <= value
    Lte(String, MetadataValue),
    /// In set: key in [values]
    In(String, Vec<MetadataValue>),
    /// Not in set: key not in [values]
    NotIn(String, Vec<MetadataValue>),
    /// String contains: key contains substring
    Contains(String, String),
    /// String starts with: key starts with prefix
    StartsWith(String, String),
    /// String ends with: key ends with suffix
    EndsWith(String, String),
    /// Geographic radius predicate over a metadata field.
    GeoRadius {
        key: String,
        center_lat: f64,
        center_lon: f64,
        radius_km: f64,
    },
    /// Key exists
    Exists(String),
    /// Key does not exist
    NotExists(String),
    /// Logical AND of filters
    And(Vec<MetadataFilter>),
    /// Logical OR of filters
    Or(Vec<MetadataFilter>),
    /// Logical NOT of filter
    Not(Box<MetadataFilter>),
}

impl MetadataFilter {
    /// Create an equality filter
    pub fn eq(key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        MetadataFilter::Eq(key.into(), value.into())
    }

    /// Create a not-equal filter
    pub fn ne(key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        MetadataFilter::Ne(key.into(), value.into())
    }

    /// Create a greater-than filter
    pub fn gt(key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        MetadataFilter::Gt(key.into(), value.into())
    }

    /// Create a greater-than-or-equal filter
    pub fn gte(key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        MetadataFilter::Gte(key.into(), value.into())
    }

    /// Create a less-than filter
    pub fn lt(key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        MetadataFilter::Lt(key.into(), value.into())
    }

    /// Create a less-than-or-equal filter
    pub fn lte(key: impl Into<String>, value: impl Into<MetadataValue>) -> Self {
        MetadataFilter::Lte(key.into(), value.into())
    }

    /// Create an AND filter
    pub fn and(filters: Vec<MetadataFilter>) -> Self {
        MetadataFilter::And(filters)
    }

    /// Create an OR filter
    pub fn or(filters: Vec<MetadataFilter>) -> Self {
        MetadataFilter::Or(filters)
    }

    /// Create a NOT filter
    // Constructor wrapping a value in `MetadataFilter::Not`; unrelated to
    // `std::ops::Not`, so that trait is intentionally not implemented.
    #[allow(clippy::should_implement_trait)]
    pub fn not(filter: MetadataFilter) -> Self {
        MetadataFilter::Not(Box::new(filter))
    }

    /// Check if a metadata entry matches this filter
    pub fn matches(&self, entry: &MetadataEntry) -> bool {
        self.matches_with(&|key| entry.get_ref(key))
    }

    /// Check the filter against the fields that `field` returns, without
    /// copying them. `None` is a field that is missing or null.
    pub fn matches_with<'v>(&self, field: &impl Fn(&str) -> Option<MetadataValueRef<'v>>) -> bool {
        self.evaluate_with(field) == Some(true)
    }

    /// `None` is unknown, as in SQL: a missing value is neither equal to another
    /// one nor different from it, and `NOT` keeps it unknown.
    pub fn evaluate_with<'v>(
        &self,
        field: &impl Fn(&str) -> Option<MetadataValueRef<'v>>,
    ) -> Option<bool> {
        use std::cmp::Ordering;

        let order = |key: &str, value: &MetadataValue, matches: fn(Ordering) -> bool| {
            let found = field(key)?;
            (*value != MetadataValue::Null).then(|| found.compare(value).is_some_and(matches))
        };
        let one_of = |key: &str, values: &[MetadataValue]| {
            if values.is_empty() {
                return Some(false);
            }
            let found = field(key)?;
            let equal = |value| found.compare(value) == Some(Ordering::Equal);
            if values.iter().any(equal) {
                return Some(true);
            }
            (!values.contains(&MetadataValue::Null)).then_some(false)
        };
        let text = |key: &str, matches: &dyn Fn(&str) -> bool| {
            field(key).map(|value| value.text().is_some_and(matches))
        };
        match self {
            MetadataFilter::Eq(key, value) => order(key, value, Ordering::is_eq),
            MetadataFilter::Ne(key, value) => order(key, value, Ordering::is_eq).map(|same| !same),
            MetadataFilter::Gt(key, value) => order(key, value, Ordering::is_gt),
            MetadataFilter::Gte(key, value) => order(key, value, Ordering::is_ge),
            MetadataFilter::Lt(key, value) => order(key, value, Ordering::is_lt),
            MetadataFilter::Lte(key, value) => order(key, value, Ordering::is_le),
            MetadataFilter::In(key, values) => one_of(key, values),
            MetadataFilter::NotIn(key, values) => one_of(key, values).map(|found| !found),
            MetadataFilter::Contains(key, needle) => {
                text(key, &|value| value.contains(needle.as_str()))
            }
            MetadataFilter::StartsWith(key, prefix) => {
                text(key, &|value| value.starts_with(prefix.as_str()))
            }
            MetadataFilter::EndsWith(key, suffix) => {
                text(key, &|value| value.ends_with(suffix.as_str()))
            }
            MetadataFilter::GeoRadius { .. } => Some(false),
            MetadataFilter::Exists(key) => Some(field(key).is_some()),
            MetadataFilter::NotExists(key) => Some(field(key).is_none()),
            MetadataFilter::And(filters) => {
                all_true(filters.iter().map(|f| f.evaluate_with(field)))
            }
            MetadataFilter::Or(filters) => any_true(filters.iter().map(|f| f.evaluate_with(field))),
            MetadataFilter::Not(filter) => filter.evaluate_with(field).map(|matched| !matched),
        }
    }
}

/// `AND` over conditions that can be unknown.
pub fn all_true(conditions: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    let mut result = Some(true);
    for condition in conditions {
        match condition {
            Some(false) => return Some(false),
            None => result = None,
            Some(true) => {}
        }
    }
    result
}

/// `OR` over conditions that can be unknown.
pub fn any_true(conditions: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    all_true(conditions.map(|condition| condition.map(|matched| !matched))).map(|none| !none)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    #[test]
    fn metadata_values_compare_and_match_by_type() {
        assert!(MetadataValue::from("red database").contains_str("data"));
        assert!(MetadataValue::from("red database").starts_with("red"));
        assert!(MetadataValue::from("red database").ends_with("base"));
        assert!(!MetadataValue::from(42_i64).contains_str("42"));

        assert!(MetadataValue::from(10_i64).matches_eq(&MetadataValue::from(10_i64)));
        assert!(!MetadataValue::from(10_i64).matches_eq(&MetadataValue::from(11_i64)));
        assert_eq!(
            MetadataValue::from(10_i64).compare(&MetadataValue::from(11_i64)),
            Some(Ordering::Less)
        );
        assert_eq!(
            MetadataValue::from(true).compare(&MetadataValue::from("true")),
            None
        );
    }

    #[test]
    fn borrowed_values_compare_like_owned_ones() {
        let values = [
            MetadataValue::from("a"),
            MetadataValue::from("é"),
            MetadataValue::from("5"),
            MetadataValue::from(5_i64),
            MetadataValue::from(i64::MAX),
            MetadataValue::from(5.0_f64),
            MetadataValue::from(-0.0_f64),
            MetadataValue::from(f64::NAN),
            MetadataValue::from(true),
            MetadataValue::from(false),
            MetadataValue::Null,
        ];
        for left in &values {
            let Some(borrowed) = left.borrowed() else {
                assert_eq!(left, &MetadataValue::Null);
                continue;
            };
            for right in &values {
                assert_eq!(
                    borrowed.compare(right),
                    left.compare(right),
                    "{left:?} {right:?}"
                );
            }
        }
    }

    #[test]
    fn metadata_values_convert_to_canonical_keys() {
        assert!(metadata_value_to_canonical_key(&MetadataValue::from("alpha")).is_some());
        assert!(metadata_value_to_canonical_key(&MetadataValue::from(7_i64)).is_some());
        assert!(metadata_value_to_canonical_key(&MetadataValue::from(1.5_f64)).is_some());
        assert!(metadata_value_to_canonical_key(&MetadataValue::from(true)).is_some());
    }

    #[test]
    fn metadata_entry_inserts_gets_keys_and_removes_nulls() {
        let mut entry = MetadataEntry::new();
        assert!(entry.is_empty());

        entry.insert("title", MetadataValue::from("Graph Guide"));
        entry.insert("pages", MetadataValue::from(100_i64));
        entry.insert("score", MetadataValue::from(0.75_f64));
        entry.insert("published", MetadataValue::from(true));

        assert_eq!(entry.get("title"), Some(MetadataValue::from("Graph Guide")));
        assert_eq!(entry.get("pages"), Some(MetadataValue::from(100_i64)));
        assert_eq!(entry.get("score"), Some(MetadataValue::from(0.75_f64)));
        assert_eq!(entry.get("published"), Some(MetadataValue::from(true)));
        assert!(entry.contains_key("title"));
        assert!(!entry.is_empty());

        let mut keys = entry.keys();
        keys.sort();
        assert_eq!(keys, vec!["pages", "published", "score", "title"]);

        entry.insert("title", MetadataValue::Null);
        assert_eq!(entry.get("title"), None);
        assert!(!entry.contains_key("title"));
    }

    #[test]
    fn metadata_filters_cover_comparison_membership_and_strings() {
        let mut entry = MetadataEntry::new();
        entry.insert("title", MetadataValue::from("Graph Guide"));
        entry.insert("pages", MetadataValue::from(100_i64));

        assert!(MetadataFilter::eq("title", "Graph Guide").matches(&entry));
        assert!(!MetadataFilter::eq("title", "Other").matches(&entry));
        assert!(MetadataFilter::ne("title", "Other").matches(&entry));
        assert!(!MetadataFilter::ne("missing", "anything").matches(&entry));

        assert!(MetadataFilter::gt("pages", 99_i64).matches(&entry));
        assert!(MetadataFilter::gte("pages", 100_i64).matches(&entry));
        assert!(MetadataFilter::lt("pages", 101_i64).matches(&entry));
        assert!(MetadataFilter::lte("pages", 100_i64).matches(&entry));
        assert!(!MetadataFilter::gt("missing", 1_i64).matches(&entry));

        assert!(MetadataFilter::In(
            "pages".to_string(),
            vec![MetadataValue::from(1_i64), MetadataValue::from(100_i64)]
        )
        .matches(&entry));
        assert!(MetadataFilter::NotIn(
            "pages".to_string(),
            vec![MetadataValue::from(1_i64), MetadataValue::from(2_i64)]
        )
        .matches(&entry));
        assert!(
            !MetadataFilter::NotIn("missing".to_string(), vec![MetadataValue::from(1_i64)])
                .matches(&entry)
        );

        assert!(MetadataFilter::Contains("title".to_string(), "Guide".to_string()).matches(&entry));
        assert!(
            MetadataFilter::StartsWith("title".to_string(), "Graph".to_string()).matches(&entry)
        );
        assert!(MetadataFilter::EndsWith("title".to_string(), "Guide".to_string()).matches(&entry));
    }

    /// `field` has the value 5 or none.
    #[test]
    fn a_missing_value_makes_a_condition_unknown() {
        use MetadataFilter as F;
        let key = || "k".to_string();
        let five = MetadataValue::from(5_i64);
        let six = MetadataValue::from(6_i64);
        let null = MetadataValue::Null;
        let not = |filter: &F| F::not(filter.clone());
        let ne = F::ne("k", 6_i64);
        let cases = [
            (F::eq("k", 5_i64), Some(true), None),
            (ne.clone(), Some(true), None),
            (not(&ne), Some(false), None),
            (not(&F::eq("k", 6_i64)), Some(true), None),
            (F::gt("k", 6_i64), Some(false), None),
            (not(&F::gt("k", 6_i64)), Some(true), None),
            (F::ne("k", "five"), Some(true), None),
            (F::Eq(key(), null.clone()), None, None),
            (F::Ne(key(), null.clone()), None, None),
            (
                F::In(key(), vec![five.clone(), null.clone()]),
                Some(true),
                None,
            ),
            (F::In(key(), vec![six.clone(), null.clone()]), None, None),
            (
                F::NotIn(key(), vec![five.clone(), null.clone()]),
                Some(false),
                None,
            ),
            (F::NotIn(key(), vec![six.clone(), null]), None, None),
            (F::NotIn(key(), vec![six]), Some(true), None),
            (F::In(key(), vec![]), Some(false), Some(false)),
            (F::NotIn(key(), vec![]), Some(true), Some(true)),
            (F::Contains(key(), "5".into()), Some(false), None),
            (F::Exists(key()), Some(true), Some(false)),
            (F::NotExists(key()), Some(false), Some(true)),
            (
                F::or(vec![ne.clone(), F::NotExists(key())]),
                Some(true),
                Some(true),
            ),
            (F::or(vec![ne.clone(), F::Exists(key())]), Some(true), None),
            (
                F::and(vec![ne.clone(), F::Exists(key())]),
                Some(true),
                Some(false),
            ),
            (F::and(vec![ne, F::NotExists(key())]), Some(false), None),
            (F::and(vec![]), Some(true), Some(true)),
            (F::or(vec![]), Some(false), Some(false)),
        ];
        for (filter, with, without) in cases {
            let evaluate = |value: Option<&MetadataValue>| {
                filter.evaluate_with(&|_| value.and_then(MetadataValue::borrowed))
            };
            assert_eq!(evaluate(Some(&five)), with, "{filter:?}");
            assert_eq!(evaluate(None), without, "{filter:?} without the field");
        }
    }

    #[test]
    fn metadata_filters_cover_existence_and_boolean_composition() {
        let mut entry = MetadataEntry::new();
        entry.insert("title", MetadataValue::from("Graph Guide"));
        entry.insert("pages", MetadataValue::from(100_i64));

        assert!(MetadataFilter::Exists("title".to_string()).matches(&entry));
        assert!(MetadataFilter::NotExists("missing".to_string()).matches(&entry));
        assert!(MetadataFilter::and(vec![
            MetadataFilter::eq("title", "Graph Guide"),
            MetadataFilter::gte("pages", 100_i64),
        ])
        .matches(&entry));
        assert!(MetadataFilter::or(vec![
            MetadataFilter::eq("title", "Other"),
            MetadataFilter::eq("pages", 100_i64),
        ])
        .matches(&entry));
        assert!(MetadataFilter::not(MetadataFilter::eq("title", "Other")).matches(&entry));
    }
}
