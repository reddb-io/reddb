//! 3-way JSON merge used by `VCS.merge`, `cherry_pick`, and `revert`.
//!
//! Given `base` (LCA), `ours` (current HEAD content), and `theirs` (commit
//! being merged in), produces either a cleanly merged value or a list of
//! conflicting paths. Pure data logic, no storage dependencies — unit
//! testable in isolation.
//!
//! Semantics per node:
//! - equal on both sides             → take it
//! - one side equals base            → take the other
//! - both objects                    → recurse per key union
//! - both arrays                     → length-aware element merge
//! - primitives diverge both ways    → conflict
//! - type mismatch across sides      → conflict

use crate::json::{Map, Value};

/// Dot-path into a JSON value, with `[idx]` for array indices.
/// Example: `user.roles[2].name`. Used to report conflict locations.
pub type JsonPath = String;

#[derive(Debug, Clone)]
pub struct MergeConflict {
    pub path: JsonPath,
    pub base: Value,
    pub ours: Value,
    pub theirs: Value,
}

#[derive(Debug, Clone)]
pub struct MergeResult {
    /// Best-effort merged value. Conflicting positions fall back to
    /// `ours` so callers can still persist a coherent document.
    pub merged: Value,
    pub conflicts: Vec<MergeConflict>,
}

impl MergeResult {
    pub fn is_clean(&self) -> bool {
        self.conflicts.is_empty()
    }
}

/// Run a 3-way merge. Returns merged value + conflict list.
pub fn three_way_merge(base: &Value, ours: &Value, theirs: &Value) -> MergeResult {
    let mut conflicts = Vec::new();
    let merged = merge_at(base, ours, theirs, "", &mut conflicts);
    MergeResult { merged, conflicts }
}

fn merge_at(
    base: &Value,
    ours: &Value,
    theirs: &Value,
    path: &str,
    conflicts: &mut Vec<MergeConflict>,
) -> Value {
    if ours == theirs {
        return ours.clone();
    }
    if ours == base {
        return theirs.clone();
    }
    if theirs == base {
        return ours.clone();
    }

    match (ours, theirs) {
        (Value::Object(o), Value::Object(t)) => {
            let empty = Map::new();
            let b = match base {
                Value::Object(m) => m,
                _ => &empty,
            };
            merge_objects(b, o, t, path, conflicts)
        }
        (Value::Array(o), Value::Array(t)) => {
            let empty: Vec<Value> = Vec::new();
            let b: &Vec<Value> = match base {
                Value::Array(a) => a,
                _ => &empty,
            };
            merge_arrays(b, o, t, path, conflicts)
        }
        _ => {
            conflicts.push(MergeConflict {
                path: path.to_string(),
                base: base.clone(),
                ours: ours.clone(),
                theirs: theirs.clone(),
            });
            ours.clone()
        }
    }
}

fn merge_objects(
    base: &Map<String, Value>,
    ours: &Map<String, Value>,
    theirs: &Map<String, Value>,
    path: &str,
    conflicts: &mut Vec<MergeConflict>,
) -> Value {
    let mut out = Map::new();
    let null = Value::Null;

    let mut keys: Vec<&str> = Vec::new();
    for k in ours.keys() {
        keys.push(k.as_str());
    }
    for k in theirs.keys() {
        if !ours.contains_key(k) {
            keys.push(k.as_str());
        }
    }
    for k in base.keys() {
        if !ours.contains_key(k) && !theirs.contains_key(k) {
            keys.push(k.as_str());
        }
    }

    for k in keys {
        let b = base.get(k).unwrap_or(&null);
        let o = ours.get(k).unwrap_or(&null);
        let t = theirs.get(k).unwrap_or(&null);

        let child_path = if path.is_empty() {
            k.to_string()
        } else {
            format!("{path}.{k}")
        };

        // Both sides deleted (absent + base had it).
        let ours_deleted = !ours.contains_key(k) && base.contains_key(k);
        let theirs_deleted = !theirs.contains_key(k) && base.contains_key(k);

        if ours_deleted && theirs_deleted {
            continue; // both removed — honour the removal
        }
        if ours_deleted && t == b {
            continue; // we removed, they left untouched
        }
        if theirs_deleted && o == b {
            continue; // they removed, we left untouched
        }
        if ours_deleted && t != b {
            // we removed, they modified — conflict
            conflicts.push(MergeConflict {
                path: child_path,
                base: b.clone(),
                ours: Value::Null,
                theirs: t.clone(),
            });
            out.insert(k.to_string(), t.clone());
            continue;
        }
        if theirs_deleted && o != b {
            // they removed, we modified — conflict, keep ours
            conflicts.push(MergeConflict {
                path: child_path,
                base: b.clone(),
                ours: o.clone(),
                theirs: Value::Null,
            });
            out.insert(k.to_string(), o.clone());
            continue;
        }

        let merged = merge_at(b, o, t, &child_path, conflicts);
        out.insert(k.to_string(), merged);
    }

    Value::Object(out)
}

/// Array merge: length-aware. If lengths match, element-wise recursive.
/// If they differ, the side that extended the array from base wins;
/// if both extended differently, whole-array conflict.
fn merge_arrays(
    base: &[Value],
    ours: &[Value],
    theirs: &[Value],
    path: &str,
    conflicts: &mut Vec<MergeConflict>,
) -> Value {
    // Fast path: exactly one side changed length vs base.
    let ours_same_len = ours.len() == base.len();
    let theirs_same_len = theirs.len() == base.len();

    if ours_same_len && theirs_same_len {
        // Both kept the length — element-wise 3-way.
        let mut out = Vec::with_capacity(ours.len());
        for i in 0..ours.len() {
            let child = format!("{path}[{i}]");
            out.push(merge_at(&base[i], &ours[i], &theirs[i], &child, conflicts));
        }
        return Value::Array(out);
    }

    if theirs_same_len && !ours_same_len {
        // Only we changed length — take ours.
        return Value::Array(ours.to_vec());
    }
    if ours_same_len && !theirs_same_len {
        // Only they changed length — take theirs.
        return Value::Array(theirs.to_vec());
    }

    // Both changed length differently — whole-array conflict, keep ours.
    conflicts.push(MergeConflict {
        path: path.to_string(),
        base: Value::Array(base.to_vec()),
        ours: Value::Array(ours.to_vec()),
        theirs: Value::Array(theirs.to_vec()),
    });
    Value::Array(ours.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::json;

    #[test]
    fn clean_merge_cases() {
        let cases = [
            (
                "identical",
                json!({"a": 1}),
                json!({"a": 1}),
                json!({"a": 1}),
                json!({"a": 1}),
            ),
            (
                "one_sided_ours",
                json!({"a": 1}),
                json!({"a": 2}),
                json!({"a": 1}),
                json!({"a": 2}),
            ),
            (
                "one_sided_theirs",
                json!({"a": 1}),
                json!({"a": 1}),
                json!({"a": 9}),
                json!({"a": 9}),
            ),
            (
                "disjoint_object",
                json!({"a": 1, "b": 2}),
                json!({"a": 10, "b": 2}),
                json!({"a": 1, "b": 20}),
                json!({"a": 10, "b": 20}),
            ),
            (
                "nested_disjoint",
                json!({"user": json!({"name": "a", "age": 30})}),
                json!({"user": json!({"name": "b", "age": 30})}),
                json!({"user": json!({"name": "a", "age": 31})}),
                json!({"user": json!({"name": "b", "age": 31})}),
            ),
            (
                "both_added_equal",
                json!({}),
                json!({"x": 1}),
                json!({"x": 1}),
                json!({"x": 1}),
            ),
            (
                "array_elementwise_disjoint",
                json!([1, 2, 3]),
                json!([10, 2, 3]),
                json!([1, 2, 30]),
                json!([10, 2, 30]),
            ),
            (
                "array_one_sided_len",
                json!([1, 2]),
                json!([1, 2, 3]),
                json!([1, 2]),
                json!([1, 2, 3]),
            ),
            (
                "deletion_both_sides",
                json!({"a": 1, "b": 2}),
                json!({"a": 1}),
                json!({"a": 1}),
                json!({"a": 1}),
            ),
        ];
        for (label, base, ours, theirs, expected) in cases {
            let r = three_way_merge(&base, &ours, &theirs);
            assert!(r.is_clean(), "{label} should merge cleanly");
            assert_eq!(r.merged, expected, "{label} merged mismatch");
        }
    }

    #[test]
    fn conflict_merge_cases() {
        let cases: [(&str, Value, Value, Value, Option<&str>); 6] = [
            (
                "object_value",
                json!({"a": 1}),
                json!({"a": 2}),
                json!({"a": 3}),
                Some("a"),
            ),
            (
                "both_added_diff",
                json!({}),
                json!({"x": 1}),
                json!({"x": 2}),
                Some("x"),
            ),
            (
                "array_element",
                json!([1]),
                json!([2]),
                json!([3]),
                Some("[0]"),
            ),
            (
                "array_both_extended",
                json!([1]),
                json!([1, 2]),
                json!([1, 3]),
                None,
            ),
            (
                "deletion_vs_mod",
                json!({"a": 1, "b": 2}),
                json!({"a": 1}),
                json!({"a": 1, "b": 99}),
                Some("b"),
            ),
            (
                "type_mismatch",
                json!(null),
                json!({"a": 1}),
                json!([1, 2]),
                None,
            ),
        ];
        for (label, base, ours, theirs, expected_path) in cases {
            let r = three_way_merge(&base, &ours, &theirs);
            assert_eq!(r.conflicts.len(), 1, "{label} expected 1 conflict");
            if let Some(path) = expected_path {
                assert_eq!(r.conflicts[0].path, path, "{label} conflict path mismatch");
            }
        }
    }
}
