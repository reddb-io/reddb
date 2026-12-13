//! Dependency graph resolution for native migrations.
//!
//! Pure logic — no runtime, no I/O. Input is a list of migration names and
//! their dependency edges; output is a topologically-sorted application order
//! or a `CycleError` naming the involved migrations.

use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Debug, PartialEq, Eq)]
pub struct CycleError {
    pub involved: Vec<String>,
}

impl std::fmt::Display for CycleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "dependency cycle detected among: {}",
            self.involved.join(", ")
        )
    }
}

/// Sort `migrations` in topological order given `edges` (migration → depends_on).
///
/// Returns `Err(CycleError)` if a cycle exists.
/// Migrations not present in `edges` are treated as having no dependencies.
pub fn topological_sort(
    migrations: &[String],
    edges: &[(String, String)],
) -> Result<Vec<String>, CycleError> {
    // Build adjacency: node → nodes that depend on it (reverse for Kahn).
    // in_degree: node → count of dependencies not yet satisfied.
    let node_set: HashSet<&str> = migrations.iter().map(|s| s.as_str()).collect();

    let mut in_degree: HashMap<&str, usize> =
        migrations.iter().map(|s| (s.as_str(), 0usize)).collect();

    // dependents[dep] = list of migrations that depend on dep
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();

    for (migration, dep) in edges {
        // Only consider edges where both nodes are in our migration set.
        if !node_set.contains(migration.as_str()) || !node_set.contains(dep.as_str()) {
            continue;
        }
        *in_degree.entry(migration.as_str()).or_insert(0) += 1;
        dependents
            .entry(dep.as_str())
            .or_default()
            .push(migration.as_str());
    }

    // Kahn's algorithm
    let mut queue: VecDeque<&str> = in_degree
        .iter()
        .filter(|(_, &deg)| deg == 0)
        .map(|(&name, _)| name)
        .collect();

    // Deterministic order within same in-degree level
    let mut queue_vec: Vec<&str> = queue.drain(..).collect();
    queue_vec.sort();
    queue.extend(queue_vec);

    let mut sorted: Vec<String> = Vec::with_capacity(migrations.len());

    while let Some(node) = queue.pop_front() {
        sorted.push(node.to_string());
        if let Some(deps) = dependents.get(node) {
            let mut next: Vec<&str> = Vec::new();
            for &dependent in deps {
                let deg = in_degree.entry(dependent).or_insert(0);
                *deg = deg.saturating_sub(1);
                if *deg == 0 {
                    next.push(dependent);
                }
            }
            next.sort();
            queue.extend(next);
        }
    }

    if sorted.len() != migrations.len() {
        // Cycle: find involved nodes (those still with in_degree > 0)
        let mut involved: Vec<String> = in_degree
            .iter()
            .filter(|(_, &deg)| deg > 0)
            .map(|(&name, _)| name.to_string())
            .collect();
        involved.sort();
        return Err(CycleError { involved });
    }

    Ok(sorted)
}

/// Check whether adding edge `from → to` would create a cycle in the existing
/// graph. Returns the cycle path if detected.
///
/// Uses DFS reachability: a cycle exists iff `from` is reachable from `to`
/// through existing edges.
pub fn would_create_cycle(existing_edges: &[(String, String)], from: &str, to: &str) -> bool {
    // Build adjacency: node → its dependencies
    let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
    for (m, dep) in existing_edges {
        adj.entry(m.as_str()).or_default().push(dep.as_str());
    }

    // Check if `from` is reachable from `to` (meaning adding from→to creates a cycle)
    let mut visited: HashSet<&str> = HashSet::new();
    let mut stack = vec![to];
    while let Some(node) = stack.pop() {
        if node == from {
            return true;
        }
        if visited.insert(node) {
            if let Some(deps) = adj.get(node) {
                stack.extend(deps.iter().copied());
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(xs: &[&str]) -> Vec<String> {
        xs.iter().map(|s| (*s).to_string()).collect()
    }

    fn edges(xs: &[(&str, &str)]) -> Vec<(String, String)> {
        xs.iter()
            .map(|(a, b)| ((*a).to_string(), (*b).to_string()))
            .collect()
    }

    #[test]
    fn topological_sort_orders_chains_independent_and_multi_root_dags() {
        assert_eq!(
            topological_sort(&names(&["c", "b", "a"]), &edges(&[("b", "a"), ("c", "b")])).unwrap(),
            vec!["a", "b", "c"]
        );
        assert_eq!(
            topological_sort(&names(&["z", "a", "m"]), &[]).unwrap(),
            vec!["a", "m", "z"]
        );
        let dag = topological_sort(
            &names(&["a", "b", "c", "d"]),
            &edges(&[("c", "a"), ("c", "b"), ("d", "c")]),
        )
        .unwrap();
        let pos = |name: &str| dag.iter().position(|x| x == name).unwrap();
        assert!(pos("a") < pos("c") && pos("b") < pos("c") && pos("c") < pos("d"));
    }

    #[test]
    fn cycle_detection_handles_multi_node_self_and_incremental_edges() {
        let err = topological_sort(
            &names(&["a", "b", "c"]),
            &edges(&[("a", "b"), ("b", "c"), ("c", "a")]),
        )
        .unwrap_err();
        for n in ["a", "b", "c"] {
            assert!(err.involved.iter().any(|x| x == n));
        }

        let self_err = topological_sort(&names(&["a"]), &edges(&[("a", "a")])).unwrap_err();
        assert!(self_err.involved.iter().any(|x| x == "a"));

        assert!(would_create_cycle(
            &edges(&[("a", "b"), ("b", "c")]),
            "c",
            "a"
        ));
        assert!(!would_create_cycle(&edges(&[("b", "a")]), "c", "b"));
    }
}
