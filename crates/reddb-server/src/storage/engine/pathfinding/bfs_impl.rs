use super::*;

impl BFS {
    /// Find shortest path (by hop count) from source to target
    pub fn shortest_path(graph: &GraphStore, source: &str, target: &str) -> ShortestPathResult {
        if source == target {
            return ShortestPathResult {
                path: Some(Path::start(source)),
                nodes_visited: 1,
            };
        }

        let mut previous: HashMap<String, Option<(String, String, f64)>> = HashMap::new();
        let mut queue = VecDeque::from([source.to_string()]);
        let mut nodes_visited = 0;
        previous.insert(source.to_string(), None);

        while let Some(current) = queue.pop_front() {
            nodes_visited += 1;
            let current_weight = previous[&current]
                .as_ref()
                .map_or(0.0, |(_, _, weight)| *weight);

            for (edge_type, neighbor, weight) in graph.outgoing_edges(&current) {
                if let std::collections::hash_map::Entry::Vacant(slot) = previous.entry(neighbor) {
                    let is_target = slot.key() == target;
                    if !is_target {
                        queue.push_back(slot.key().clone());
                    }
                    let total_weight = current_weight + f64::from(weight);
                    slot.insert(Some((current.clone(), edge_type, total_weight)));

                    if is_target {
                        let mut path = Path::start(target);
                        path.total_weight = total_weight;
                        let mut vertex = target;
                        while let Some((parent, edge_type, _)) = &previous[vertex] {
                            path.nodes.push(parent.clone());
                            path.edge_types.push(edge_type.clone());
                            vertex = parent;
                        }
                        path.nodes.reverse();
                        path.edge_types.reverse();
                        return ShortestPathResult {
                            path: Some(path),
                            nodes_visited,
                        };
                    }
                }
            }
        }
        ShortestPathResult {
            path: None,
            nodes_visited,
        }
    }

    /// Find all nodes reachable from source within max_depth hops
    pub fn reachable(graph: &GraphStore, source: &str, max_depth: usize) -> Vec<(String, usize)> {
        let mut visited: HashMap<String, usize> = HashMap::new();
        let mut queue: VecDeque<(String, usize)> = VecDeque::new();

        queue.push_back((source.to_string(), 0));
        visited.insert(source.to_string(), 0);

        while let Some((current, depth)) = queue.pop_front() {
            if depth >= max_depth {
                continue;
            }

            for (_, neighbor, _) in graph.outgoing_edges(&current) {
                // Single hash lookup: enqueue only on first visit.
                if let std::collections::hash_map::Entry::Vacant(slot) = visited.entry(neighbor) {
                    let next_depth = depth + 1;
                    queue.push_back((slot.key().clone(), next_depth));
                    slot.insert(next_depth);
                }
            }
        }

        let mut result: Vec<_> = visited.into_iter().collect();
        result.sort_by_key(|(_, depth)| *depth);
        result
    }

    /// BFS traversal returning all nodes in BFS order
    pub fn traverse(graph: &GraphStore, source: &str) -> Vec<String> {
        let mut visited: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        let mut result: Vec<String> = Vec::new();

        queue.push_back(source.to_string());
        visited.insert(source.to_string());

        while let Some(current) = queue.pop_front() {
            result.push(current.clone());

            for (_, neighbor, _) in graph.outgoing_edges(&current) {
                if !visited.contains(&neighbor) {
                    visited.insert(neighbor.clone());
                    queue.push_back(neighbor);
                }
            }
        }

        result
    }
}
