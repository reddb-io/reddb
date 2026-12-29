use std::collections::HashMap;

use super::super::graph_store::GraphStore;

pub(crate) struct UnionFind {
    parent: HashMap<String, String>,
    rank: HashMap<String, usize>,
}

impl UnionFind {
    pub fn new() -> Self {
        Self {
            parent: HashMap::new(),
            rank: HashMap::new(),
        }
    }

    pub fn make_set(&mut self, x: &str) {
        if let std::collections::hash_map::Entry::Vacant(slot) = self.parent.entry(x.to_string()) {
            slot.insert(x.to_string());
            self.rank.insert(x.to_string(), 0);
        }
    }

    pub fn find(&mut self, x: &str) -> String {
        let parent = self.parent.get(x).cloned().unwrap_or_else(|| x.to_string());
        if parent != x {
            let root = self.find(&parent);
            self.parent.insert(x.to_string(), root.clone());
            root
        } else {
            x.to_string()
        }
    }

    pub fn union(&mut self, x: &str, y: &str) {
        let root_x = self.find(x);
        let root_y = self.find(y);

        if root_x == root_y {
            return;
        }

        let rank_x = *self.rank.get(&root_x).unwrap_or(&0);
        let rank_y = *self.rank.get(&root_y).unwrap_or(&0);

        if rank_x < rank_y {
            self.parent.insert(root_x, root_y);
        } else if rank_x > rank_y {
            self.parent.insert(root_y, root_x);
        } else {
            self.parent.insert(root_y, root_x.clone());
            self.rank.insert(root_x, rank_x + 1);
        }
    }
}

pub struct ConnectedComponents;

#[derive(Debug, Clone)]
pub struct Component {
    pub id: String,
    pub nodes: Vec<String>,
    pub size: usize,
}

#[derive(Debug, Clone)]
pub struct ComponentsResult {
    pub components: Vec<Component>,
    pub count: usize,
}

impl ComponentsResult {
    pub fn largest(&self) -> Option<&Component> {
        self.components.first()
    }

    pub fn filter_by_size(&self, min_size: usize) -> Vec<&Component> {
        self.components
            .iter()
            .filter(|c| c.size >= min_size)
            .collect()
    }

    pub fn component_of(&self, node_id: &str) -> Option<&Component> {
        self.components
            .iter()
            .find(|c| c.nodes.contains(&node_id.to_string()))
    }
}

impl ConnectedComponents {
    pub fn find(graph: &GraphStore) -> ComponentsResult {
        let mut uf = UnionFind::new();

        for node in graph.iter_nodes() {
            uf.make_set(&node.id);
        }

        for node in graph.iter_nodes() {
            for (_, target, _) in graph.outgoing_edges(&node.id) {
                uf.union(&node.id, &target);
            }
        }

        let mut groups: HashMap<String, Vec<String>> = HashMap::new();
        for node in graph.iter_nodes() {
            let root = uf.find(&node.id);
            groups.entry(root).or_default().push(node.id.clone());
        }

        let mut components: Vec<Component> = groups
            .into_iter()
            .map(|(id, nodes)| {
                let size = nodes.len();
                Component { id, nodes, size }
            })
            .collect();

        components.sort_by_key(|b| std::cmp::Reverse(b.size));

        let count = components.len();
        ComponentsResult { components, count }
    }
}
