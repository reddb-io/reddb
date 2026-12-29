use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::storage::engine::graph_store::GraphStore;
use crate::storage::query::unified::{
    ExecutionError, GraphPath, MatchedEdge, MatchedNode, QueryStats, UnifiedRecord, UnifiedResult,
};
use reddb_rql::modes::gremlin::{
    GremlinParser, GremlinPredicate, GremlinStep, GremlinTraversal, GremlinValue, TraversalSource,
};

#[derive(Debug, Clone)]
pub struct Traverser {
    pub current: TraverserElement,
    pub path: Vec<TraverserElement>,
    pub labels: HashMap<String, TraverserElement>,
    pub bulk: u64,
    pub loops: HashMap<String, u32>,
    pub sack: Option<SackValue>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TraverserElement {
    Node(String),
    Edge {
        from: String,
        edge_label: String,
        to: String,
        weight: f32,
    },
    Value(GremlinValue),
}

impl TraverserElement {
    pub fn as_node_id(&self) -> Option<&str> {
        match self {
            Self::Node(id) => Some(id),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum SackValue {
    Integer(i64),
    Float(f64),
    List(Vec<GremlinValue>),
    Map(HashMap<String, GremlinValue>),
}

pub struct GremlinExecutor {
    graph: Arc<GraphStore>,
}

impl GremlinExecutor {
    pub fn new(graph: Arc<GraphStore>) -> Self {
        Self { graph }
    }

    pub fn execute(&self, query: &str) -> Result<UnifiedResult, ExecutionError> {
        let traversal =
            GremlinParser::parse(query).map_err(|e| ExecutionError::new(e.to_string()))?;
        self.execute_traversal(&traversal)
    }

    pub fn execute_traversal(
        &self,
        traversal: &GremlinTraversal,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut stats = QueryStats::default();

        let mut traversers = Vec::new();

        for step in &traversal.steps {
            match step {
                GremlinStep::V(id_opt) => {
                    if let Some(id) = id_opt {
                        if self.graph.get_node(id).is_some() {
                            traversers.push(Traverser::at_node(id));
                            stats.nodes_scanned += 1;
                        }
                    } else {
                        for node in self.graph.iter_nodes() {
                            stats.nodes_scanned += 1;
                            traversers.push(Traverser::at_node(&node.id));
                        }
                    }
                    break;
                }
                GremlinStep::E(id_opt) => {
                    if let Some(id) = id_opt {
                        if let Some((from, to)) = id.split_once("->") {
                            for (edge_type, target, weight) in self.graph.outgoing_edges(from) {
                                if target == to {
                                    traversers
                                        .push(Traverser::at_edge(from, edge_type, &target, weight));
                                    stats.edges_scanned += 1;
                                }
                            }
                        }
                    } else {
                        for node in self.graph.iter_nodes() {
                            for (edge_type, target, weight) in self.graph.outgoing_edges(&node.id) {
                                stats.edges_scanned += 1;
                                traversers
                                    .push(Traverser::at_edge(&node.id, edge_type, &target, weight));
                            }
                        }
                    }
                    break;
                }
                _ => {}
            }
        }

        if traversers.is_empty() && traversal.source == TraversalSource::Anonymous {}

        let mut found_source = false;
        for step in &traversal.steps {
            if !found_source && matches!(step, GremlinStep::V(_) | GremlinStep::E(_)) {
                found_source = true;
                continue;
            }

            traversers = self.execute_step(traversers, step, &mut stats)?;
            if traversers.is_empty() {
                break;
            }
        }

        self.traversers_to_result(traversers, stats)
    }

    fn execute_step(
        &self,
        traversers: Vec<Traverser>,
        step: &GremlinStep,
        stats: &mut QueryStats,
    ) -> Result<Vec<Traverser>, ExecutionError> {
        let mut result = Vec::new();

        match step {
            GremlinStep::V(_) | GremlinStep::E(_) => {
                result = traversers;
            }

            GremlinStep::Out(label_opt) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        for (edge_type, target, _) in self.graph.outgoing_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_node(&target));
                            }
                        }
                    }
                }
            }
            GremlinStep::In(label_opt) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        for (edge_type, source, _) in self.graph.incoming_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_node(&source));
                            }
                        }
                    }
                }
            }
            GremlinStep::Both(label_opt) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        for (edge_type, target, _) in self.graph.outgoing_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_node(&target));
                            }
                        }
                        for (edge_type, source, _) in self.graph.incoming_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_node(&source));
                            }
                        }
                    }
                }
            }
            GremlinStep::OutE(label_opt) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        for (edge_type, target, weight) in self.graph.outgoing_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_edge(node_id, edge_type, &target, weight));
                            }
                        }
                    }
                }
            }
            GremlinStep::InE(label_opt) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        for (edge_type, source, weight) in self.graph.incoming_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_edge(&source, edge_type, node_id, weight));
                            }
                        }
                    }
                }
            }
            GremlinStep::BothE(label_opt) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        for (edge_type, target, weight) in self.graph.outgoing_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_edge(node_id, edge_type, &target, weight));
                            }
                        }
                        for (edge_type, source, weight) in self.graph.incoming_edges(node_id) {
                            stats.edges_scanned += 1;
                            if self.edge_matches_label(edge_type.as_str(), label_opt.as_deref()) {
                                result.push(t.move_to_edge(&source, edge_type, node_id, weight));
                            }
                        }
                    }
                }
            }
            GremlinStep::OutV => {
                for t in traversers {
                    if let TraverserElement::Edge { from, .. } = &t.current {
                        result.push(t.move_to_node(from));
                    }
                }
            }
            GremlinStep::InV => {
                for t in traversers {
                    if let TraverserElement::Edge { to, .. } = &t.current {
                        result.push(t.move_to_node(to));
                    }
                }
            }
            GremlinStep::BothV => {
                for t in traversers {
                    if let TraverserElement::Edge { from, to, .. } = &t.current {
                        result.push(t.move_to_node(from));
                        result.push(t.move_to_node(to));
                    }
                }
            }
            GremlinStep::OtherV => {
                for t in traversers {
                    if let TraverserElement::Edge { from, to, .. } = &t.current {
                        if let Some(prev) = t.path.last() {
                            if let Some(prev_id) = prev.as_node_id() {
                                if prev_id == from {
                                    result.push(t.move_to_node(to));
                                } else {
                                    result.push(t.move_to_node(from));
                                }
                            }
                        }
                    }
                }
            }

            GremlinStep::Has(key, value_opt) => {
                for t in traversers {
                    if self.check_has(&t, key, value_opt.as_ref(), stats) {
                        result.push(t);
                    }
                }
            }
            GremlinStep::HasNot(key) => {
                for t in traversers {
                    if !self.check_has(&t, key, None, stats) {
                        result.push(t);
                    }
                }
            }
            GremlinStep::HasLabel(label) => {
                for t in traversers {
                    if self.check_has_label(&t, label, stats) {
                        result.push(t);
                    }
                }
            }
            GremlinStep::HasId(id) => {
                for t in traversers {
                    if let Some(node_id) = t.current.as_node_id() {
                        if node_id == id {
                            result.push(t);
                        }
                    }
                }
            }
            GremlinStep::Where(inner) => {
                for t in traversers {
                    let inner_result =
                        self.execute_inner_traversal(vec![t.clone()], inner, stats)?;
                    if !inner_result.is_empty() {
                        result.push(t);
                    }
                }
            }
            GremlinStep::Filter(inner) => {
                for t in traversers {
                    let inner_result =
                        self.execute_inner_traversal(vec![t.clone()], inner, stats)?;
                    if !inner_result.is_empty() {
                        result.push(t);
                    }
                }
            }
            GremlinStep::Dedup => {
                let mut seen = HashSet::new();
                for t in traversers {
                    let key = format!("{:?}", t.current);
                    if seen.insert(key) {
                        result.push(t);
                    }
                }
            }
            GremlinStep::Limit(n) => {
                result = traversers.into_iter().take(*n as usize).collect();
            }
            GremlinStep::Skip(n) => {
                result = traversers.into_iter().skip(*n as usize).collect();
            }
            GremlinStep::Range(from, to) => {
                result = traversers
                    .into_iter()
                    .skip(*from as usize)
                    .take((*to - *from) as usize)
                    .collect();
            }

            GremlinStep::As(label) => {
                for mut t in traversers {
                    t.labels.insert(label.clone(), t.current.clone());
                    result.push(t);
                }
            }
            GremlinStep::Store(_) | GremlinStep::Aggregate(_) => {
                result = traversers;
            }
            GremlinStep::By(_) => {
                result = traversers;
            }

            GremlinStep::Repeat(inner) => {
                result = self.execute_inner_traversal(traversers, inner, stats)?;
            }
            GremlinStep::Times(n) => {
                let _ = n;
                result = traversers;
            }
            GremlinStep::Until(inner) => {
                let _ = inner;
                result = traversers;
            }
            GremlinStep::Emit => {
                result = traversers;
            }
            GremlinStep::Union(branches) => {
                for t in traversers {
                    for branch in branches {
                        result.extend(self.execute_inner_traversal(
                            vec![t.clone()],
                            branch,
                            stats,
                        )?);
                    }
                }
            }
            GremlinStep::Choose(cond, if_branch, else_branch) => {
                for t in traversers {
                    let matches = self.execute_inner_traversal(vec![t.clone()], cond, stats)?;
                    if !matches.is_empty() {
                        result.extend(self.execute_inner_traversal(vec![t], if_branch, stats)?);
                    } else if let Some(else_br) = else_branch {
                        result.extend(self.execute_inner_traversal(vec![t], else_br, stats)?);
                    }
                }
            }
            GremlinStep::Coalesce(branches) => {
                for t in traversers {
                    for branch in branches {
                        let branch_result =
                            self.execute_inner_traversal(vec![t.clone()], branch, stats)?;
                        if !branch_result.is_empty() {
                            result.extend(branch_result);
                            break;
                        }
                    }
                }
            }

            GremlinStep::Id => {
                for t in traversers {
                    if let Some(id) = t.current.as_node_id() {
                        result.push(t.with_value(GremlinValue::String(id.to_string())));
                    }
                }
            }
            GremlinStep::Label => {
                for t in traversers {
                    if let Some(id) = t.current.as_node_id() {
                        if let Some(node) = self.graph.get_node(id) {
                            result.push(t.with_value(GremlinValue::String(node.label.clone())));
                        }
                    }
                }
            }
            GremlinStep::Values(keys) => {
                for t in traversers {
                    for key in keys {
                        if let Some(val) = self.get_property(&t, key) {
                            result.push(t.with_value(GremlinValue::String(val)));
                        }
                    }
                }
            }
            GremlinStep::ValueMap(keys) => {
                let _ = keys;
                for t in traversers {
                    if let Some(id) = t.current.as_node_id() {
                        if let Some(_node) = self.graph.get_node(id) {
                            result.push(t);
                        }
                    }
                }
            }
            GremlinStep::Properties(keys) => {
                for t in traversers {
                    for key in keys {
                        if let Some(val) = self.get_property(&t, key) {
                            result.push(t.with_value(GremlinValue::String(val)));
                        }
                    }
                }
            }
            GremlinStep::Select(labels) => {
                for t in traversers {
                    let mut new_t = t.clone();
                    let selected: HashMap<_, _> = labels
                        .iter()
                        .filter_map(|l| t.labels.get(l).map(|v| (l.clone(), v.clone())))
                        .collect();
                    new_t.labels = selected;
                    result.push(new_t);
                }
            }
            GremlinStep::Project(keys) => {
                let _ = keys;
                result = traversers;
            }
            GremlinStep::Path => {
                result = traversers;
            }
            GremlinStep::SimplePath => {
                for t in traversers {
                    let mut seen = HashSet::new();
                    let is_simple = t
                        .path
                        .iter()
                        .filter_map(|e| e.as_node_id())
                        .all(|id| seen.insert(id.to_string()));
                    if is_simple {
                        result.push(t);
                    }
                }
            }
            GremlinStep::CyclicPath => {
                for t in traversers {
                    let mut seen = HashSet::new();
                    let has_cycle = !t
                        .path
                        .iter()
                        .filter_map(|e| e.as_node_id())
                        .all(|id| seen.insert(id.to_string()));
                    if has_cycle {
                        result.push(t);
                    }
                }
            }

            GremlinStep::Count => {
                let count = traversers.len() as i64;
                let t = Traverser {
                    current: TraverserElement::Value(GremlinValue::Integer(count)),
                    path: Vec::new(),
                    labels: HashMap::new(),
                    bulk: 1,
                    loops: HashMap::new(),
                    sack: None,
                };
                result.push(t);
            }
            GremlinStep::Sum => {
                let sum: f64 = traversers
                    .iter()
                    .filter_map(|t| match &t.current {
                        TraverserElement::Value(GremlinValue::Integer(i)) => Some(*i as f64),
                        TraverserElement::Value(GremlinValue::Float(f)) => Some(*f),
                        _ => None,
                    })
                    .sum();
                result.push(Traverser {
                    current: TraverserElement::Value(GremlinValue::Float(sum)),
                    path: Vec::new(),
                    labels: HashMap::new(),
                    bulk: 1,
                    loops: HashMap::new(),
                    sack: None,
                });
            }
            GremlinStep::Min => {
                let min = traversers
                    .iter()
                    .filter_map(|t| match &t.current {
                        TraverserElement::Value(GremlinValue::Integer(i)) => Some(*i as f64),
                        TraverserElement::Value(GremlinValue::Float(f)) => Some(*f),
                        _ => None,
                    })
                    .fold(f64::INFINITY, |a, b| a.min(b));
                if min.is_finite() {
                    result.push(Traverser {
                        current: TraverserElement::Value(GremlinValue::Float(min)),
                        path: Vec::new(),
                        labels: HashMap::new(),
                        bulk: 1,
                        loops: HashMap::new(),
                        sack: None,
                    });
                }
            }
            GremlinStep::Max => {
                let max = traversers
                    .iter()
                    .filter_map(|t| match &t.current {
                        TraverserElement::Value(GremlinValue::Integer(i)) => Some(*i as f64),
                        TraverserElement::Value(GremlinValue::Float(f)) => Some(*f),
                        _ => None,
                    })
                    .fold(f64::NEG_INFINITY, |a, b| a.max(b));
                if max.is_finite() {
                    result.push(Traverser {
                        current: TraverserElement::Value(GremlinValue::Float(max)),
                        path: Vec::new(),
                        labels: HashMap::new(),
                        bulk: 1,
                        loops: HashMap::new(),
                        sack: None,
                    });
                }
            }
            GremlinStep::Mean => {
                let vals: Vec<f64> = traversers
                    .iter()
                    .filter_map(|t| match &t.current {
                        TraverserElement::Value(GremlinValue::Integer(i)) => Some(*i as f64),
                        TraverserElement::Value(GremlinValue::Float(f)) => Some(*f),
                        _ => None,
                    })
                    .collect();
                if !vals.is_empty() {
                    let mean = vals.iter().sum::<f64>() / vals.len() as f64;
                    result.push(Traverser {
                        current: TraverserElement::Value(GremlinValue::Float(mean)),
                        path: Vec::new(),
                        labels: HashMap::new(),
                        bulk: 1,
                        loops: HashMap::new(),
                        sack: None,
                    });
                }
            }
            GremlinStep::Group => {
                result = traversers;
            }
            GremlinStep::GroupCount => {
                let mut counts: HashMap<String, u64> = HashMap::new();
                for t in &traversers {
                    let val = t.current.as_node_id().unwrap_or("unknown").to_string();
                    *counts.entry(val).or_insert(0) += t.bulk;
                }
                result = traversers;
            }
            GremlinStep::Fold => {
                result = vec![Traverser {
                    current: TraverserElement::Value(
                        GremlinValue::Integer(traversers.len() as i64),
                    ),
                    path: Vec::new(),
                    labels: HashMap::new(),
                    bulk: 1,
                    loops: HashMap::new(),
                    sack: None,
                }];
            }

            GremlinStep::ToList | GremlinStep::ToSet | GremlinStep::Next => {
                result = traversers;
            }
        }

        Ok(result)
    }

    fn execute_inner_traversal(
        &self,
        traversers: Vec<Traverser>,
        inner: &GremlinTraversal,
        stats: &mut QueryStats,
    ) -> Result<Vec<Traverser>, ExecutionError> {
        let mut current = traversers;
        for step in &inner.steps {
            current = self.execute_step(current, step, stats)?;
            if current.is_empty() {
                break;
            }
        }
        Ok(current)
    }

    fn edge_matches_label(&self, edge_label: &str, label: Option<&str>) -> bool {
        match label {
            None => true,
            Some(l) => {
                let edge_str = edge_label.to_lowercase();
                edge_str.contains(&l.to_lowercase())
            }
        }
    }

    fn check_has(
        &self,
        t: &Traverser,
        key: &str,
        value: Option<&GremlinValue>,
        stats: &mut QueryStats,
    ) -> bool {
        if let Some(node_id) = t.current.as_node_id() {
            if let Some(node) = self.graph.get_node(node_id) {
                stats.nodes_scanned += 1;
                match key {
                    "label" | "type" | "nodeType" => {
                        let node_type_str = format!("{:?}", node.node_type);
                        if let Some(val) = value {
                            matches_gremlin_value(&node_type_str, val)
                        } else {
                            true
                        }
                    }
                    "id" => {
                        if let Some(val) = value {
                            matches_gremlin_value(&node.id, val)
                        } else {
                            true
                        }
                    }
                    "name" => {
                        if let Some(val) = value {
                            matches_gremlin_value(&node.label, val)
                        } else {
                            true
                        }
                    }
                    _ => {
                        if let Some(val) = value {
                            match val {
                                GremlinValue::String(s) => node.label.contains(s),
                                _ => false,
                            }
                        } else {
                            node.label.contains(key)
                        }
                    }
                }
            } else {
                false
            }
        } else {
            false
        }
    }

    fn check_has_label(&self, t: &Traverser, label: &str, stats: &mut QueryStats) -> bool {
        if let Some(node_id) = t.current.as_node_id() {
            if let Some(node) = self.graph.get_node(node_id) {
                stats.nodes_scanned += 1;
                let node_type_str = format!("{:?}", node.node_type).to_lowercase();
                node_type_str.contains(&label.to_lowercase())
                    || node.label.to_lowercase().contains(&label.to_lowercase())
            } else {
                false
            }
        } else {
            false
        }
    }

    fn get_property(&self, t: &Traverser, key: &str) -> Option<String> {
        if let Some(node_id) = t.current.as_node_id() {
            if let Some(node) = self.graph.get_node(node_id) {
                match key {
                    "id" => Some(node.id.clone()),
                    "label" | "name" => Some(node.label.clone()),
                    "type" => Some(format!("{:?}", node.node_type)),
                    _ => None,
                }
            } else {
                None
            }
        } else {
            None
        }
    }

    fn traversers_to_result(
        &self,
        traversers: Vec<Traverser>,
        stats: QueryStats,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut result = UnifiedResult::empty();
        result.stats = stats;

        for t in traversers {
            let mut record = UnifiedRecord::new();

            match &t.current {
                TraverserElement::Node(id) => {
                    if let Some(node) = self.graph.get_node(id) {
                        record.set_node("_", MatchedNode::from_stored(&node));
                    }
                }
                TraverserElement::Edge {
                    from,
                    edge_label,
                    to,
                    weight,
                } => {
                    record.set_edge(
                        "_",
                        MatchedEdge::from_tuple(from, edge_label.clone(), to, *weight),
                    );
                }
                TraverserElement::Value(v) => match v {
                    GremlinValue::String(s) => {
                        record.set("_value", reddb_types::Value::text(s.clone()))
                    }
                    GremlinValue::Integer(i) => {
                        record.set("_value", reddb_types::Value::Integer(*i))
                    }
                    GremlinValue::Float(f) => record.set("_value", reddb_types::Value::Float(*f)),
                    GremlinValue::Boolean(b) => {
                        record.set("_value", reddb_types::Value::Boolean(*b))
                    }
                    GremlinValue::Predicate(_) => {}
                },
            }

            for (label, elem) in &t.labels {
                match elem {
                    TraverserElement::Node(id) => {
                        if let Some(node) = self.graph.get_node(id) {
                            record.set_node(label, MatchedNode::from_stored(&node));
                        }
                    }
                    TraverserElement::Edge {
                        from,
                        edge_label,
                        to,
                        weight,
                    } => {
                        record.set_edge(
                            label,
                            MatchedEdge::from_tuple(from, edge_label.clone(), to, *weight),
                        );
                    }
                    _ => {}
                }
            }

            if !t.path.is_empty() {
                let node_ids: Vec<String> = t
                    .path
                    .iter()
                    .filter_map(|elem| elem.as_node_id().map(|s| s.to_string()))
                    .collect();

                if let Some(first_id) = node_ids.first() {
                    let mut path = GraphPath::start(first_id);
                    for id in node_ids.iter().skip(1) {
                        path.nodes.push(id.clone());
                    }
                    record.paths.push(path);
                }
            }

            result.push(record);
        }

        Ok(result)
    }
}

impl Traverser {
    fn at_node(id: &str) -> Self {
        Self {
            current: TraverserElement::Node(id.to_string()),
            path: vec![TraverserElement::Node(id.to_string())],
            labels: HashMap::new(),
            bulk: 1,
            loops: HashMap::new(),
            sack: None,
        }
    }

    fn at_edge(from: &str, edge_label: impl Into<String>, to: &str, weight: f32) -> Self {
        Self {
            current: TraverserElement::Edge {
                from: from.to_string(),
                edge_label: edge_label.into(),
                to: to.to_string(),
                weight,
            },
            path: Vec::new(),
            labels: HashMap::new(),
            bulk: 1,
            loops: HashMap::new(),
            sack: None,
        }
    }

    fn move_to_node(&self, id: &str) -> Self {
        let mut new_path = self.path.clone();
        new_path.push(TraverserElement::Node(id.to_string()));
        Self {
            current: TraverserElement::Node(id.to_string()),
            path: new_path,
            labels: self.labels.clone(),
            bulk: self.bulk,
            loops: self.loops.clone(),
            sack: self.sack.clone(),
        }
    }

    fn move_to_edge(
        &self,
        from: &str,
        edge_label: impl Into<String>,
        to: &str,
        weight: f32,
    ) -> Self {
        let edge_label = edge_label.into();
        let mut new_path = self.path.clone();
        new_path.push(TraverserElement::Edge {
            from: from.to_string(),
            edge_label: edge_label.clone(),
            to: to.to_string(),
            weight,
        });
        Self {
            current: TraverserElement::Edge {
                from: from.to_string(),
                edge_label,
                to: to.to_string(),
                weight,
            },
            path: new_path,
            labels: self.labels.clone(),
            bulk: self.bulk,
            loops: self.loops.clone(),
            sack: self.sack.clone(),
        }
    }

    fn with_value(&self, value: GremlinValue) -> Self {
        Self {
            current: TraverserElement::Value(value),
            path: self.path.clone(),
            labels: self.labels.clone(),
            bulk: self.bulk,
            loops: self.loops.clone(),
            sack: self.sack.clone(),
        }
    }
}

fn matches_gremlin_value(s: &str, value: &GremlinValue) -> bool {
    match value {
        GremlinValue::String(v) => {
            s.to_lowercase() == v.to_lowercase() || s.to_lowercase().contains(&v.to_lowercase())
        }
        GremlinValue::Integer(i) => s.parse::<i64>().map(|n| n == *i).unwrap_or(false),
        GremlinValue::Float(f) => s
            .parse::<f64>()
            .map(|n| (n - *f).abs() < 0.0001)
            .unwrap_or(false),
        GremlinValue::Boolean(b) => s.parse::<bool>().map(|n| n == *b).unwrap_or(false),
        GremlinValue::Predicate(pred) => evaluate_predicate(s, pred),
    }
}

fn evaluate_predicate(s: &str, pred: &GremlinPredicate) -> bool {
    match pred {
        GremlinPredicate::Eq(v) => matches_gremlin_value(s, v),
        GremlinPredicate::Neq(v) => !matches_gremlin_value(s, v),
        GremlinPredicate::Lt(v) => compare_values(s, v, |a, b| a < b),
        GremlinPredicate::Lte(v) => compare_values(s, v, |a, b| a <= b),
        GremlinPredicate::Gt(v) => compare_values(s, v, |a, b| a > b),
        GremlinPredicate::Gte(v) => compare_values(s, v, |a, b| a >= b),
        GremlinPredicate::Between(a, b) => {
            compare_values(s, a, |x, y| x >= y) && compare_values(s, b, |x, y| x <= y)
        }
        GremlinPredicate::Inside(a, b) => {
            compare_values(s, a, |x, y| x > y) && compare_values(s, b, |x, y| x < y)
        }
        GremlinPredicate::Outside(a, b) => {
            compare_values(s, a, |x, y| x < y) || compare_values(s, b, |x, y| x > y)
        }
        GremlinPredicate::Within(vals) => vals.iter().any(|v| matches_gremlin_value(s, v)),
        GremlinPredicate::Without(vals) => !vals.iter().any(|v| matches_gremlin_value(s, v)),
        GremlinPredicate::StartingWith(prefix) => s.starts_with(prefix),
        GremlinPredicate::EndingWith(suffix) => s.ends_with(suffix),
        GremlinPredicate::Containing(substring) => s.contains(substring),
        GremlinPredicate::Regex(pattern) => s.contains(pattern),
    }
}

fn compare_values<F>(s: &str, v: &GremlinValue, f: F) -> bool
where
    F: Fn(f64, f64) -> bool,
{
    match v {
        GremlinValue::Integer(i) => s.parse::<f64>().map(|n| f(n, *i as f64)).unwrap_or(false),
        GremlinValue::Float(fl) => s.parse::<f64>().map(|n| f(n, *fl)).unwrap_or(false),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::query::test_support::service_graph;

    fn create_test_graph() -> Arc<GraphStore> {
        service_graph()
    }

    #[test]
    fn test_gremlin_v() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor.execute("g.V()").unwrap();
        assert_eq!(result.records.len(), 4);
    }

    #[test]
    fn test_gremlin_v_out() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor.execute("g.V('host:10.0.0.1').out()").unwrap();
        assert_eq!(result.records.len(), 3);
    }

    #[test]
    fn test_gremlin_has_label() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor.execute("g.V().hasLabel('Host')").unwrap();
        assert_eq!(result.records.len(), 2);
    }

    #[test]
    fn test_gremlin_limit() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor.execute("g.V().limit(2)").unwrap();
        assert_eq!(result.records.len(), 2);
    }

    #[test]
    fn test_gremlin_count() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor.execute("g.V().count()").unwrap();
        assert_eq!(result.records.len(), 1);
    }

    #[test]
    fn test_gremlin_path() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor
            .execute("g.V('host:10.0.0.1').out().path()")
            .unwrap();
        assert_eq!(result.records.len(), 3);
    }

    #[test]
    fn test_gremlin_as_select() {
        let graph = create_test_graph();
        let executor = GremlinExecutor::new(graph);

        let result = executor
            .execute("g.V('host:10.0.0.1').as('a').out().as('b').select('a', 'b')")
            .unwrap();
        assert_eq!(result.records.len(), 3);
    }
}
