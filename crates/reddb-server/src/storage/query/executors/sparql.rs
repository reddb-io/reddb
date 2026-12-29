use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::storage::engine::graph_store::GraphStore;
use crate::storage::query::unified::{
    ExecutionError, MatchedEdge, MatchedNode, QueryStats, UnifiedRecord, UnifiedResult,
};
use reddb_rql::ast::CompareOp;
use reddb_rql::modes::sparql::{
    SparqlFilter, SparqlParser, SparqlQuery, SparqlTerm, TriplePattern,
};
use reddb_types::Value;

#[derive(Debug, Clone, Default)]
pub struct Binding {
    values: HashMap<String, BoundValue>,
    parent: Option<Box<Binding>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundValue {
    Node(String),
    Edge(String, String, String),
    Literal(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
}

impl BoundValue {
    pub fn as_node_id(&self) -> Option<&str> {
        match self {
            Self::Node(id) => Some(id),
            _ => None,
        }
    }

    pub fn to_string_value(&self) -> String {
        match self {
            Self::Node(id) => id.clone(),
            Self::Edge(from, etype, to) => format!("{}--{}-->{}", from, etype, to),
            Self::Literal(s) => s.clone(),
            Self::Integer(i) => i.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Boolean(b) => b.to_string(),
        }
    }
}

impl Binding {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_parent(parent: Binding) -> Self {
        Self {
            values: HashMap::new(),
            parent: Some(Box::new(parent)),
        }
    }

    pub fn bind(&mut self, var: &str, value: BoundValue) {
        let var_name = var.strip_prefix('?').unwrap_or(var);
        self.values.insert(var_name.to_string(), value);
    }

    pub fn get(&self, var: &str) -> Option<&BoundValue> {
        let var_name = var.strip_prefix('?').unwrap_or(var);
        self.values
            .get(var_name)
            .or_else(|| self.parent.as_ref().and_then(|p| p.get(var_name)))
    }

    pub fn contains(&self, var: &str) -> bool {
        self.get(var).is_some()
    }

    pub fn merge(&self, other: &Binding) -> Option<Binding> {
        let mut result = self.clone();
        for (var, value) in &other.values {
            if let Some(existing) = result.get(var) {
                if existing != value {
                    return None;
                }
            } else {
                result.bind(var, value.clone());
            }
        }
        Some(result)
    }

    pub fn vars(&self) -> Vec<String> {
        let mut vars: HashSet<_> = self.values.keys().cloned().collect();
        if let Some(ref parent) = self.parent {
            for v in parent.vars() {
                vars.insert(v);
            }
        }
        vars.into_iter().collect()
    }
}

pub struct SparqlExecutor {
    graph: Arc<GraphStore>,
}

impl SparqlExecutor {
    pub fn new(graph: Arc<GraphStore>) -> Self {
        Self { graph }
    }

    pub fn execute(&self, query: &str) -> Result<UnifiedResult, ExecutionError> {
        let parsed = SparqlParser::parse(query).map_err(|e| ExecutionError::new(e.to_string()))?;
        self.execute_query(&parsed)
    }

    pub fn execute_query(&self, query: &SparqlQuery) -> Result<UnifiedResult, ExecutionError> {
        let mut stats = QueryStats::default();

        let initial = vec![Binding::new()];

        let mut bindings = self.execute_patterns(&query.where_patterns, initial, &mut stats)?;

        for filter in &query.filters {
            bindings = self.apply_filter(bindings, filter)?;
        }

        for optional in &query.optionals {
            bindings = self.execute_optional(bindings, optional, &mut stats)?;
        }

        if let Some(limit) = query.limit {
            bindings.truncate(limit as usize);
        }

        self.project_results(&query.select, bindings, stats)
    }

    fn execute_patterns(
        &self,
        patterns: &[TriplePattern],
        bindings: Vec<Binding>,
        stats: &mut QueryStats,
    ) -> Result<Vec<Binding>, ExecutionError> {
        let mut current = bindings;

        for pattern in patterns {
            current = self.match_pattern(pattern, current, stats)?;
            if current.is_empty() {
                break;
            }
        }

        Ok(current)
    }

    fn match_pattern(
        &self,
        pattern: &TriplePattern,
        bindings: Vec<Binding>,
        stats: &mut QueryStats,
    ) -> Result<Vec<Binding>, ExecutionError> {
        let mut results = Vec::new();

        for binding in bindings {
            let subjects = self.resolve_term(&pattern.subject, &binding, stats);

            for subject in subjects {
                let subject_id = match &subject {
                    BoundValue::Node(id) => id.clone(),
                    BoundValue::Literal(s) => s.clone(),
                    _ => continue,
                };

                for (edge_type, target, _weight) in self.graph.outgoing_edges(&subject_id) {
                    stats.edges_scanned += 1;

                    if !self.predicate_matches(&pattern.predicate, edge_type.as_str(), &binding) {
                        continue;
                    }

                    let object_value = self.resolve_object(&pattern.object, &binding, &target);
                    if object_value.is_none() {
                        continue;
                    }

                    let mut new_binding = binding.clone();

                    if let SparqlTerm::Variable(var) = &pattern.subject {
                        new_binding.bind(var, subject.clone());
                    }

                    if let SparqlTerm::Variable(var) = &pattern.predicate {
                        new_binding.bind(var, BoundValue::Literal(format!("{:?}", edge_type)));
                    }

                    if let SparqlTerm::Variable(var) = &pattern.object {
                        if let Some(obj) = object_value {
                            new_binding.bind(var, obj);
                        }
                    }

                    results.push(new_binding);
                }

                if self.is_type_predicate(&pattern.predicate) {
                    if let Some(node) = self.graph.get_node(&subject_id) {
                        stats.nodes_scanned += 1;
                        let node_type_str = format!("{:?}", node.node_type);

                        if self.object_matches_type(&pattern.object, &node_type_str, &binding) {
                            let mut new_binding = binding.clone();

                            if let SparqlTerm::Variable(var) = &pattern.subject {
                                new_binding.bind(var, BoundValue::Node(subject_id.clone()));
                            }
                            if let SparqlTerm::Variable(var) = &pattern.object {
                                new_binding.bind(var, BoundValue::Literal(node_type_str));
                            }

                            results.push(new_binding);
                        }
                    }
                }
            }
        }

        Ok(results)
    }

    fn resolve_term(
        &self,
        term: &SparqlTerm,
        binding: &Binding,
        stats: &mut QueryStats,
    ) -> Vec<BoundValue> {
        match term {
            SparqlTerm::Variable(var) => {
                if let Some(value) = binding.get(var) {
                    return vec![value.clone()];
                }
                self.graph
                    .iter_nodes()
                    .map(|n| {
                        stats.nodes_scanned += 1;
                        BoundValue::Node(n.id.clone())
                    })
                    .collect()
            }
            SparqlTerm::PrefixedName(prefix, local) => {
                let id = if prefix.is_empty() {
                    local.clone()
                } else {
                    format!("{}:{}", prefix, local)
                };
                vec![BoundValue::Node(id)]
            }
            SparqlTerm::Iri(iri) => {
                let id = iri
                    .rsplit('/')
                    .next()
                    .or_else(|| iri.rsplit('#').next())
                    .unwrap_or(iri);
                vec![BoundValue::Node(id.to_string())]
            }
            SparqlTerm::Literal(lit) => {
                vec![BoundValue::Literal(lit.clone())]
            }
            SparqlTerm::TypedLiteral(lit, _datatype) => {
                vec![BoundValue::Literal(lit.clone())]
            }
            SparqlTerm::Number(n) => {
                vec![BoundValue::Float(*n)]
            }
            SparqlTerm::Boolean(b) => {
                vec![BoundValue::Boolean(*b)]
            }
            SparqlTerm::A => {
                vec![BoundValue::Literal("rdf:type".to_string())]
            }
        }
    }

    fn predicate_matches(
        &self,
        predicate: &SparqlTerm,
        edge_label: &str,
        binding: &Binding,
    ) -> bool {
        match predicate {
            SparqlTerm::Variable(var) => {
                if let Some(bound) = binding.get(var) {
                    let bound_str = bound.to_string_value().to_lowercase();
                    let edge_str = edge_label.to_lowercase();
                    return bound_str == edge_str || edge_str.contains(&bound_str);
                }
                true
            }
            SparqlTerm::PrefixedName(_, local) => {
                let pred_clean = local.to_lowercase();
                let edge_str = edge_label.to_lowercase();
                edge_str == pred_clean
                    || edge_str.contains(&pred_clean)
                    || self.predicate_alias_matches(&pred_clean, edge_label)
            }
            SparqlTerm::Iri(iri) => {
                let local = iri
                    .rsplit('/')
                    .next()
                    .or_else(|| iri.rsplit('#').next())
                    .unwrap_or(iri);
                let pred_clean = local.to_lowercase();
                let edge_str = edge_label.to_lowercase();
                edge_str == pred_clean
                    || edge_str.contains(&pred_clean)
                    || self.predicate_alias_matches(&pred_clean, edge_label)
            }
            SparqlTerm::A => false,
            _ => false,
        }
    }

    fn predicate_alias_matches(&self, predicate: &str, edge_label: &str) -> bool {
        matches!(
            (predicate, edge_label),
            ("hasservice" | "has_service" | "service", "has_service")
                | ("connectsto" | "connects_to" | "connects", "connects_to")
                | ("hasuser" | "has_user", "has_user")
                | ("usestech" | "uses_tech" | "uses", "uses_tech")
                | ("authaccess" | "auth_access", "auth_access")
                | ("hasendpoint" | "has_endpoint", "has_endpoint")
                | (
                    "hascert" | "has_cert" | "hascertificate" | "has_certificate",
                    "has_cert"
                )
                | ("contains" | "has_subdomain" | "hassubdomain", "contains")
                | (
                    "affectedby"
                        | "affected_by"
                        | "hasvulnerability"
                        | "has_vuln"
                        | "vulnerable_to",
                    "affected_by"
                )
                | (
                    "relatedto" | "related_to" | "memberof" | "member_of",
                    "related_to"
                )
        )
    }

    fn is_type_predicate(&self, predicate: &SparqlTerm) -> bool {
        match predicate {
            SparqlTerm::A => true,
            SparqlTerm::PrefixedName(_prefix, local) => local == "type",
            SparqlTerm::Iri(iri) => iri.ends_with("type") || iri.ends_with("#type"),
            _ => false,
        }
    }

    fn object_matches_type(&self, object: &SparqlTerm, node_type: &str, binding: &Binding) -> bool {
        match object {
            SparqlTerm::Variable(var) => {
                if let Some(bound) = binding.get(var) {
                    bound.to_string_value().to_lowercase() == node_type.to_lowercase()
                } else {
                    true
                }
            }
            SparqlTerm::PrefixedName(_, local) => {
                node_type.to_lowercase() == local.to_lowercase()
                    || node_type.to_lowercase().contains(&local.to_lowercase())
            }
            SparqlTerm::Iri(iri) => {
                let local = iri
                    .rsplit('/')
                    .next()
                    .or_else(|| iri.rsplit('#').next())
                    .unwrap_or(iri);
                node_type.to_lowercase() == local.to_lowercase()
                    || node_type.to_lowercase().contains(&local.to_lowercase())
            }
            SparqlTerm::Literal(lit) => {
                node_type.to_lowercase() == lit.to_lowercase()
                    || node_type.to_lowercase().contains(&lit.to_lowercase())
            }
            _ => false,
        }
    }

    fn resolve_object(
        &self,
        object: &SparqlTerm,
        binding: &Binding,
        target: &str,
    ) -> Option<BoundValue> {
        match object {
            SparqlTerm::Variable(var) => {
                if let Some(bound) = binding.get(var) {
                    if bound.as_node_id() == Some(target) {
                        return Some(bound.clone());
                    }
                    return None;
                }
                Some(BoundValue::Node(target.to_string()))
            }
            SparqlTerm::PrefixedName(_, local) => {
                if target == local || target.ends_with(local) || target.contains(local) {
                    Some(BoundValue::Node(target.to_string()))
                } else {
                    None
                }
            }
            SparqlTerm::Iri(iri) => {
                let id = iri
                    .rsplit('/')
                    .next()
                    .or_else(|| iri.rsplit('#').next())
                    .unwrap_or(iri);
                if target == id || target.ends_with(id) || target.contains(id) {
                    Some(BoundValue::Node(target.to_string()))
                } else {
                    None
                }
            }
            SparqlTerm::Literal(_) | SparqlTerm::TypedLiteral(_, _) => None,
            _ => None,
        }
    }

    fn apply_filter(
        &self,
        bindings: Vec<Binding>,
        filter: &SparqlFilter,
    ) -> Result<Vec<Binding>, ExecutionError> {
        Ok(bindings
            .into_iter()
            .filter(|b| self.evaluate_filter(filter, b))
            .collect())
    }

    fn evaluate_filter(&self, filter: &SparqlFilter, binding: &Binding) -> bool {
        match filter {
            SparqlFilter::Compare(var, op, term) => {
                if let Some(bound) = binding.get(var) {
                    let bound_str = bound.to_string_value();
                    let term_str = self.term_to_string(term);

                    match op {
                        CompareOp::Eq => bound_str.to_lowercase() == term_str.to_lowercase(),
                        CompareOp::Ne => bound_str.to_lowercase() != term_str.to_lowercase(),
                        CompareOp::Lt => self.compare_numeric(&bound_str, &term_str, |a, b| a < b),
                        CompareOp::Le => self.compare_numeric(&bound_str, &term_str, |a, b| a <= b),
                        CompareOp::Gt => self.compare_numeric(&bound_str, &term_str, |a, b| a > b),
                        CompareOp::Ge => self.compare_numeric(&bound_str, &term_str, |a, b| a >= b),
                    }
                } else {
                    false
                }
            }
            SparqlFilter::Regex(var, pattern, _flags) => {
                if let Some(value) = binding.get(var) {
                    let s = value.to_string_value();
                    s.contains(pattern)
                } else {
                    false
                }
            }
            SparqlFilter::Bound(var) => binding.contains(var),
            SparqlFilter::NotBound(var) => !binding.contains(var),
            SparqlFilter::IsIri(var) => binding
                .get(var)
                .map(|v| matches!(v, BoundValue::Node(_)))
                .unwrap_or(false),
            SparqlFilter::IsLiteral(var) => binding
                .get(var)
                .map(|v| !matches!(v, BoundValue::Node(_)))
                .unwrap_or(false),
            SparqlFilter::Contains(var, substring) => {
                if let Some(value) = binding.get(var) {
                    value.to_string_value().contains(substring)
                } else {
                    false
                }
            }
            SparqlFilter::StrStarts(var, prefix) => {
                if let Some(value) = binding.get(var) {
                    value.to_string_value().starts_with(prefix)
                } else {
                    false
                }
            }
            SparqlFilter::StrEnds(var, suffix) => {
                if let Some(value) = binding.get(var) {
                    value.to_string_value().ends_with(suffix)
                } else {
                    false
                }
            }
            SparqlFilter::And(left, right) => {
                self.evaluate_filter(left, binding) && self.evaluate_filter(right, binding)
            }
            SparqlFilter::Or(left, right) => {
                self.evaluate_filter(left, binding) || self.evaluate_filter(right, binding)
            }
            SparqlFilter::Not(inner) => !self.evaluate_filter(inner, binding),
        }
    }

    fn term_to_string(&self, term: &SparqlTerm) -> String {
        match term {
            SparqlTerm::Variable(v) => format!("?{}", v),
            SparqlTerm::PrefixedName(p, l) => {
                if p.is_empty() {
                    l.clone()
                } else {
                    format!("{}:{}", p, l)
                }
            }
            SparqlTerm::Iri(iri) => iri.clone(),
            SparqlTerm::Literal(lit) => lit.clone(),
            SparqlTerm::TypedLiteral(lit, _) => lit.clone(),
            SparqlTerm::Number(n) => n.to_string(),
            SparqlTerm::Boolean(b) => b.to_string(),
            SparqlTerm::A => "rdf:type".to_string(),
        }
    }

    fn compare_numeric<F>(&self, a: &str, b: &str, f: F) -> bool
    where
        F: Fn(f64, f64) -> bool,
    {
        let a_num: f64 = a.parse().unwrap_or(0.0);
        let b_num: f64 = b.parse().unwrap_or(0.0);
        f(a_num, b_num)
    }

    fn execute_optional(
        &self,
        bindings: Vec<Binding>,
        optional_patterns: &[TriplePattern],
        stats: &mut QueryStats,
    ) -> Result<Vec<Binding>, ExecutionError> {
        let mut results = Vec::new();

        for binding in bindings {
            let optional_matches =
                self.execute_patterns(optional_patterns, vec![binding.clone()], stats)?;

            if optional_matches.is_empty() {
                results.push(binding);
            } else {
                results.extend(optional_matches);
            }
        }

        Ok(results)
    }

    fn project_results(
        &self,
        select: &[String],
        bindings: Vec<Binding>,
        stats: QueryStats,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut result = UnifiedResult::empty();
        result.stats = stats;

        let columns: Vec<String> = if select.is_empty() || select.iter().any(|s| s == "*") {
            if let Some(first) = bindings.first() {
                first.vars()
            } else {
                Vec::new()
            }
        } else {
            select
                .iter()
                .map(|s| s.strip_prefix('?').unwrap_or(s).to_string())
                .collect()
        };
        result.columns = columns.clone();

        for binding in bindings {
            let mut record = UnifiedRecord::new();

            for col in &columns {
                if let Some(value) = binding.get(col) {
                    match value {
                        BoundValue::Node(id) => {
                            if let Some(node) = self.graph.get_node(id) {
                                record.set_node(col, MatchedNode::from_stored(&node));
                            }
                            record.set(col, Value::text(id.clone()));
                        }
                        BoundValue::Edge(from, etype, to) => {
                            record.set_edge(
                                col,
                                MatchedEdge::from_tuple(from, etype.clone(), to, 1.0),
                            );
                            record.set(col, Value::text(format!("{}->{}({})", from, to, etype)));
                        }
                        BoundValue::Literal(s) => {
                            record.set(col, Value::text(s.clone()));
                        }
                        BoundValue::Integer(i) => {
                            record.set(col, Value::Integer(*i));
                        }
                        BoundValue::Float(f) => {
                            record.set(col, Value::Float(*f));
                        }
                        BoundValue::Boolean(b) => {
                            record.set(col, Value::Boolean(*b));
                        }
                    }
                }
            }

            result.push(record);
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::query::test_support::service_graph_with_user;

    fn create_test_graph() -> Arc<GraphStore> {
        service_graph_with_user()
    }

    #[test]
    fn test_simple_pattern() {
        let graph = create_test_graph();
        let executor = SparqlExecutor::new(graph);

        let result = executor
            .execute("SELECT ?s WHERE { ?s :hasService ?o }")
            .unwrap();
        assert!(!result.is_empty());
    }

    #[test]
    fn test_type_pattern() {
        let graph = create_test_graph();
        let executor = SparqlExecutor::new(graph);

        let result = executor.execute("SELECT ?h WHERE { ?h a :Host }").unwrap();
        assert_eq!(result.records.len(), 2);
    }

    #[test]
    fn test_binding() {
        let mut binding = Binding::new();
        binding.bind("?x", BoundValue::Node("test".to_string()));

        assert!(binding.contains("?x"));
        assert!(binding.contains("x"));
        assert_eq!(binding.get("x").unwrap().as_node_id(), Some("test"));
    }

    #[test]
    fn test_optional() {
        let graph = create_test_graph();
        let executor = SparqlExecutor::new(graph);

        let result = executor
            .execute("SELECT ?h ?u WHERE { ?h a :Host } OPTIONAL { ?h :hasUser ?u }")
            .unwrap();
        assert_eq!(result.records.len(), 2);
    }
}
