use crate::ast::{
    CompareOp, EdgeDirection, EdgePattern, FieldRef, Filter, GraphPattern, GraphQuery, NodePattern,
    Projection, QueryExpr,
};
use reddb_types::types::Value;
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct SparqlError {
    pub message: String,
    pub position: usize,
}

impl std::fmt::Display for SparqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SPARQL error at {}: {}", self.position, self.message)
    }
}

impl std::error::Error for SparqlError {}

#[derive(Debug, Clone)]
pub struct SparqlQuery {
    pub prefixes: HashMap<String, String>,
    pub select: Vec<String>,
    pub distinct: bool,
    pub where_patterns: Vec<TriplePattern>,
    pub filters: Vec<SparqlFilter>,
    pub optionals: Vec<Vec<TriplePattern>>,
    pub order_by: Vec<(String, bool)>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct TriplePattern {
    pub subject: SparqlTerm,
    pub predicate: SparqlTerm,
    pub object: SparqlTerm,
}

#[derive(Debug, Clone)]
pub enum SparqlTerm {
    Variable(String),
    PrefixedName(String, String),
    Iri(String),
    Literal(String),
    TypedLiteral(String, String),
    Number(f64),
    Boolean(bool),
    A,
}

#[derive(Debug, Clone)]
pub enum SparqlFilter {
    Compare(String, CompareOp, SparqlTerm),
    Regex(String, String, Option<String>),
    Bound(String),
    NotBound(String),
    IsIri(String),
    IsLiteral(String),
    Contains(String, String),
    StrStarts(String, String),
    StrEnds(String, String),
    And(Box<SparqlFilter>, Box<SparqlFilter>),
    Or(Box<SparqlFilter>, Box<SparqlFilter>),
    Not(Box<SparqlFilter>),
}

pub struct SparqlParser<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> SparqlParser<'a> {
    pub fn new(input: &'a str) -> Self {
        Self { input, pos: 0 }
    }

    pub fn parse(input: &str) -> Result<SparqlQuery, SparqlError> {
        let mut parser = SparqlParser::new(input);
        parser.parse_query()
    }

    fn parse_query(&mut self) -> Result<SparqlQuery, SparqlError> {
        let mut query = SparqlQuery {
            prefixes: HashMap::new(),
            select: Vec::new(),
            distinct: false,
            where_patterns: Vec::new(),
            filters: Vec::new(),
            optionals: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };

        while self.peek_keyword("PREFIX") {
            self.consume_keyword("PREFIX")?;
            let prefix = self.parse_prefix_name()?;
            self.expect(':')?;
            let iri = self.parse_iri()?;
            query.prefixes.insert(prefix, iri);
        }

        self.consume_keyword("SELECT")?;

        if self.peek_keyword("DISTINCT") {
            self.consume_keyword("DISTINCT")?;
            query.distinct = true;
        }

        if self.consume_if("*") {
            query.select.push("*".to_string());
        } else {
            loop {
                self.skip_whitespace();
                if self.peek() != Some('?') && self.peek() != Some('$') {
                    break;
                }
                let var = self.parse_variable()?;
                query.select.push(var);
            }
        }

        self.consume_keyword("WHERE")?;
        self.expect('{')?;

        self.parse_where_body(&mut query)?;

        self.expect('}')?;

        while !self.is_at_end() {
            self.skip_whitespace();

            if self.peek_keyword("ORDER") {
                self.consume_keyword("ORDER")?;
                self.consume_keyword("BY")?;

                loop {
                    self.skip_whitespace();
                    let ascending = if self.peek_keyword("DESC") {
                        self.consume_keyword("DESC")?;
                        self.expect('(')?;
                        let var = self.parse_variable()?;
                        self.expect(')')?;
                        query.order_by.push((var, false));
                        false
                    } else if self.peek_keyword("ASC") {
                        self.consume_keyword("ASC")?;
                        self.expect('(')?;
                        let var = self.parse_variable()?;
                        self.expect(')')?;
                        query.order_by.push((var, true));
                        true
                    } else if self.peek() == Some('?') || self.peek() == Some('$') {
                        let var = self.parse_variable()?;
                        query.order_by.push((var, true));
                        true
                    } else {
                        break;
                    };
                    let _ = ascending;
                }
            } else if self.peek_keyword("FILTER") {
                self.consume_keyword("FILTER")?;
                let filter = self.parse_filter()?;
                query.filters.push(filter);
            } else if self.peek_keyword("LIMIT") {
                self.consume_keyword("LIMIT")?;
                query.limit = Some(self.parse_integer()? as u64);
            } else if self.peek_keyword("OFFSET") {
                self.consume_keyword("OFFSET")?;
                query.offset = Some(self.parse_integer()? as u64);
            } else {
                break;
            }
        }

        Ok(query)
    }

    fn parse_where_body(&mut self, query: &mut SparqlQuery) -> Result<(), SparqlError> {
        loop {
            self.skip_whitespace();

            if self.peek() == Some('}') {
                break;
            }

            if self.peek_keyword("OPTIONAL") {
                self.consume_keyword("OPTIONAL")?;
                self.expect('{')?;
                let mut optional_patterns = Vec::new();
                self.parse_patterns(&mut optional_patterns)?;
                self.expect('}')?;
                query.optionals.push(optional_patterns);
                continue;
            }

            if self.peek_keyword("FILTER") {
                self.consume_keyword("FILTER")?;
                let filter = self.parse_filter()?;
                query.filters.push(filter);
                continue;
            }

            let start = self.pos;
            if let Ok(pattern) = self.parse_triple_pattern() {
                if self.pos == start {
                    break;
                }
                query.where_patterns.push(pattern);

                self.skip_whitespace();
                self.consume_if(".");
            } else {
                break;
            }
        }

        Ok(())
    }

    fn parse_patterns(&mut self, patterns: &mut Vec<TriplePattern>) -> Result<(), SparqlError> {
        loop {
            self.skip_whitespace();

            if self.peek() == Some('}') {
                break;
            }

            let start = self.pos;
            if let Ok(pattern) = self.parse_triple_pattern() {
                if self.pos == start {
                    break;
                }
                patterns.push(pattern);
                self.skip_whitespace();
                self.consume_if(".");
            } else {
                break;
            }
        }
        Ok(())
    }

    fn parse_triple_pattern(&mut self) -> Result<TriplePattern, SparqlError> {
        self.skip_whitespace();
        let subject = self.parse_term()?;

        self.skip_whitespace();
        let predicate = self.parse_term()?;

        self.skip_whitespace();
        let object = self.parse_term()?;

        Ok(TriplePattern {
            subject,
            predicate,
            object,
        })
    }

    fn parse_term(&mut self) -> Result<SparqlTerm, SparqlError> {
        self.skip_whitespace();

        if self.peek() == Some('?') || self.peek() == Some('$') {
            return Ok(SparqlTerm::Variable(self.parse_variable()?));
        }

        if self.peek() == Some('<') {
            return Ok(SparqlTerm::Iri(self.parse_iri()?));
        }

        if self.peek() == Some('"') || self.peek() == Some('\'') {
            let lit = self.parse_string()?;

            self.skip_whitespace();
            if self.consume_if("^^") {
                let datatype = self.parse_term()?;
                if let SparqlTerm::Iri(dt) | SparqlTerm::PrefixedName(_, dt) = &datatype {
                    return Ok(SparqlTerm::TypedLiteral(lit, dt.clone()));
                }
            }

            return Ok(SparqlTerm::Literal(lit));
        }

        if self
            .peek()
            .map(|c| c.is_ascii_digit() || c == '-' || c == '+')
            .unwrap_or(false)
        {
            return Ok(SparqlTerm::Number(self.parse_number()?));
        }

        if self.peek_keyword("true") {
            self.consume_keyword("true")?;
            return Ok(SparqlTerm::Boolean(true));
        }
        if self.peek_keyword("false") {
            self.consume_keyword("false")?;
            return Ok(SparqlTerm::Boolean(false));
        }

        if self.peek() == Some('a') {
            let next = self.input.get(self.pos + 1..self.pos + 2);
            if next
                .map(|s| {
                    s.chars()
                        .next()
                        .map(|c| !c.is_alphanumeric())
                        .unwrap_or(true)
                })
                .unwrap_or(true)
            {
                self.pos += 1;
                return Ok(SparqlTerm::A);
            }
        }

        let prefix = self.parse_prefix_name()?;
        if self.consume_if(":") {
            let local = self.parse_local_name()?;
            return Ok(SparqlTerm::PrefixedName(prefix, local));
        }

        if prefix.is_empty() {
            return Err(self.error("Expected term"));
        }
        Ok(SparqlTerm::PrefixedName(String::new(), prefix))
    }

    fn parse_filter(&mut self) -> Result<SparqlFilter, SparqlError> {
        self.skip_whitespace();
        self.expect('(')?;
        let filter = self.parse_filter_expr()?;
        self.expect(')')?;
        Ok(filter)
    }

    fn parse_filter_expr(&mut self) -> Result<SparqlFilter, SparqlError> {
        self.skip_whitespace();

        if self.peek() == Some('!') {
            self.pos += 1;
            let inner = self.parse_filter_expr()?;
            return Ok(SparqlFilter::Not(Box::new(inner)));
        }

        if self.peek_keyword("BOUND") {
            self.consume_keyword("BOUND")?;
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(')')?;
            return Ok(SparqlFilter::Bound(var));
        }

        if self.peek_keyword("isIRI") || self.peek_keyword("isURI") {
            self.skip_identifier();
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(')')?;
            return Ok(SparqlFilter::IsIri(var));
        }

        if self.peek_keyword("isLiteral") {
            self.consume_keyword("isLiteral")?;
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(')')?;
            return Ok(SparqlFilter::IsLiteral(var));
        }

        if self.peek_keyword("CONTAINS") {
            self.consume_keyword("CONTAINS")?;
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(',')?;
            let pattern = self.parse_string()?;
            self.expect(')')?;
            return Ok(SparqlFilter::Contains(var, pattern));
        }

        if self.peek_keyword("STRSTARTS") {
            self.consume_keyword("STRSTARTS")?;
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(',')?;
            let pattern = self.parse_string()?;
            self.expect(')')?;
            return Ok(SparqlFilter::StrStarts(var, pattern));
        }

        if self.peek_keyword("STRENDS") {
            self.consume_keyword("STRENDS")?;
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(',')?;
            let pattern = self.parse_string()?;
            self.expect(')')?;
            return Ok(SparqlFilter::StrEnds(var, pattern));
        }

        if self.peek_keyword("REGEX") {
            self.consume_keyword("REGEX")?;
            self.expect('(')?;
            let var = self.parse_variable()?;
            self.expect(',')?;
            let pattern = self.parse_string()?;
            let flags = if self.consume_if(",") {
                Some(self.parse_string()?)
            } else {
                None
            };
            self.expect(')')?;
            return Ok(SparqlFilter::Regex(var, pattern, flags));
        }

        if self.peek() == Some('?') || self.peek() == Some('$') {
            let var = self.parse_variable()?;
            self.skip_whitespace();

            let op = if self.consume_if("=") {
                CompareOp::Eq
            } else if self.consume_if("!=") {
                CompareOp::Ne
            } else if self.consume_if("<=") {
                CompareOp::Le
            } else if self.consume_if(">=") {
                CompareOp::Ge
            } else if self.consume_if("<") {
                CompareOp::Lt
            } else if self.consume_if(">") {
                CompareOp::Gt
            } else {
                return Err(self.error("Expected comparison operator"));
            };

            self.skip_whitespace();
            let value = self.parse_term()?;

            return Ok(SparqlFilter::Compare(var, op, value));
        }

        Err(self.error("Invalid filter expression"))
    }

    fn skip_whitespace(&mut self) {
        while let Some(c) = self.peek() {
            if c.is_whitespace() {
                self.pos += c.len_utf8();
            } else if c == '#' {
                while let Some(c) = self.peek() {
                    self.pos += c.len_utf8();
                    if c == '\n' {
                        break;
                    }
                }
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<char> {
        self.input.get(self.pos..)?.chars().next()
    }

    fn is_at_end(&self) -> bool {
        self.pos >= self.input.len()
    }

    fn consume_if(&mut self, s: &str) -> bool {
        self.skip_whitespace();
        if self.input[self.pos..].starts_with(s) {
            self.pos += s.len();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, c: char) -> Result<(), SparqlError> {
        self.skip_whitespace();
        if self.peek() == Some(c) {
            self.pos += c.len_utf8();
            Ok(())
        } else {
            Err(self.error(&format!("Expected '{}', found {:?}", c, self.peek())))
        }
    }

    fn peek_keyword(&self, keyword: &str) -> bool {
        let remaining = &self.input[self.pos..].trim_start();
        match remaining.get(..keyword.len()) {
            Some(word) => {
                word.eq_ignore_ascii_case(keyword)
                    && remaining
                        .chars()
                        .nth(keyword.len())
                        .map(|c| !c.is_alphanumeric())
                        .unwrap_or(true)
            }
            None => false,
        }
    }

    fn consume_keyword(&mut self, keyword: &str) -> Result<(), SparqlError> {
        self.skip_whitespace();
        if self.peek_keyword(keyword) {
            self.pos += self.input[self.pos..].len() - self.input[self.pos..].trim_start().len();
            self.pos += keyword.len();
            Ok(())
        } else {
            Err(self.error(&format!("Expected keyword '{}'", keyword)))
        }
    }

    fn skip_identifier(&mut self) {
        while let Some(c) = self.peek() {
            if c.is_alphanumeric() || c == '_' {
                self.pos += c.len_utf8();
            } else {
                break;
            }
        }
    }

    fn parse_variable(&mut self) -> Result<String, SparqlError> {
        self.skip_whitespace();
        if self.peek() != Some('?') && self.peek() != Some('$') {
            return Err(self.error("Expected variable starting with ? or $"));
        }
        self.pos += 1;

        let start = self.pos;
        while let Some(c) = self.peek() {
            if c.is_alphanumeric() || c == '_' {
                self.pos += c.len_utf8();
            } else {
                break;
            }
        }

        Ok(self.input[start..self.pos].to_string())
    }

    fn parse_prefix_name(&mut self) -> Result<String, SparqlError> {
        self.skip_whitespace();
        let start = self.pos;
        while let Some(c) = self.peek() {
            if c.is_alphanumeric() || c == '_' || c == '-' {
                self.pos += c.len_utf8();
            } else {
                break;
            }
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn parse_local_name(&mut self) -> Result<String, SparqlError> {
        let start = self.pos;
        while let Some(c) = self.peek() {
            if c.is_alphanumeric() || c == '_' || c == '-' || c == '.' {
                self.pos += c.len_utf8();
            } else {
                break;
            }
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn parse_iri(&mut self) -> Result<String, SparqlError> {
        self.skip_whitespace();
        self.expect('<')?;
        let start = self.pos;
        while let Some(c) = self.peek() {
            if c == '>' {
                let iri = self.input[start..self.pos].to_string();
                self.pos += 1;
                return Ok(iri);
            }
            self.pos += c.len_utf8();
        }
        Err(self.error("Unterminated IRI"))
    }

    fn parse_string(&mut self) -> Result<String, SparqlError> {
        self.skip_whitespace();
        let quote = self.peek();
        if quote != Some('"') && quote != Some('\'') {
            return Err(self.error("Expected string"));
        }
        self.pos += 1;

        let start = self.pos;
        while let Some(c) = self.peek() {
            if Some(c) == quote {
                let s = self.input[start..self.pos].to_string();
                self.pos += 1;
                return Ok(s);
            }
            self.pos += c.len_utf8();
            if c == '\\' {
                if let Some(escaped) = self.peek() {
                    self.pos += escaped.len_utf8();
                }
            }
        }
        Err(self.error("Unterminated string"))
    }

    fn parse_integer(&mut self) -> Result<i64, SparqlError> {
        self.skip_whitespace();
        let start = self.pos;
        if self.peek() == Some('-') || self.peek() == Some('+') {
            self.pos += 1;
        }
        while let Some(c) = self.peek() {
            if c.is_ascii_digit() {
                self.pos += 1;
            } else {
                break;
            }
        }
        let s = &self.input[start..self.pos];
        s.parse()
            .map_err(|_| self.error(&format!("Invalid integer: {}", s)))
    }

    fn parse_number(&mut self) -> Result<f64, SparqlError> {
        self.skip_whitespace();
        let start = self.pos;
        if self.peek() == Some('-') || self.peek() == Some('+') {
            self.pos += 1;
        }
        while let Some(c) = self.peek() {
            if c.is_ascii_digit() || c == '.' || c == 'e' || c == 'E' {
                self.pos += 1;
            } else {
                break;
            }
        }
        let s = &self.input[start..self.pos];
        s.parse()
            .map_err(|_| self.error(&format!("Invalid number: {}", s)))
    }

    fn error(&self, message: &str) -> SparqlError {
        SparqlError {
            message: message.to_string(),
            position: self.pos,
        }
    }
}

impl SparqlQuery {
    pub fn to_query_expr(&self) -> QueryExpr {
        let mut nodes: Vec<NodePattern> = Vec::new();
        let mut edges: Vec<EdgePattern> = Vec::new();
        let mut filters: Vec<Filter> = Vec::new();
        let mut var_to_alias: HashMap<String, String> = HashMap::new();
        let mut alias_counter = 0;

        let mut get_alias = |var: &str| -> String {
            if let Some(alias) = var_to_alias.get(var) {
                alias.clone()
            } else {
                let alias = format!("n{}", alias_counter);
                alias_counter += 1;
                var_to_alias.insert(var.to_string(), alias.clone());
                nodes.push(NodePattern {
                    alias: alias.clone(),
                    node_label: None,
                    properties: Vec::new(),
                });
                alias
            }
        };

        for pattern in &self.where_patterns {
            let subject_alias = match &pattern.subject {
                SparqlTerm::Variable(v) => get_alias(v),
                _ => continue,
            };

            let predicate_label = match &pattern.predicate {
                SparqlTerm::PrefixedName(_, local) => Some(local.clone()),
                SparqlTerm::A => Some("type".to_string()),
                SparqlTerm::Iri(iri) => iri
                    .rsplit('/')
                    .next()
                    .or_else(|| iri.rsplit('#').next())
                    .map(|s| s.to_string()),
                _ => None,
            };

            let edge_label = predicate_label.as_ref().map(|l| {
                let lower = l.to_lowercase();
                match lower.as_str() {
                    "hasservice" => "has_service".to_string(),
                    "hasendpoint" => "has_endpoint".to_string(),
                    "usestech" => "uses_tech".to_string(),
                    "authaccess" => "auth_access".to_string(),
                    "affectedby" => "affected_by".to_string(),
                    "connectsto" => "connects_to".to_string(),
                    "relatedto" => "related_to".to_string(),
                    "hasuser" => "has_user".to_string(),
                    "hascert" => "has_cert".to_string(),
                    _ => lower,
                }
            });

            match &pattern.object {
                SparqlTerm::Variable(v) => {
                    let object_alias = get_alias(v);
                    edges.push(EdgePattern {
                        alias: None,
                        from: subject_alias.clone(),
                        to: object_alias,
                        edge_label,
                        direction: EdgeDirection::Outgoing,
                        min_hops: 1,
                        max_hops: 1,
                    });
                }
                SparqlTerm::Literal(lit) | SparqlTerm::TypedLiteral(lit, _) => {
                    if let Some(pred) = predicate_label {
                        filters.push(Filter::Compare {
                            field: FieldRef::NodeProperty {
                                alias: subject_alias.clone(),
                                property: pred,
                            },
                            op: CompareOp::Eq,
                            value: Value::text(lit.clone()),
                        });
                    }
                }
                _ => {}
            }
        }

        for filter in &self.filters {
            if let Some(f) = convert_sparql_filter(filter) {
                filters.push(f);
            }
        }

        let projections = if self.select.contains(&"*".to_string()) {
            nodes
                .iter()
                .map(|n| {
                    Projection::from_field(FieldRef::NodeId {
                        alias: n.alias.clone(),
                    })
                })
                .collect()
        } else {
            self.select
                .iter()
                .filter_map(|v| {
                    var_to_alias.get(v).map(|alias| {
                        Projection::from_field(FieldRef::NodeId {
                            alias: alias.clone(),
                        })
                    })
                })
                .collect()
        };

        let combined_filter = if filters.is_empty() {
            None
        } else {
            let mut iter = filters.into_iter();
            let first = iter.next().unwrap();
            Some(iter.fold(first, |acc, f| Filter::And(Box::new(acc), Box::new(f))))
        };

        QueryExpr::Graph(GraphQuery {
            alias: None,
            pattern: GraphPattern { nodes, edges },
            filter: combined_filter,
            return_: projections,
            limit: self.limit,
        })
    }
}

fn convert_sparql_filter(filter: &SparqlFilter) -> Option<Filter> {
    let var_to_field = |var: &str| -> FieldRef {
        let clean = var.trim_start_matches('?');
        FieldRef::NodeProperty {
            alias: clean.to_string(),
            property: "value".to_string(),
        }
    };

    match filter {
        SparqlFilter::Compare(var, op, term) => {
            let value = match term {
                SparqlTerm::Literal(s) => Value::text(s.clone()),
                SparqlTerm::Number(n) => Value::Float(*n),
                SparqlTerm::Boolean(b) => Value::Boolean(*b),
                _ => return None,
            };
            Some(Filter::Compare {
                field: var_to_field(var),
                op: *op,
                value,
            })
        }
        SparqlFilter::Bound(var) => Some(Filter::IsNotNull(var_to_field(var))),
        SparqlFilter::NotBound(var) => Some(Filter::IsNull(var_to_field(var))),
        SparqlFilter::Contains(var, pattern) => Some(Filter::Like {
            field: var_to_field(var),
            pattern: format!("%{}%", pattern),
        }),
        SparqlFilter::StrStarts(var, prefix) => Some(Filter::StartsWith {
            field: var_to_field(var),
            prefix: prefix.clone(),
        }),
        SparqlFilter::StrEnds(var, suffix) => Some(Filter::EndsWith {
            field: var_to_field(var),
            suffix: suffix.clone(),
        }),
        SparqlFilter::And(a, b) => {
            let fa = convert_sparql_filter(a)?;
            let fb = convert_sparql_filter(b)?;
            Some(Filter::And(Box::new(fa), Box::new(fb)))
        }
        SparqlFilter::Or(a, b) => {
            let fa = convert_sparql_filter(a)?;
            let fb = convert_sparql_filter(b)?;
            Some(Filter::Or(Box::new(fa), Box::new(fb)))
        }
        SparqlFilter::Not(inner) => {
            let fi = convert_sparql_filter(inner)?;
            Some(Filter::Not(Box::new(fi)))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multibyte_input_never_panics_the_keyword_matcher() {
        for pad in 0..24 {
            for wide in ["é", "日", "😀"] {
                let input = format!("{}{wide}llo", "a".repeat(pad));
                let _ = SparqlParser::parse(&input);
                let input = format!("SELECT ?x WHERE {{ ?x :{}{wide} ?y }}", "p".repeat(pad));
                let _ = SparqlParser::parse(&input);
            }
        }
    }

    #[test]
    fn a_character_no_branch_recognises_is_not_a_term() {
        for junk in [";", "!", ",", "(", ")", "😀", "\u{00A0}x;"] {
            let mut p = SparqlParser {
                input: junk,
                pos: 0,
            };
            let before = p.pos;
            let term = p.parse_term();
            assert!(
                term.is_err() || p.pos > before,
                "parse_term({junk:?}) succeeded without consuming input: {term:?}"
            );
        }
    }

    #[test]
    fn unrecognised_characters_end_the_pattern_list_instead_of_spinning() {
        for junk in [";", "!", ",", "😀"] {
            let q = format!("SELECT ?x WHERE {{ ?x :p ?y . {junk} }}");
            let _ = SparqlParser::parse(&q);
            let q = format!("SELECT ?x WHERE {{ OPTIONAL {{ ?x :p ?y . {junk} }} }}");
            let _ = SparqlParser::parse(&q);
        }
    }

    #[test]
    fn keywords_still_match_case_insensitively_before_multibyte_text() {
        let q = SparqlParser::parse("select ?x where { ?x :p \"héllo\" }").unwrap();
        assert_eq!(q.select, vec!["x"]);
    }

    #[test]
    fn test_parse_simple_select() {
        let q = SparqlParser::parse("SELECT ?host WHERE { ?host :hasIP ?ip }").unwrap();
        assert_eq!(q.select, vec!["host"]);
        assert_eq!(q.where_patterns.len(), 1);
    }

    #[test]
    fn test_parse_with_prefix() {
        let q = SparqlParser::parse(
            "PREFIX ex: <http://example.org/> SELECT ?x WHERE { ?x ex:type ?t }",
        )
        .unwrap();
        assert!(q.prefixes.contains_key("ex"));
        assert_eq!(q.select, vec!["x"]);
    }

    #[test]
    fn test_parse_multiple_patterns() {
        let q = SparqlParser::parse(
            "SELECT ?host ?ip WHERE { ?host :hasIP ?ip . ?host :hasName ?name }",
        )
        .unwrap();
        assert_eq!(q.where_patterns.len(), 2);
    }

    #[test]
    fn test_parse_with_limit() {
        let q = SparqlParser::parse("SELECT ?x WHERE { ?x :type ?t } LIMIT 10").unwrap();
        assert_eq!(q.limit, Some(10));
    }

    #[test]
    fn test_parse_with_filter() {
        let q = SparqlParser::parse("SELECT ?host WHERE { ?host :port ?p } FILTER (?p > 1000)")
            .unwrap();
        assert_eq!(q.filters.len(), 1);
    }

    #[test]
    fn test_parse_select_star() {
        let q = SparqlParser::parse("SELECT * WHERE { ?s ?p ?o }").unwrap();
        assert!(q.select.contains(&"*".to_string()));
    }

    #[test]
    fn test_to_query_expr() {
        let q = SparqlParser::parse("SELECT ?host ?ip WHERE { ?host :hasIP ?ip }").unwrap();
        let expr = q.to_query_expr();
        assert!(matches!(expr, QueryExpr::Graph(_)));
    }

    #[test]
    fn test_parse_optional_order_offset_and_filter_functions() {
        let q = SparqlParser::parse(
            r#"
            PREFIX ex: <http://example.org/>
            SELECT DISTINCT ?host ?name WHERE {
                # comments are whitespace
                ?host a ex:Host .
                OPTIONAL {
                    ?host :hasName "web"^^<http://www.w3.org/2001/XMLSchema#string> .
                }
                FILTER (REGEX(?name, "web", "i"))
                FILTER (BOUND(?name))
                FILTER (!BOUND(?missing))
                FILTER (isIRI(?host))
                FILTER (isURI(?host))
                FILTER (isLiteral(?name))
                FILTER (CONTAINS(?name, "w"))
                FILTER (STRSTARTS(?name, "w"))
                FILTER (STRENDS(?name, "b"))
            }
            FILTER (?score >= 0.5)
            ORDER BY DESC(?score) ASC(?host) ?name
            LIMIT 5
            OFFSET 2
            "#,
        )
        .unwrap();

        assert!(q.distinct);
        assert_eq!(
            q.prefixes.get("ex").map(String::as_str),
            Some("http://example.org/")
        );
        assert_eq!(q.where_patterns.len(), 1);
        assert_eq!(q.optionals.len(), 1);
        assert_eq!(q.filters.len(), 10);
        assert_eq!(
            q.order_by,
            vec![
                ("score".to_string(), false),
                ("host".to_string(), true),
                ("name".to_string(), true),
            ]
        );
        assert_eq!(q.limit, Some(5));
        assert_eq!(q.offset, Some(2));

        assert!(matches!(
            &q.optionals[0][0].object,
            SparqlTerm::TypedLiteral(value, datatype)
                if value == "web"
                    && datatype == "http://www.w3.org/2001/XMLSchema#string"
        ));
    }

    #[test]
    fn test_to_query_expr_normalizes_edges_literals_and_star_projection() {
        let q = SparqlParser::parse(
            "SELECT * WHERE { ?host :hasService ?svc . ?host <http://example.org/connectsTo> ?peer . ?host :hasName 'web' . } LIMIT 3",
        )
        .unwrap();
        let QueryExpr::Graph(graph) = q.to_query_expr() else {
            panic!("SPARQL should lower to GraphQuery");
        };

        assert_eq!(graph.limit, Some(3));
        assert_eq!(graph.pattern.edges.len(), 2);
        assert!(graph
            .pattern
            .edges
            .iter()
            .any(|edge| edge.edge_label.as_deref() == Some("has_service")));
        assert!(graph
            .pattern
            .edges
            .iter()
            .any(|edge| edge.edge_label.as_deref() == Some("connects_to")));
        assert_eq!(graph.return_.len(), graph.pattern.nodes.len());
        assert!(graph.filter.is_some());
    }

    #[test]
    fn test_convert_sparql_filter_variants() {
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Compare(
                "age".to_string(),
                CompareOp::Ge,
                SparqlTerm::Number(18.5),
            )),
            Some(Filter::Compare {
                op: CompareOp::Ge,
                value: Value::Float(18.5),
                ..
            })
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Compare(
                "active".to_string(),
                CompareOp::Eq,
                SparqlTerm::Boolean(true),
            )),
            Some(Filter::Compare {
                value: Value::Boolean(true),
                ..
            })
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Compare(
                "name".to_string(),
                CompareOp::Eq,
                SparqlTerm::Literal("alice".to_string()),
            )),
            Some(Filter::Compare {
                value: Value::Text(text),
                ..
            }) if text.as_ref() == "alice"
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Bound("name".to_string())),
            Some(Filter::IsNotNull(_))
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::NotBound("name".to_string())),
            Some(Filter::IsNull(_))
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Contains("name".to_string(), "lic".to_string())),
            Some(Filter::Like { pattern, .. }) if pattern == "%lic%"
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::StrStarts("name".to_string(), "a".to_string())),
            Some(Filter::StartsWith { prefix, .. }) if prefix == "a"
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::StrEnds("name".to_string(), "e".to_string())),
            Some(Filter::EndsWith { suffix, .. }) if suffix == "e"
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::And(
                Box::new(SparqlFilter::Bound("a".to_string())),
                Box::new(SparqlFilter::Bound("b".to_string())),
            )),
            Some(Filter::And(_, _))
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Or(
                Box::new(SparqlFilter::Bound("a".to_string())),
                Box::new(SparqlFilter::Bound("b".to_string())),
            )),
            Some(Filter::Or(_, _))
        ));
        assert!(matches!(
            convert_sparql_filter(&SparqlFilter::Not(Box::new(SparqlFilter::Bound(
                "a".to_string(),
            )))),
            Some(Filter::Not(_))
        ));
        assert!(convert_sparql_filter(&SparqlFilter::Regex(
            "name".to_string(),
            "a.*".to_string(),
            None,
        ))
        .is_none());
        assert!(convert_sparql_filter(&SparqlFilter::IsIri("s".to_string())).is_none());
        assert!(convert_sparql_filter(&SparqlFilter::IsLiteral("s".to_string())).is_none());
        assert!(convert_sparql_filter(&SparqlFilter::Compare(
            "iri".to_string(),
            CompareOp::Eq,
            SparqlTerm::Iri("http://example.org/id".to_string()),
        ))
        .is_none());
    }
}
