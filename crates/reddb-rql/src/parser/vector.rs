//! Vector query parsing (VECTOR SEARCH ... SIMILAR TO ...)

use super::error::ParseError;
use super::Parser;
use crate::ast::{QueryExpr, VectorQuery, VectorSearchMode, VectorSource};
use crate::lexer::Token;
use reddb_types::distance::DistanceMetric;
use reddb_types::types::Value;
use reddb_types::vector_metadata::{MetadataFilter, MetadataValue};

impl<'a> Parser<'a> {
    /// Parse VECTOR SEARCH ... SIMILAR TO ... query
    ///
    /// Syntax:
    /// ```text
    /// VECTOR SEARCH collection
    /// SIMILAR TO [0.1, 0.2, ...] | $1 | 'text query' | (subquery)
    /// [WHERE metadata conditions]
    /// [MODE EXACT|APPROXIMATE]
    /// [METRIC L2|COSINE|INNER_PRODUCT]
    /// [THRESHOLD 0.5]
    /// [INCLUDE VECTORS] [INCLUDE METADATA]
    /// [LIMIT k]
    /// ```
    pub fn parse_vector_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Vector)?;
        self.expect(Token::Search)?;

        // Collection name
        let collection = self.parse_collection_name()?;

        // SIMILAR TO clause
        self.expect(Token::Similar)?;
        self.expect(Token::To)?;

        let query_vector = self.parse_vector_operand()?;

        // Parse optional clauses
        let mut mode = None;
        let mut filter: Option<MetadataFilter> = None;
        let mut metric: Option<DistanceMetric> = None;
        let mut threshold: Option<f32> = None;
        let mut include_vectors = false;
        let mut include_metadata = false;
        let mut k: usize = 10; // Default

        // Parse optional clauses in any order
        loop {
            if self.consume(&Token::Where)? {
                filter = Some(self.parse_vector_where()?);
            } else if self.consume(&Token::Mode)? {
                if mode.is_some() {
                    return Err(ParseError::new(
                        "duplicate vector MODE clause".to_string(),
                        self.position(),
                    ));
                }
                mode = Some(self.parse_vector_search_mode()?);
            } else if self.consume(&Token::Metric)? {
                metric = Some(self.parse_distance_metric()?);
            } else if self.consume(&Token::Threshold)? {
                self.vector_params.threshold =
                    self.optional_param_slot("VECTOR SEARCH THRESHOLD")?;
                threshold = match self.vector_params.threshold {
                    Some(_) => None,
                    None => Some(self.parse_float()? as f32),
                };
            } else if self.consume(&Token::Include)? {
                if self.consume(&Token::Vectors)? {
                    include_vectors = true;
                } else if self.consume(&Token::Metadata)? {
                    include_metadata = true;
                } else {
                    return Err(ParseError::expected(
                        vec!["VECTORS", "METADATA"],
                        self.peek(),
                        self.position(),
                    ));
                }
            } else if self.consume(&Token::Limit)? {
                k = self.parse_vector_limit()?;
            } else if self.consume(&Token::K)? {
                // Alternative: K = 10
                self.expect(Token::Eq)?;
                k = self.parse_vector_limit()?;
            } else {
                break;
            }
        }

        self.finish_vector_parameters()?;
        Ok(QueryExpr::Vector(VectorQuery {
            mode: mode.unwrap_or_default(),
            alias: None,
            collection,
            query_vector,
            k,
            filter,
            metric,
            include_vectors,
            include_metadata,
            threshold,
        }))
    }

    pub(super) fn finish_vector_parameters(&mut self) -> Result<(), ParseError> {
        let slots = std::mem::take(&mut self.vector_params);
        if let Some(searches) = &mut self.vector_bindings {
            searches.push(slots);
        } else if let Some(index) = slots.indices().max() {
            return Err(ParseError::new(
                format!(
                    "wrong number of parameters: SQL expects {}, got 0",
                    index + 1
                ),
                self.position(),
            ));
        }
        Ok(())
    }

    /// The number of results. A parameter leaves 0 until it is bound.
    fn parse_vector_limit(&mut self) -> Result<usize, ParseError> {
        self.vector_params.limit = self.optional_param_slot("VECTOR SEARCH LIMIT")?;
        match self.vector_params.limit {
            Some(_) => Ok(0),
            None => Ok(self.parse_integer()? as usize),
        }
    }

    /// Parse the filter of a vector search, with its parameters.
    pub(super) fn parse_vector_where(&mut self) -> Result<MetadataFilter, ParseError> {
        self.vector_filter_values = 0;
        self.vector_params.filter.clear();
        self.parse_metadata_filter()
    }

    /// Count one value of the filter. `true` when a parameter stands for it.
    fn filter_parameter(&mut self) -> Result<bool, ParseError> {
        let position = self.vector_filter_values;
        self.vector_filter_values += 1;
        let Some(index) = self.optional_param_slot("VECTOR SEARCH WHERE")? else {
            return Ok(false);
        };
        self.vector_params.filter.push((position, index));
        Ok(true)
    }

    pub(super) fn parse_vector_search_mode(&mut self) -> Result<VectorSearchMode, ParseError> {
        if self.consume_ident_ci("EXACT")? {
            Ok(VectorSearchMode::Exact)
        } else if self.consume_ident_ci("APPROXIMATE")? {
            Ok(VectorSearchMode::Approximate)
        } else {
            Err(ParseError::expected(
                vec!["EXACT", "APPROXIMATE"],
                self.peek(),
                self.position(),
            ))
        }
    }

    pub(super) fn parse_vector_operand(&mut self) -> Result<VectorSource, ParseError> {
        if let Some(index) = self.optional_param_slot("VECTOR SEARCH vector")? {
            self.vector_params.vector = Some(index);
            return Ok(VectorSource::Literal(Vec::new()));
        }
        self.parse_vector_source()
    }

    /// Parse a vector source without supplying parameter values.
    pub fn parse_vector_source(&mut self) -> Result<VectorSource, ParseError> {
        match self.peek() {
            // Literal vector: [0.1, 0.2, 0.3]
            Token::LBracket => {
                self.advance()?;
                let mut values = Vec::new();
                loop {
                    let value = self.parse_float()?;
                    values.push(value as f32);
                    if !self.consume(&Token::Comma)? {
                        break;
                    }
                }
                self.expect(Token::RBracket)?;
                Ok(VectorSource::Literal(values))
            }
            // Text query: 'find similar vulnerabilities'
            Token::String(_) => {
                let text = self.parse_string()?;
                Ok(VectorSource::Text(text))
            }
            // Parenthesized source: subquery or (collection, vector_id) reference
            Token::LParen => {
                self.advance()?;
                if self.vector_source_starts_subquery() {
                    let expr = self.parse_query_expr()?;
                    self.expect(Token::RParen)?;
                    Ok(VectorSource::Subquery(Box::new(expr)))
                } else {
                    // Reference: (collection, vector_id)
                    let collection = self.parse_collection_name()?;
                    self.expect(Token::Comma)?;
                    let vector_id = self.parse_integer()? as u64;
                    self.expect(Token::RParen)?;
                    Ok(VectorSource::Reference {
                        collection,
                        vector_id,
                    })
                }
            }
            // Reference by name: embedding_name
            Token::Ident(_) | Token::QuotedIdent(_) => {
                let name = self.parse_collection_name()?;
                // Check for (collection, id) format
                if self.consume(&Token::LParen)? {
                    let vector_id = self.parse_integer()? as u64;
                    self.expect(Token::RParen)?;
                    Ok(VectorSource::Reference {
                        collection: name,
                        vector_id,
                    })
                } else {
                    // Just a name reference, treat as text
                    Ok(VectorSource::Text(name))
                }
            }
            other => Err(ParseError::expected(
                vec!["vector literal [...]", "$1", "string", "reference"],
                other,
                self.position(),
            )),
        }
    }

    fn vector_source_starts_subquery(&self) -> bool {
        matches!(
            self.peek(),
            Token::Select
                | Token::Match
                | Token::Path
                | Token::From
                | Token::Vector
                | Token::Hybrid
        )
    }

    /// Parse metadata filter for vector queries
    pub fn parse_metadata_filter(&mut self) -> Result<MetadataFilter, ParseError> {
        self.parse_metadata_or_expr()
    }

    /// Parse OR expression in metadata filter
    fn parse_metadata_or_expr(&mut self) -> Result<MetadataFilter, ParseError> {
        let mut left = self.parse_metadata_and_expr()?;

        while self.consume(&Token::Or)? {
            let right = self.parse_metadata_and_expr()?;
            left = MetadataFilter::Or(vec![left, right]);
        }

        Ok(left)
    }

    /// Parse AND expression in metadata filter
    fn parse_metadata_and_expr(&mut self) -> Result<MetadataFilter, ParseError> {
        let mut left = self.parse_metadata_primary()?;

        while self.consume(&Token::And)? {
            let right = self.parse_metadata_primary()?;
            left = MetadataFilter::And(vec![left, right]);
        }

        Ok(left)
    }

    /// Parse primary metadata filter
    fn parse_metadata_primary(&mut self) -> Result<MetadataFilter, ParseError> {
        // Parenthesized expression
        if self.consume(&Token::LParen)? {
            let expr = self.parse_metadata_filter()?;
            self.expect(Token::RParen)?;
            return Ok(expr);
        }

        if matches!(self.peek(), Token::Ident(name) if is_vector_geo_distance_function(name)) {
            return self.parse_metadata_geo_radius();
        }

        // field op value
        let field = self.expect_ident()?;

        // Handle different operators
        if self.consume(&Token::Eq)? {
            let value = self.parse_metadata_value()?;
            Ok(MetadataFilter::Eq(field, value))
        } else if self.consume(&Token::Ne)? {
            let value = self.parse_metadata_value()?;
            Ok(MetadataFilter::Ne(field, value))
        } else if self.consume(&Token::Lt)? {
            let value = self.parse_metadata_value()?;
            Ok(MetadataFilter::Lt(field, value))
        } else if self.consume(&Token::Le)? {
            let value = self.parse_metadata_value()?;
            Ok(MetadataFilter::Lte(field, value))
        } else if self.consume(&Token::Gt)? {
            let value = self.parse_metadata_value()?;
            Ok(MetadataFilter::Gt(field, value))
        } else if self.consume(&Token::Ge)? {
            let value = self.parse_metadata_value()?;
            Ok(MetadataFilter::Gte(field, value))
        } else if self.consume(&Token::In)? {
            self.expect(Token::LParen)?;
            let values = self.parse_metadata_value_list()?;
            self.expect(Token::RParen)?;
            Ok(MetadataFilter::In(field, values))
        } else if self.consume(&Token::Not)? {
            self.expect(Token::In)?;
            self.expect(Token::LParen)?;
            let values = self.parse_metadata_value_list()?;
            self.expect(Token::RParen)?;
            Ok(MetadataFilter::NotIn(field, values))
        } else if self.consume(&Token::Is)? {
            let has_value = self.consume(&Token::Not)?;
            self.expect(Token::Null)?;
            Ok(if has_value {
                MetadataFilter::Exists(field)
            } else {
                MetadataFilter::NotExists(field)
            })
        } else if self.consume(&Token::Contains)? {
            let value = match self.filter_parameter()? {
                true => String::new(),
                false => self.parse_string()?,
            };
            Ok(MetadataFilter::Contains(field, value))
        } else {
            Err(ParseError::expected(
                vec![
                    "=", "<>", "<", "<=", ">", ">=", "IN", "NOT IN", "IS", "CONTAINS",
                ],
                self.peek(),
                self.position(),
            ))
        }
    }

    fn parse_metadata_geo_radius(&mut self) -> Result<MetadataFilter, ParseError> {
        let function = self.expect_ident()?;
        self.expect(Token::LParen)?;
        let field = self.expect_ident()?;
        self.expect(Token::Comma)?;
        let center_lat = self.parse_geo_number(&function)?;
        self.expect(Token::Comma)?;
        let center_lon = self.parse_geo_number(&function)?;
        self.expect(Token::RParen)?;
        if !self.consume(&Token::Le)? && !self.consume(&Token::Lt)? {
            return Err(ParseError::expected(
                vec!["<", "<="],
                self.peek(),
                self.position(),
            ));
        }
        let radius_km = self.parse_geo_number(&function)?;
        if radius_km.partial_cmp(&0.0) != Some(std::cmp::Ordering::Greater) {
            return Err(ParseError::new(
                format!("{function} radius must be > 0"),
                self.position(),
            ));
        }
        Ok(MetadataFilter::GeoRadius {
            key: field,
            center_lat,
            center_lon,
            radius_km,
        })
    }

    fn parse_geo_number(&mut self, function: &str) -> Result<f64, ParseError> {
        if matches!(self.peek(), Token::Dollar | Token::Question) {
            return Err(ParseError::new(
                format!("{function} in VECTOR SEARCH takes no parameters, write its numbers in the statement"),
                self.position(),
            ));
        }
        self.parse_float()
    }

    /// Parse metadata value. A parameter leaves `Null` until it is bound.
    fn parse_metadata_value(&mut self) -> Result<MetadataValue, ParseError> {
        if self.filter_parameter()? {
            return Ok(MetadataValue::Null);
        }
        match self.peek() {
            // A sign belongs to the number after it.
            Token::Minus | Token::Dash | Token::Plus => match self.parse_literal_value()? {
                Value::Integer(n) => Ok(MetadataValue::Integer(n)),
                Value::Float(n) => Ok(MetadataValue::Float(n)),
                _ => unreachable!("a sign is followed by a number"),
            },
            Token::String(_) => {
                let s = self.parse_string()?;
                Ok(MetadataValue::String(s))
            }
            Token::Integer(_) => {
                let n = self.parse_integer()?;
                Ok(MetadataValue::Integer(n))
            }
            Token::Float(_) => {
                let n = self.parse_float()?;
                Ok(MetadataValue::Float(n))
            }
            Token::True => {
                self.advance()?;
                Ok(MetadataValue::Bool(true))
            }
            Token::False => {
                self.advance()?;
                Ok(MetadataValue::Bool(false))
            }
            other => Err(ParseError::expected(
                vec!["string", "number", "true", "false", "$1"],
                other,
                self.position(),
            )),
        }
    }

    /// Parse list of metadata values
    fn parse_metadata_value_list(&mut self) -> Result<Vec<MetadataValue>, ParseError> {
        let mut values = Vec::new();
        loop {
            values.push(self.parse_metadata_value()?);
            if !self.consume(&Token::Comma)? {
                break;
            }
        }
        Ok(values)
    }

    /// Parse distance metric
    pub fn parse_distance_metric(&mut self) -> Result<DistanceMetric, ParseError> {
        match self.peek() {
            Token::L2 => {
                self.advance()?;
                Ok(DistanceMetric::L2)
            }
            Token::Cosine => {
                self.advance()?;
                Ok(DistanceMetric::Cosine)
            }
            Token::InnerProduct => {
                self.advance()?;
                Ok(DistanceMetric::InnerProduct)
            }
            Token::Ident(name) => {
                let name_upper = name.to_uppercase();
                let name_clone = name.clone();
                self.advance()?;
                match name_upper.as_str() {
                    "L2" | "EUCLIDEAN" => Ok(DistanceMetric::L2),
                    "COSINE" | "COS" => Ok(DistanceMetric::Cosine),
                    "INNER_PRODUCT" | "IP" | "DOT" => Ok(DistanceMetric::InnerProduct),
                    _ => Err(ParseError::new(
                        format!(
                            "Unknown distance metric: {}. Valid: L2, COSINE, INNER_PRODUCT",
                            name_clone
                        ),
                        self.position(),
                    )),
                }
            }
            other => Err(ParseError::expected(
                vec!["L2", "COSINE", "INNER_PRODUCT"],
                other,
                self.position(),
            )),
        }
    }
}

fn is_vector_geo_distance_function(name: &str) -> bool {
    name.eq_ignore_ascii_case("GEO_DISTANCE") || name.eq_ignore_ascii_case("HAVERSINE")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_query(input: &str) -> Result<QueryExpr, ParseError> {
        crate::parser::parse(input).map(|query| query.query)
    }

    #[test]
    fn a_vector_plan_requires_binding_before_execution() {
        for sql in [
            "VECTOR SEARCH v SIMILAR TO $1",
            "VECTOR SEARCH v SIMILAR TO [1] WHERE n = $1",
            "VECTOR SEARCH v SIMILAR TO [1] THRESHOLD $1",
            "VECTOR SEARCH v SIMILAR TO [1] LIMIT $1",
        ] {
            let message = parse_query(sql).expect_err(sql).to_string();
            assert!(message.contains("expects 1, got 0"), "{message}");
            let (_, slots) = crate::parser::parse_for_binding(sql).expect(sql);
            assert_eq!(slots.indices().collect::<Vec<_>>(), vec![0]);
        }
    }

    #[test]
    fn vector_conditions_take_numbers_with_a_sign() {
        let query = parse_query(
            "VECTOR SEARCH v SIMILAR TO [1.0] WHERE a = -4 AND b > -2.5 AND c IN (+3, -1)",
        )
        .unwrap();
        let QueryExpr::Vector(query) = query else {
            panic!("expected a vector query");
        };
        let filter = format!("{:?}", query.filter);
        for part in ["Integer(-4)", "Float(-2.5)", "Integer(3)", "Integer(-1)"] {
            assert!(filter.contains(part), "{part}: {filter}");
        }
        let error = parse_query("VECTOR SEARCH v SIMILAR TO [1.0] WHERE a = -'x'")
            .expect_err("a sign before a text")
            .to_string();
        assert!(error.contains("number after sign"), "{error}");
    }

    #[test]
    fn a_vector_condition_can_ask_for_a_missing_value() {
        let sql = "VECTOR SEARCH v SIMILAR TO [1.0] WHERE a IS NULL OR b IS NOT NULL";
        let QueryExpr::Vector(query) = parse_query(sql).unwrap() else {
            panic!("expected a vector query");
        };
        let expected = MetadataFilter::Or(vec![
            MetadataFilter::NotExists("a".into()),
            MetadataFilter::Exists("b".into()),
        ]);
        assert_eq!(
            format!("{:?}", query.filter),
            format!("{:?}", Some(expected))
        );
        for condition in ["a IS", "a IS NOT", "a IS 1", "a IS NOT 'x'"] {
            let sql = format!("VECTOR SEARCH v SIMILAR TO [1.0] WHERE {condition}");
            assert!(parse_query(&sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn geo_distance_names_itself_when_it_gets_a_parameter() {
        for condition in [
            "GEO_DISTANCE(place, $2, 2.35) < 5",
            "GEO_DISTANCE(place, 48.85, $2) < 5",
            "GEO_DISTANCE(place, 48.85, 2.35) < $2",
        ] {
            let sql = format!("VECTOR SEARCH v SIMILAR TO $1 WHERE {condition}");
            let error = parse_query(&sql).expect_err(&sql).to_string();
            assert!(
                error.contains("GEO_DISTANCE in VECTOR SEARCH takes no parameters"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn vector_query_uses_defaults_for_bare_identifier_source() {
        let query = parse_query("VECTOR SEARCH embeddings SIMILAR TO nearest_neighbor").unwrap();

        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        assert_eq!(vector.collection, "embeddings");
        assert_eq!(vector.k, 10);
        assert!(vector.filter.is_none());
        assert_eq!(vector.metric, None);
        assert_eq!(vector.threshold, None);
        assert!(!vector.include_vectors);
        assert!(!vector.include_metadata);
        assert!(matches!(
            vector.query_vector,
            VectorSource::Text(text) if text == "nearest_neighbor"
        ));
    }

    #[test]
    fn vector_query_parses_reference_sources_and_k_alias() {
        let query =
            parse_query("VECTOR SEARCH embeddings SIMILAR TO docs(42) INCLUDE METADATA K = 7")
                .unwrap();
        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        assert_eq!(vector.k, 7);
        assert!(vector.include_metadata);
        assert!(matches!(
            vector.query_vector,
            VectorSource::Reference {
                collection,
                vector_id,
            } if collection == "docs" && vector_id == 42
        ));

        let query =
            parse_query("VECTOR SEARCH embeddings SIMILAR TO (archive, 99) LIMIT 4").unwrap();
        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        assert_eq!(vector.k, 4);
        assert!(matches!(
            vector.query_vector,
            VectorSource::Reference {
                collection,
                vector_id,
            } if collection == "archive" && vector_id == 99
        ));
    }

    #[test]
    fn vector_query_parses_subquery_source() {
        let query =
            parse_query("VECTOR SEARCH docs SIMILAR TO (SELECT id FROM seeds) LIMIT 2").unwrap();

        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        assert_eq!(vector.collection, "docs");
        assert_eq!(vector.k, 2);
        match vector.query_vector {
            VectorSource::Subquery(expr) => match *expr {
                QueryExpr::Table(table) => assert_eq!(table.table, "seeds"),
                other => panic!("expected table subquery, got {other:?}"),
            },
            other => panic!("expected subquery source, got {other:?}"),
        }
    }

    #[test]
    fn vector_query_parses_filter_sets_metric_threshold_and_includes() {
        let query = parse_query(
            "VECTOR SEARCH docs SIMILAR TO [0.1, 0.2] \
             WHERE (source IN ('nmap', 'nessus') OR severity NOT IN (1, 2)) \
             AND archived = false METRIC DOT THRESHOLD 0.25 INCLUDE VECTORS LIMIT 3",
        )
        .unwrap();

        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        assert_eq!(vector.k, 3);
        assert_eq!(vector.metric, Some(DistanceMetric::InnerProduct));
        assert_eq!(vector.threshold, Some(0.25));
        assert!(vector.include_vectors);
        assert!(
            matches!(vector.query_vector, VectorSource::Literal(values) if values == vec![0.1, 0.2])
        );

        let Some(MetadataFilter::And(and_parts)) = vector.filter else {
            panic!("expected AND filter");
        };
        assert_eq!(and_parts.len(), 2);
        match &and_parts[0] {
            MetadataFilter::Or(or_parts) => {
                assert_eq!(or_parts.len(), 2);
                assert!(matches!(
                    &or_parts[0],
                    MetadataFilter::In(field, values)
                        if field == "source"
                            && values == &vec![
                                MetadataValue::String("nmap".to_string()),
                                MetadataValue::String("nessus".to_string())
                            ]
                ));
                assert!(matches!(
                    &or_parts[1],
                    MetadataFilter::NotIn(field, values)
                        if field == "severity"
                            && values == &vec![MetadataValue::Integer(1), MetadataValue::Integer(2)]
                ));
            }
            other => panic!("expected OR filter, got {other:?}"),
        }
        assert!(matches!(
            &and_parts[1],
            MetadataFilter::Eq(field, MetadataValue::Bool(false)) if field == "archived"
        ));
    }

    #[test]
    fn metadata_filter_parses_comparisons_and_contains() {
        let query = parse_query(
            "VECTOR SEARCH docs SIMILAR TO [0.3] \
             WHERE score < 0.7 OR rank >= 10 AND title CONTAINS 'redis'",
        )
        .unwrap();

        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        let Some(MetadataFilter::Or(or_parts)) = vector.filter else {
            panic!("expected OR filter");
        };
        assert_eq!(or_parts.len(), 2);
        assert!(matches!(
            &or_parts[0],
            MetadataFilter::Lt(field, MetadataValue::Float(value))
                if field == "score" && (*value - 0.7).abs() < f64::EPSILON
        ));
        match &or_parts[1] {
            MetadataFilter::And(and_parts) => {
                assert_eq!(and_parts.len(), 2);
                assert!(matches!(
                    &and_parts[0],
                    MetadataFilter::Gte(field, MetadataValue::Integer(10)) if field == "rank"
                ));
                assert!(matches!(
                    &and_parts[1],
                    MetadataFilter::Contains(field, value)
                        if field == "title" && value == "redis"
                ));
            }
            other => panic!("expected AND filter, got {other:?}"),
        }
    }

    #[test]
    fn metadata_filter_parses_geo_radius() {
        let query = parse_query(
            "VECTOR SEARCH restaurants SIMILAR TO [1.0, 0.0] \
             WHERE GEO_DISTANCE(location, 48.8566, 2.3522) <= 5.0 AND cuisine = 'bistro' \
             LIMIT 3",
        )
        .unwrap();

        let QueryExpr::Vector(vector) = query else {
            panic!("expected vector query");
        };
        let Some(MetadataFilter::And(and_parts)) = vector.filter else {
            panic!("expected AND filter");
        };
        assert!(matches!(
            &and_parts[0],
            MetadataFilter::GeoRadius {
                key,
                center_lat,
                center_lon,
                radius_km,
            } if key == "location"
                && (*center_lat - 48.8566).abs() < f64::EPSILON
                && (*center_lon - 2.3522).abs() < f64::EPSILON
                && (*radius_km - 5.0).abs() < f64::EPSILON
        ));
        assert!(matches!(
            &and_parts[1],
            MetadataFilter::Eq(field, MetadataValue::String(value))
                if field == "cuisine" && value == "bistro"
        ));
    }

    #[test]
    fn vector_parser_reports_malformed_queries() {
        for sql in [
            "VECTOR SEARCH docs SIMILAR TO []",
            "VECTOR SEARCH docs SIMILAR TO [0.1] INCLUDE SCORES",
            "VECTOR SEARCH docs SIMILAR TO [0.1] METRIC MANHATTAN",
            "VECTOR SEARCH docs SIMILAR TO [0.1] WHERE source",
            "VECTOR SEARCH docs SIMILAR TO (docs)",
        ] {
            assert!(parse_query(sql).is_err(), "{sql} should not parse");
        }
    }
}

#[cfg(test)]
mod search_mode_tests {
    use super::*;
    #[test]
    fn vector_modes_are_explicit_and_exact_by_default() {
        for (clause, expected) in [
            ("", VectorSearchMode::Exact),
            ("MODE EXACT", VectorSearchMode::Exact),
            ("MODE APPROXIMATE", VectorSearchMode::Approximate),
        ] {
            let sql = format!("VECTOR SEARCH embeddings SIMILAR TO [1,0] {clause} LIMIT 3");
            let QueryExpr::Vector(query) = Parser::new(&sql)
                .expect("lexer")
                .parse_vector_query()
                .expect("query")
            else {
                panic!("vector")
            };
            assert_eq!(query.mode, expected);
        }
        for clause in ["MODE QUICK", "MODE EXACT MODE APPROXIMATE"] {
            let sql = format!("VECTOR SEARCH embeddings SIMILAR TO [1,0] {clause}");
            assert!(Parser::new(&sql)
                .expect("lexer")
                .parse_vector_query()
                .is_err());
        }
    }
}
