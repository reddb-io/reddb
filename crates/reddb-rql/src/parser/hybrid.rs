use super::error::ParseError;
use super::Parser;
use crate::ast::{FusionStrategy, HybridQuery, QueryExpr, VectorQuery};
use crate::lexer::Token;

impl<'a> Parser<'a> {
    pub fn parse_hybrid_query(&mut self) -> Result<QueryExpr, ParseError> {
        self.expect(Token::Hybrid)?;

        let structured = match self.peek() {
            Token::From => self.parse_from_query()?,
            Token::Match => self.parse_match_query()?,
            Token::Select => self.parse_select_query()?,
            other => {
                return Err(ParseError::expected(
                    vec!["FROM", "MATCH", "SELECT"],
                    other,
                    self.position(),
                ));
            }
        };

        self.expect(Token::Vector)?;
        self.expect(Token::Search)?;

        let collection = self.parse_collection_name()?;

        self.expect(Token::Similar)?;
        self.expect(Token::To)?;

        let query_vector = self.parse_vector_operand()?;

        let filter = if self.consume(&Token::Where)? {
            Some(self.parse_vector_where()?)
        } else {
            None
        };

        let metric = if self.consume(&Token::Metric)? {
            Some(self.parse_distance_metric()?)
        } else {
            None
        };

        let mode = if self.consume(&Token::Mode)? {
            self.parse_vector_search_mode()?
        } else {
            Default::default()
        };
        self.finish_vector_parameters()?;
        let vector = VectorQuery {
            mode,
            alias: None,
            collection,
            query_vector,
            k: 10,
            filter,
            metric,
            include_vectors: false,
            include_metadata: true,
            threshold: None,
        };

        self.expect(Token::Fusion)?;
        let fusion = self.parse_fusion_strategy()?;

        let limit = if self.consume(&Token::Limit)? {
            Some(self.parse_integer()? as usize)
        } else {
            None
        };

        Ok(QueryExpr::Hybrid(HybridQuery {
            alias: None,
            structured: Box::new(structured),
            vector,
            fusion,
            limit,
        }))
    }

    fn parse_fusion_strategy(&mut self) -> Result<FusionStrategy, ParseError> {
        match self.peek() {
            Token::Rerank => {
                self.advance()?;
                let weight = if self.consume(&Token::LParen)? {
                    let w = self.parse_float()? as f32;
                    self.expect(Token::RParen)?;
                    w
                } else {
                    0.5
                };
                Ok(FusionStrategy::Rerank { weight })
            }
            Token::Rrf => {
                self.advance()?;
                let k = if self.consume(&Token::LParen)? {
                    let k = self.parse_integer()? as u32;
                    self.expect(Token::RParen)?;
                    k
                } else {
                    60
                };
                Ok(FusionStrategy::RRF { k })
            }
            Token::Intersection => {
                self.advance()?;
                Ok(FusionStrategy::Intersection)
            }
            Token::Union => {
                self.advance()?;
                let (sw, vw) = if self.consume(&Token::LParen)? {
                    let sw = self.parse_float()? as f32;
                    self.expect(Token::Comma)?;
                    let vw = self.parse_float()? as f32;
                    self.expect(Token::RParen)?;
                    (sw, vw)
                } else {
                    (0.5, 0.5)
                };
                Ok(FusionStrategy::Union {
                    structured_weight: sw,
                    vector_weight: vw,
                })
            }
            Token::Ident(name) => {
                let name_upper = name.to_uppercase();
                let name_clone = name.clone();
                self.advance()?;
                match name_upper.as_str() {
                    "FILTER_THEN_SEARCH" | "FILTERTHEN" => {
                        Ok(FusionStrategy::FilterThenSearch)
                    }
                    "SEARCH_THEN_FILTER" | "SEARCHTHEN" => {
                        Ok(FusionStrategy::SearchThenFilter)
                    }
                    "RERANK" => {
                        let weight = if self.consume(&Token::LParen)? {
                            let w = self.parse_float()? as f32;
                            self.expect(Token::RParen)?;
                            w
                        } else {
                            0.5
                        };
                        Ok(FusionStrategy::Rerank { weight })
                    }
                    _ => Err(ParseError::new(
                        format!("Unknown fusion strategy: {name_clone:?}. Valid: RERANK, RRF, FILTER_THEN_SEARCH, SEARCH_THEN_FILTER, INTERSECTION, UNION"),
                        self.position(),
                    )),
                }
            }
            other => Err(ParseError::expected(
                vec![
                    "RERANK",
                    "RRF",
                    "FILTER_THEN_SEARCH",
                    "SEARCH_THEN_FILTER",
                    "INTERSECTION",
                    "UNION",
                ],
                other,
                self.position(),
            )),
        }
    }
}
