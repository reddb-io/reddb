use super::error::{ParseError, SafeTokenDisplay};
use super::Parser;
use crate::ast::{CteDefinition, QueryExpr, QueryWithCte, TableQuery, TableSource, WithClause};
use crate::lexer::Token;

impl<'a> Parser<'a> {
    pub fn parse_with_cte(&mut self) -> Result<QueryWithCte, ParseError> {
        if self.check(&Token::With) && !self.is_with_filter_context() {
            let with_clause = self.parse_with_clause()?;
            if let Some(searches) = &mut self.vector_bindings {
                if searches.iter().any(|s| s.indices().next().is_some()) {
                    return Err(ParseError::new(
                        "VECTOR SEARCH parameters in a CTE definition are not supported"
                            .to_string(),
                        self.position(),
                    ));
                }
                searches.clear();
            }
            let query = self.parse_query_expr()?;

            if !self.check(&Token::Eof) {
                return Err(ParseError::new(
                    format!(
                        "Unexpected token after query: {}",
                        SafeTokenDisplay(&self.current.token)
                    ),
                    self.position(),
                ));
            }

            Ok(QueryWithCte::with_ctes(with_clause, query))
        } else {
            let query = self.parse_query_expr()?;

            if !self.check(&Token::Eof) {
                return Err(ParseError::new(
                    format!(
                        "Unexpected token after query: {}",
                        SafeTokenDisplay(&self.current.token)
                    ),
                    self.position(),
                ));
            }

            Ok(QueryWithCte::simple(query))
        }
    }

    fn is_with_filter_context(&self) -> bool {
        false
    }

    fn parse_with_clause(&mut self) -> Result<WithClause, ParseError> {
        self.expect(Token::With)?;

        let is_recursive = self.consume(&Token::Recursive)?;

        let mut with_clause = WithClause::new();

        loop {
            let cte = self.parse_cte_definition(is_recursive)?;
            self.chained_joins = 0;
            with_clause = with_clause.add(cte);

            if !self.consume(&Token::Comma)? {
                break;
            }
        }

        Ok(with_clause)
    }

    fn parse_cte_definition(&mut self, is_recursive: bool) -> Result<CteDefinition, ParseError> {
        let name = self.expect_ident()?;

        let mut columns = if self.consume(&Token::LParen)? {
            let mut cols = Vec::new();
            loop {
                cols.push(self.expect_ident()?);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            self.expect(Token::RParen)?;
            cols
        } else {
            Vec::new()
        };

        self.expect(Token::As)?;

        self.expect(Token::LParen)?;
        let query = if self.consume(&Token::Values)? {
            let mut rows = Vec::new();
            let words = self.tokens_consumed;
            loop {
                self.tokens_consumed = words;
                self.expect(Token::LParen)?;
                let row = self.parse_dml_expr_list()?;
                self.expect(Token::RParen)?;
                self.count_values_row(row.len())?;
                if rows.is_empty() && columns.is_empty() {
                    columns = (1..=row.len())
                        .map(|index| format!("column{index}"))
                        .collect();
                }
                if row.len() != columns.len() {
                    return Err(ParseError::new(
                        "VALUES row width does not match its columns",
                        self.position(),
                    ));
                }
                rows.push(row);
                if !self.consume(&Token::Comma)? {
                    break;
                }
            }
            let mut table = TableQuery::new("__subq_values");
            table.source = Some(TableSource::Values {
                columns: columns.clone(),
                rows,
            });
            QueryExpr::Table(table)
        } else if is_recursive && self.check(&Token::Select) {
            self.parse_recursive_select_term()?
        } else {
            self.parse_query_expr()?
        };
        let recursive_term = if self.consume(&Token::Union)? {
            self.expect(Token::All)?;
            if !is_recursive || !matches!(query, QueryExpr::Table(_) | QueryExpr::Join(_)) {
                return Err(ParseError::new(
                    "UNION ALL requires a recursive SELECT CTE",
                    self.position(),
                ));
            }
            let term = if self.check(&Token::Select) {
                self.parse_recursive_select_term()?
            } else {
                self.parse_query_expr()?
            };
            if !matches!(term, QueryExpr::Table(_) | QueryExpr::Join(_)) {
                return Err(ParseError::new(
                    "recursive term must be a SELECT",
                    self.position(),
                ));
            }
            Some(Box::new(term))
        } else {
            None
        };
        self.expect(Token::RParen)?;

        let mut cte = if is_recursive {
            CteDefinition::recursive(&name, query)
        } else {
            CteDefinition::new(&name, query)
        };

        if !columns.is_empty() {
            cte = cte.with_columns(columns);
        }

        cte.recursive_term = recursive_term;
        Ok(cte)
    }
}
